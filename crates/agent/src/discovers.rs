use anyhow::Context;
use control_plane_api::{
    discovers::{Discover, DiscoverHandler, Row, fetch_discover},
    draft, live_specs,
};
use models::Id;
pub use models::discovers::JobStatus;

type ProcessResult = Result<tables::DraftCatalog, Vec<models::draft_error::Error>>;

#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct DiscoverState {}

pub enum DiscoverOutcome {
    /// The `discovers` row no longer exists, typically because deleting its
    /// draft cascaded to it, so there's nothing to resolve.
    Deleted,
    Resolved {
        id: Id,
        draft_id: Id,
        result: ProcessResult,
        status: JobStatus,
    },
}

impl automations::Outcome for DiscoverOutcome {
    async fn apply<'s>(
        self,
        txn: &'s mut sqlx::PgConnection,
    ) -> anyhow::Result<automations::Action> {
        let DiscoverOutcome::Resolved {
            id,
            draft_id,
            result,
            status,
        } = self
        else {
            return Ok(automations::Action::Done);
        };

        control_plane_api::draft::delete_errors(draft_id, txn)
            .await
            .context("clearing old errors")?;

        match result {
            Ok(draft) => {
                draft::upsert_draft_catalog(draft_id, &draft, txn).await?;
            }
            Err(draft_errs) => {
                draft::insert_errors(draft_id, draft_errs, txn).await?;
            }
        }

        control_plane_api::discovers::resolve(id, status, txn).await?;
        Ok(automations::Action::Done)
    }
}

fn precheck_failed(status: JobStatus) -> (JobStatus, ProcessResult) {
    (status, Err(Vec::new()))
}

pub struct DiscoverExecutor {
    pub handler: DiscoverHandler,
    /// Watch of the authorization Snapshot. Each poll pins one Snapshot for
    /// the entire discover operation.
    pub snapshot_watch: std::sync::Arc<dyn tokens::Watch<control_plane_api::Snapshot>>,
}

impl automations::Executor for DiscoverExecutor {
    const TASK_TYPE: automations::TaskType = automations::task_types::DISCOVERS;

    type Receive = serde_json::Value;

    type State = Option<DiscoverState>;

    type Outcome = DiscoverOutcome;

    async fn poll<'s>(
        &'s self,
        pool: &'s sqlx::PgPool,
        task_id: models::Id,
        _parent_id: Option<models::Id>,
        _state: &'s mut Self::State,
        inbox: &'s mut std::collections::VecDeque<(models::Id, Option<Self::Receive>)>,
    ) -> anyhow::Result<Self::Outcome> {
        tracing::debug!(?inbox, %task_id, "executing discover task");
        let Some(row) = fetch_discover(task_id, pool).await? else {
            // Deleting a draft cascades to its `discovers` rows, but not to
            // their tasks. Clear the inbox so that `Done` removes the task.
            tracing::info!(%task_id, "discover no longer exists, completing its task");
            inbox.clear();
            return Ok(DiscoverOutcome::Deleted);
        };
        let draft_id = row.draft_id;
        assert_eq!(row.id, task_id);
        let time_queued = chrono::Utc::now().signed_duration_since(row.updated_at);

        // Pin one authorization Snapshot for the entire operation, so that
        // authorization decisions cannot flip between discover phases.
        // Snapshot refreshes are infallible -- a failed refresh only delays
        // the next one -- so its `result()` is Ok once the watch is ready,
        // which is awaited at startup.
        let snapshot = self.snapshot_watch.token();
        let snapshot = snapshot.result().unwrap();

        let (status, result) = self.process(row, snapshot, pool).await?;
        tracing::info!(id=%task_id, %time_queued, ?status, "finished");
        inbox.clear();
        Ok(DiscoverOutcome::Resolved {
            id: task_id,
            draft_id,
            result,
            status,
        })
    }
}

impl DiscoverExecutor {
    #[tracing::instrument(err, skip_all, fields(id=?row.id, draft_id = ?row.draft_id, user_id = %row.user_id))]
    async fn process(
        &self,
        row: Row,
        snapshot: &control_plane_api::Snapshot,
        pool: &sqlx::PgPool,
    ) -> anyhow::Result<(JobStatus, ProcessResult)> {
        tracing::info!(
            %row.capture_name,
            ?row.connector_tag_id,
            %row.created_at,
            %row.data_plane_name,
            %row.draft_id,
            ?row.image,
            %row.logs_token,
            %row.updated_at,
            %row.user_id,
            "processing discover",
        );

        // A discover having a connector tag replaces the capture's endpoint
        // with the tag's image and the row's `endpoint_config`.
        // Otherwise, the drafted or live capture provides its endpoint.
        let tag_endpoint = row.connector_tag_id.map(|_| models::ConnectorConfig {
            image: row
                .image
                .clone()
                .expect("connector_tag_id is a foreign key"),
            config: row.endpoint_config.0.clone().into(),
        });
        let subject = models::authz::Subject::unrestricted(row.user_id);
        // A discover validates and edits the capture's spec, so the user must
        // hold SpecEdit to the capture's name -- without it they could never
        // publish the result. The check is deliberately unconditional: a pure
        // function of the grant graph and the requested name, never of whether
        // a spec exists at that name, so its outcome discloses nothing about
        // other tenants' catalogs.
        if !snapshot.is_user_authorized(
            &subject,
            &row.capture_name,
            models::authz::CapabilityBit::SpecEdit,
        ) {
            // Request an early background refresh: the grant may have been
            // committed after this Snapshot was taken, and cancelling narrows
            // the staleness window for a manual retry.
            snapshot.revoke.cancel();
            tracing::warn!(capture_name = %row.capture_name, "user is not authorized to edit the capture spec");
            let errors = vec![models::draft_error::Error {
                scope: Some(
                    tables::synthetic_scope(models::CatalogType::Capture, &row.capture_name)
                        .to_string(),
                ),
                catalog_name: row.capture_name.clone(),
                detail: format!(
                    "user is not authorized to edit specs under '{}'; if this access was granted recently, please retry in a moment",
                    row.capture_name
                ),
            }];
            return Ok((JobStatus::NotAuthorized, Err(errors)));
        }

        // Data-plane authorization: unlike the capture check above, resolving
        // the plane consults what exists in the Snapshot, so an unauthorized
        // plane and a missing one are deliberately indistinguishable.
        //
        // TODO: no capability bit means "may use this data plane", so this
        // requires the `Viewer` bundle. Such a bit would authorize deploying
        // tasks into the data plane, and operating on them there.
        let Some(data_plane) = snapshot
            .is_user_authorized(
                &subject,
                &row.data_plane_name,
                models::authz::CapabilityBundle::Viewer,
            )
            .then(|| snapshot.data_plane_by_catalog_name(&row.data_plane_name))
            .flatten()
            .filter(|data_plane| data_plane.can_sign())
        else {
            // Request an early background refresh: the plane, its grant, or its
            // HMAC keys may have landed after this Snapshot was taken, and
            // cancelling narrows the staleness window for a manual retry.
            snapshot.revoke.cancel();
            tracing::warn!(data_plane_name = ?row.data_plane_name, "data-plane not found or user may not be authorized");
            return Ok(precheck_failed(JobStatus::NoDataPlane));
        };

        let prepared = prepare_discover(
            subject,
            row.draft_id,
            models::Capture::new(&row.capture_name),
            tag_endpoint,
            row.logs_token,
            data_plane.control_id,
            snapshot,
            pool,
        )
        .await;

        let result = match prepared {
            Ok(disco) => self.handler.discover(pool, disco).await,
            Err(e) => Err(e),
        };

        match result {
            Ok(output) if output.is_success() => Ok((JobStatus::Success, Ok(output.draft))),
            Ok(output) => {
                let draft_errs = output
                    .draft
                    .errors
                    .iter()
                    .map(tables::Error::to_draft_error)
                    .collect::<Vec<_>>();
                Ok((JobStatus::DiscoverFailed, Err(draft_errs)))
            }
            Err(err) => {
                let draft_errors = vec![models::draft_error::Error {
                    scope: Some(
                        tables::synthetic_scope(models::CatalogType::Capture, &row.capture_name)
                            .to_string(),
                    ),
                    catalog_name: row.capture_name.clone(),
                    detail: format!("{:#}", err),
                }];
                Ok((JobStatus::DiscoverFailed, Err(draft_errors)))
            }
        }
    }
}

/// Resolves the specs to be used as the base for a discover, and returns them
/// as part of a fully prepared `Discover`. The capture is taken from the
/// draft, or else from the live capture. A `tag_endpoint` replaces the
/// capture's endpoint, and is also the endpoint of a starter capture
/// constructed if neither exists. Without a `tag_endpoint`, the drafted or
/// live capture must exist and provides its endpoint. All other specs in the
/// given draft will be loaded as they are and used as the base for the merge
/// after the discover completes.
async fn prepare_discover<'a>(
    subject: models::authz::Subject,
    draft_id: Id,
    capture_name: models::Capture,
    tag_endpoint: Option<models::ConnectorConfig>,
    logs_token: uuid::Uuid,
    data_plane_id: models::Id,
    snapshot: &'a control_plane_api::Snapshot,
    pool: &sqlx::PgPool,
) -> anyhow::Result<Discover<'a>> {
    let mut draft = draft::load_draft(draft_id, pool)
        .await
        .context("loading draft")?;

    // Fetch any live capture up-front: an existing task's creation date —
    // embedded in its control-plane Id — is carried on the Discover request,
    // so that re-discovers resolve connector feature-flag defaults as the
    // running task does. It's empty for a task which doesn't exist yet.
    //
    // process() already required the user hold SpecEdit to the capture, but
    // this fetch *discloses* the live model into the user's draft, and
    // disclosure is CatalogRead's axis — so the fetch filters on CatalogRead
    // in its own right rather than leaning on the convention that bundles
    // conveying SpecEdit convey CatalogRead too. Under a SpecEdit-only
    // grant the discover proceeds with the live capture treated as absent.
    let name = &[capture_name.to_string()];
    let live = live_specs::get_live_specs_filtered(
        &subject,
        name,
        models::authz::CapabilityBit::CatalogRead,
        snapshot,
        pool,
    )
    .await?;
    let live_capture = live.captures.into_iter().next();
    let live_capture_exists = live_capture.is_some();
    let created_at = live_capture
        .as_ref()
        .map(|l| l.control_id.timestamp().date_naive().to_string())
        .unwrap_or_default();

    if let Some(drafted) = draft.captures.get_mut_by_key(&capture_name) {
        if let (Some(model), Some(endpoint)) = (drafted.model.as_mut(), tag_endpoint) {
            model.endpoint = models::CaptureEndpoint::Connector(endpoint);
        }
    } else if let Some(tables::LiveCapture {
        capture,
        last_pub_id,
        mut model,
        ..
    }) = live_capture
    {
        if let Some(endpoint) = tag_endpoint {
            model.endpoint = models::CaptureEndpoint::Connector(endpoint);
        }
        draft.captures.insert(tables::DraftCapture {
            capture: capture.clone(),
            model: Some(model),
            expect_pub_id: Some(last_pub_id),
            data_plane_id: models::Id::zero(),
            scope: tables::synthetic_scope(models::CatalogType::Capture, &capture_name),
            is_touch: true, // This will get updated if the discover returns any changes
        });
    } else if let Some(endpoint) = tag_endpoint {
        // There's no existing live or draft spec, so insert a starter spec.
        let new_model = models::CaptureDef {
            endpoint: models::CaptureEndpoint::Connector(endpoint),
            auto_discover: Some(models::AutoDiscover {
                add_new_bindings: true,
                evolve_incompatible_collections: true,
            }),
            interval: models::CaptureDef::default_interval(),
            redact_salt: None,
            secrets: Default::default(),
            persistent_disk: None,
            vmm: false,
            egress: None,
            shards: models::ShardTemplate::default(),
            expect_pub_id: None,
            bindings: Vec::new(),
            delete: false,
            reset: false,
        };
        draft.captures.insert(tables::DraftCapture {
            capture: capture_name.clone(),
            model: Some(new_model),
            expect_pub_id: Some(Id::zero()),
            data_plane_id: models::Id::zero(),
            scope: tables::synthetic_scope(models::CatalogType::Capture, &capture_name),
            is_touch: false,
        });
    } else {
        anyhow::bail!(
            "capture '{capture_name}' must be drafted, or be a live capture you may read"
        );
    }

    let discover::Options {
        update_only,
        reset_on_key_change,
    } = draft
        .captures
        .get_by_key(&capture_name)
        .and_then(|row| row.model.as_ref())
        .map(|model| discover::Options::for_capture(model, live_capture_exists))
        .unwrap_or_default();
    Ok(Discover {
        subject,
        filter_user_authz: true,
        capture_name,
        data_plane_id,
        draft,
        update_only,
        reset_on_key_change,
        logs_token,
        created_at,
        snapshot,
    })
}

#[cfg(test)]
mod test {
    use std::str::FromStr;

    use models::Id;
    use uuid::Uuid;

    #[tokio::test]
    async fn test_prepare_discover() {
        let harness =
            crate::integration_tests::harness::TestHarness::init("test_prepare_discover").await;

        sqlx::query(
            r#"
            with
            p1 as (
                insert into user_grants(user_id, object_role, capability) values
                ('11111111-1111-1111-1111-111111111111', 'aliceCo/', 'admin')
            ),
            p2 as (
                insert into drafts (id, user_id) values
                ('eeeeeeeeeeeeeeee', '11111111-1111-1111-1111-111111111111')
            ),
            p3 as (
                insert into draft_specs (draft_id, catalog_name, spec_type, spec) values
                ('eeeeeeeeeeeeeeee', 'aliceCo/dir/source-thingy', 'capture', '{
                    "bindings": [ ],
                    "endpoint": { "connector": { "config": { "a": "draftedA" }, "image": "draft/image" } },
                    "interval": "10m"
                }'),
                ('eeeeeeeeeeeeeeee', 'aliceCo/dir/another-thingy', 'collection', '{
                    "schema": { "const": 42 },
                    "key": ["/id"]
                }')
            ),
            p4 as (
                -- The live model is ignored due to the presence of the drafted capture,
                -- but the task's creation date (embedded in its id) is resolved into
                -- the prepared Discover.
                insert into live_specs (id, catalog_name, spec_type, controller_task_id, spec, built_spec) values
                ('0011223344556677'::flowid, 'aliceCo/dir/source-thingy', 'capture', '1122334455667788'::flowid, '{
                    "bindings": [ {"resource": {}, "target": "who/cares" } ],
                    "endpoint": { "connector": { "config": { "a": "liveA" }, "image": "live/image" } },
                    "interval": "90m"
                }', '{}')
            ),
            p5 as (
                insert into internal.tasks (task_id, task_type) values ('1122334455667788'::flowid, 2)
                on conflict do nothing
            )
            select 1;
            "#,
        )
        .execute(&harness.pool)
        .await
        .unwrap();

        let draft_id = Id::from_hex("eeeeeeeeeeeeeeee").unwrap();
        let user_id = Uuid::from_str("11111111-1111-1111-1111-111111111111").unwrap();
        let capture_name = models::Capture::new("aliceCo/dir/source-thingy");
        let endpoint_config = models::RawValue::from_str(r#"{"a": "discoversA"}"#).unwrap();
        let logs_token = Uuid::from_str("22222222-3333-4444-5555-666666666666").unwrap();
        let image_composed = String::from("discovers/image:tag");
        let data_plane_id = Id::zero();

        // The authorization Snapshot must reflect the grants inserted above.
        harness.refresh_snapshot().await;
        let snapshot = harness.snapshot_watch.token();

        let result = super::prepare_discover(
            models::authz::Subject::unrestricted(user_id),
            draft_id,
            capture_name.clone(),
            Some(models::ConnectorConfig {
                image: image_composed.clone(),
                config: endpoint_config,
            }),
            logs_token,
            data_plane_id,
            snapshot.result().unwrap(),
            &harness.pool,
        )
        .await
        .unwrap();

        assert_eq!(capture_name, result.capture_name);

        assert_eq!(Id::zero(), result.data_plane_id);

        assert_eq!(logs_token, result.logs_token);
        assert_eq!(user_id, result.subject.user_id);
        // The drafted capture has no `autoDiscover` and is live,
        // so new bindings are added as disabled.
        assert!(result.update_only);

        // The draft should contain everything that was already drafted
        assert_eq!(1, result.draft.captures.len());
        assert_eq!(1, result.draft.collections.len());
        assert_eq!(2, result.draft.spec_count());

        // The resolved capture should use the endpoint config from the discovers row
        let model = result
            .draft
            .captures
            .get_by_key(&capture_name)
            .unwrap()
            .model
            .as_ref()
            .unwrap();
        let models::CaptureEndpoint::Connector(cfg) = &model.endpoint else {
            panic!("expected connector endpoint, got: {:?}", model.endpoint);
        };
        assert!(cfg.config.get().contains("discoversA"));
        assert_eq!(image_composed, cfg.image);

        // The prepared Discover resolved the task's creation date from the
        // timestamp embedded in the live spec's id.
        let expect_date = Id::from_hex("0011223344556677")
            .unwrap()
            .timestamp()
            .date_naive()
            .to_string();
        assert_eq!(expect_date, result.created_at);

        // Without a tag endpoint, the drafted capture's endpoint is used as-is.
        let result = super::prepare_discover(
            models::authz::Subject::unrestricted(user_id),
            draft_id,
            capture_name.clone(),
            None,
            logs_token,
            data_plane_id,
            snapshot.result().unwrap(),
            &harness.pool,
        )
        .await
        .unwrap();

        let model = result
            .draft
            .captures
            .get_by_key(&capture_name)
            .unwrap()
            .model
            .as_ref()
            .unwrap();
        let models::CaptureEndpoint::Connector(cfg) = &model.endpoint else {
            panic!("expected connector endpoint, got: {:?}", model.endpoint);
        };
        assert!(cfg.config.get().contains("draftedA"));
        assert_eq!("draft/image", cfg.image);

        // Without a tag endpoint, a capture that's neither drafted nor live
        // cannot be discovered.
        let err = super::prepare_discover(
            models::authz::Subject::unrestricted(user_id),
            draft_id,
            models::Capture::new("aliceCo/dir/source-missing"),
            None,
            logs_token,
            data_plane_id,
            snapshot.result().unwrap(),
            &harness.pool,
        )
        .await
        .err()
        .unwrap();
        insta::assert_snapshot!(format!("{err:#}"), @"capture 'aliceCo/dir/source-missing' must be drafted, or be a live capture you may read");
    }
}
