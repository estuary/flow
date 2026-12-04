use crate::publications::{
    DoNotRetry, DraftPublication, NoopFinalize, NoopInitialize, NoopWithCommit,
};
use anyhow::Context;
use std::sync::Arc;
use validator::Validate;

#[derive(Debug, serde::Deserialize, schemars::JsonSchema, Validate)]
#[serde(rename_all = "camelCase")]
pub struct Request {
    #[serde(default)]
    default_data_plane: String,
    dry_run: bool,
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Response {
    diff: serde_json::Value,
}

#[axum::debug_handler]
#[tracing::instrument(
    skip(app),
    err(Debug, level = tracing::Level::WARN),
)]
pub async fn update_l2_reporting(
    axum::extract::State(app): axum::extract::State<Arc<crate::App>>,
    env: crate::Envelope,
    super::Request(Request {
        default_data_plane,
        dry_run,
    }): super::Request<Request>,
) -> Result<axum::Json<Response>, crate::ApiError> {
    let claims = env.claims()?;

    // TODO: no capability bit means "may manage platform reporting", so this
    // requires the `Admin` bundle on `ops/`. Such a bit would authorize
    // publishing the L2 reporting derivations.
    let policy_result = super::evaluate_names_authorization(
        env.snapshot(),
        env.subject()?,
        claims.email.as_deref(),
        models::authz::CapabilityBundle::Admin,
        ["ops/"],
    );
    let (_expiry, ()) = env.authorization_outcome(policy_result).await?;

    let template = include_str!("../../../../ops-catalog/reporting-L2-template.bundle.json");
    let tables::DraftCatalog { collections, .. } =
        serde_json::from_str::<models::Catalog>(template)
            .unwrap()
            .into();

    // Extract draft collection templates from the bundle.
    const L2_INFERRED_NAME: &str = "ops.us-central1.v1/inferred-schemas/L2";
    const L2_STATS_NAME: &str = "ops.us-central1.v1/catalog-stats-L2";
    const L2_STATS_NEW_NAME: &str = "ops/rollups/L2/catalog-stats";
    const L2_EVENTS_NAME: &str = "ops.us-central1.v1/events/L2";
    let mut l2_inferred: Option<tables::DraftCollection> = None;
    let mut l2_stats: Option<tables::DraftCollection> = None;
    let mut l2_stats_new: Option<tables::DraftCollection> = None;
    let mut l2_events: Option<tables::DraftCollection> = None;

    for row in collections {
        match row.collection.as_str() {
            L2_INFERRED_NAME => {
                l2_inferred = Some(row);
            }
            L2_STATS_NAME => {
                l2_stats = Some(row);
            }
            L2_STATS_NEW_NAME => {
                l2_stats_new = Some(row);
            }
            L2_EVENTS_NAME => {
                l2_events = Some(row);
            }
            _ => {
                return Err(tonic::Status::internal(format!(
                    "unrecognized template collection {}",
                    row.collection
                ))
                .into());
            }
        }
    }
    let (Some(mut l2_stats), Some(mut l2_stats_new), Some(mut l2_inferred), Some(mut l2_events)) =
        (l2_stats, l2_stats_new, l2_inferred, l2_events)
    else {
        return Err(tonic::Status::internal(
            "expected template to include L2 status, inferred schemas, and catalog stats",
        )
        .into());
    };

    let models::Derivation {
        transforms: l2_inferred_transforms,
        ..
    } = &mut l2_inferred.model.as_mut().unwrap().derive.as_mut().unwrap();

    let models::Derivation {
        transforms: l2_stats_transforms,
        using: l2_stats_using,
        ..
    } = &mut l2_stats.model.as_mut().unwrap().derive.as_mut().unwrap();

    let models::Derivation {
        transforms: l2_stats_new_transforms,
        using: l2_stats_new_using,
        ..
    } = &mut l2_stats_new
        .model
        .as_mut()
        .unwrap()
        .derive
        .as_mut()
        .unwrap();

    let models::Derivation {
        transforms: l2_events_transforms,
        ..
    } = &mut l2_events.model.as_mut().unwrap().derive.as_mut().unwrap();

    let models::DeriveUsing::Typescript(models::DeriveUsingTypescript {
        module: l2_stats_module_raw,
        ..
    }) = l2_stats_using
    else {
        return Err(
            tonic::Status::internal("L2 stats derivation must be a TypeScript module").into(),
        );
    };

    let models::DeriveUsing::Typescript(models::DeriveUsingTypescript {
        module: l2_stats_new_module_raw,
        ..
    }) = l2_stats_new_using
    else {
        return Err(tonic::Status::internal(
            "ops/rollups/L2/catalog-stats derivation must be a TypeScript module",
        )
        .into());
    };

    let mut l2_stats_module =
        r#"import * as Types from 'flow/ops.us-central1.v1/catalog-stats-L2.ts';

export class Derivation extends Types.IDerivation {"#
            .to_string();

    let mut l2_stats_new_module = r#"import * as Types from 'flow/ops/rollups/L2/catalog-stats.ts';

export class Derivation extends Types.IDerivation {"#
        .to_string();

    // Remove template placeholders (they're used only for tests of reporting tasks).
    l2_inferred_transforms.clear();
    l2_stats_transforms.clear();
    l2_stats_new_transforms.clear();
    l2_events_transforms.clear();

    // Add transforms for L1 derivations across all active data-planes.
    let data_planes = sqlx::query!(
        r#"
        select
            ops_l1_inferred_name  as "ops_l1_inferred_name: models::Collection",
            ops_l2_inferred_transform,
            ops_l1_stats_name     as "ops_l1_stats_name:    models::Collection",
            ops_l2_stats_transform,
            ops_l1_events_name    as "ops_l1_events_name:   models::Collection",
            ops_l2_events_transform,
            enable_l2
        from data_planes
        order by data_plane_name asc;
        "#,
    )
    .fetch_all(&env.pg_pool)
    .await?;

    for data_plane in &data_planes {
        l2_inferred_transforms.push(models::TransformDef {
            name: models::Transform::new(&data_plane.ops_l2_inferred_transform),
            source: models::Source::Collection(data_plane.ops_l1_inferred_name.clone()),
            disable: !data_plane.enable_l2,

            shuffle: models::Shuffle::Key(models::CompositeKey::new([models::JsonPointer::new(
                "/collection_name",
            )])),
            lambda: models::RawValue::from_value(&serde_json::json!(
                "select json($flow_document);"
            )),

            backfill: 0,
            priority: 0,
            read_delay: None,
        });

        l2_stats_transforms.push(models::TransformDef {
            name: models::Transform::new(&data_plane.ops_l2_stats_transform),
            source: models::Source::Collection(data_plane.ops_l1_stats_name.clone()),
            disable: !data_plane.enable_l2,

            backfill: 0,
            lambda: models::RawValue::default(),
            priority: 0,
            read_delay: None,
            shuffle: models::Shuffle::Any,
        });

        l2_stats_new_transforms.push(models::TransformDef {
            name: models::Transform::new(&data_plane.ops_l2_stats_transform),
            source: models::Source::Collection(data_plane.ops_l1_stats_name.clone()),
            disable: !data_plane.enable_l2,

            backfill: 0,
            lambda: models::RawValue::default(),
            priority: 0,
            read_delay: None,
            shuffle: models::Shuffle::Key(models::CompositeKey::new([models::JsonPointer::new(
                "/catalogName",
            )])),
        });

        l2_events_transforms.push(models::TransformDef {
            name: models::Transform::new(&data_plane.ops_l2_events_transform),
            source: models::Source::Collection(data_plane.ops_l1_events_name.clone()),
            disable: !data_plane.enable_l2,
            backfill: 0,
            lambda: models::RawValue::from_value(&serde_json::json!(
                "select json($flow_document);"
            )),
            priority: 0,
            read_delay: None,
            shuffle: models::Shuffle::Any,
        });

        if !data_plane.enable_l2 {
            l2_stats_module.push_str("\n/*");
        }
        l2_stats_module.push_str(&format!(
            r#"
    {method_name}(read: {{ doc: Types.{type_name}}}): Types.Document[] {{
        return [read.doc]
    }}"#,
            method_name = camel_case(&data_plane.ops_l2_stats_transform, false),
            type_name = format!(
                "Source{}",
                camel_case(&data_plane.ops_l2_stats_transform, true)
            )
        ));
        if !data_plane.enable_l2 {
            l2_stats_module.push_str("\n*/");
        }

        if !data_plane.enable_l2 {
            l2_stats_new_module.push_str("\n/*");
        }
        l2_stats_new_module.push_str(&format!(
            r#"
    {method_name}(read: {{ doc: Types.{type_name}}}): Types.Document[] {{
        return [read.doc]
    }}"#,
            method_name = camel_case(&data_plane.ops_l2_stats_transform, false),
            type_name = format!(
                "Source{}",
                camel_case(&data_plane.ops_l2_stats_transform, true)
            )
        ));
        if !data_plane.enable_l2 {
            l2_stats_new_module.push_str("\n*/");
        }

        // Keep reading from the "old" L1 stats derivation for one specific data
        // plane, which now has a new L1 derivation for the runtime-v2 migration.
        // Eventually this can be removed, once the old L1 has fully processed all
        // documents that it ever will.
        let old_l1_collection = "ops/rollups/L1/public/gcp-us-central1-c2/catalog-stats";
        // c2's original transform name, which keeps L2's read progress of the old L1.
        let old_l1_transform = "from.gcp-us-central1-c2.dp.estuary-data.com";
        let new_l1_collection = "ops/rollups/L1/public/gcp-us-central1-c2/catalog-stats-v2";

        if data_plane.ops_l1_stats_name.as_str() == new_l1_collection {
            l2_stats_transforms.push(models::TransformDef {
                name: models::Transform::new(old_l1_transform),
                source: models::Source::Collection(models::Collection::new(old_l1_collection)),
                disable: false,

                backfill: 0,
                lambda: models::RawValue::default(),
                priority: 0,
                read_delay: None,
                shuffle: models::Shuffle::Any,
            });

            l2_stats_new_transforms.push(models::TransformDef {
                name: models::Transform::new(old_l1_transform),
                source: models::Source::Collection(models::Collection::new(old_l1_collection)),
                disable: false,

                backfill: 0,
                lambda: models::RawValue::default(),
                priority: 0,
                read_delay: None,
                shuffle: models::Shuffle::Key(models::CompositeKey::new([
                    models::JsonPointer::new("/catalogName"),
                ])),
            });

            let method = format!(
                r#"
    {method_name}(read: {{ doc: Types.{type_name}}}): Types.Document[] {{
        return [read.doc]
    }}"#,
                method_name = camel_case(old_l1_transform, false),
                type_name = format!("Source{}", camel_case(old_l1_transform, true))
            );
            l2_stats_module.push_str(&method);
            l2_stats_new_module.push_str(&method);
        }
    }

    l2_stats_module.push_str("\n}\n");
    *l2_stats_module_raw = models::RawValue::from_value(&serde_json::json!(l2_stats_module));

    l2_stats_new_module.push_str("\n}\n");
    *l2_stats_new_module_raw =
        models::RawValue::from_value(&serde_json::json!(l2_stats_new_module));

    let draft = tables::DraftCatalog {
        collections: tables::DraftCollections::from_iter([
            l2_inferred,
            l2_stats,
            l2_stats_new,
            l2_events,
        ]),
        ..Default::default()
    };

    let logs_token = uuid::Uuid::new_v4();
    let publication = DraftPublication {
        subject: env.subject()?.clone(),
        logs_token,
        draft,
        dry_run,
        detail: Some(format!("publication for updating L2 reporting")),
        default_data_plane_name: if default_data_plane.trim().is_empty() {
            None
        } else {
            Some(default_data_plane.clone())
        },
        // We've already validated that the user can admin `ops/`,
        // so further authZ checks are unnecessary.
        verify_user_authz: false,
        snapshot: env.snapshot(),
        initialize: NoopInitialize,
        finalize: NoopFinalize,
        retry: DoNotRetry,
        with_commit: NoopWithCommit,
    };
    let result = app
        .publisher
        .publish(publication)
        .await
        .context("publishing L2 reporting catalog")?;

    for err in result.draft_errors() {
        tracing::error!(error = ?err, "update-l2-reporting build error");
    }
    let result = result.error_for_status()?;

    let (live, draft) = (result.live.collections, result.draft.collections);
    tracing::info!(%logs_token, %dry_run, "updated L2 reporting");

    let previous = serde_json::json!({
        "l2_inferred": live.get_by_key(&models::Collection::new(L2_INFERRED_NAME)).map(|r| &r.model),
        "l2_stats": live.get_by_key(&models::Collection::new(L2_STATS_NAME)).map(|r| &r.model),
        "l2_stats_new": live.get_by_key(&models::Collection::new(L2_STATS_NEW_NAME)).map(|r| &r.model),
        "l2_events": live.get_by_key(&models::Collection::new(L2_EVENTS_NAME)).map(|r| &r.model),
    });
    let next = serde_json::json!({
        "l2_inferred": draft.get_by_key(&models::Collection::new(L2_INFERRED_NAME)).map(|r| &r.model),
        "l2_stats": draft.get_by_key(&models::Collection::new(L2_STATS_NAME)).map(|r| &r.model),
        "l2_stats_new": draft.get_by_key(&models::Collection::new(L2_STATS_NEW_NAME)).map(|r| &r.model),
        "l2_events": draft.get_by_key(&models::Collection::new(L2_EVENTS_NAME)).map(|r| &r.model),
    });

    Ok(axum::Json(Response {
        diff: serde_json::json!(doc::diff(Some(&next), Some(&previous))),
    }))
}

// Copied from crates/derive-typescript/src/codegen/mod.rs
fn camel_case(name: &str, mut upper: bool) -> String {
    let mut w = String::new();

    for c in name.chars() {
        if !c.is_alphanumeric() {
            upper = true
        } else if upper {
            w.extend(c.to_uppercase());
            upper = false;
        } else {
            w.push(c);
        }
    }
    w
}

#[cfg(test)]
mod test {
    use crate::test_server;

    /// Denial-path coverage of the `ops/` admin gate, mirroring the
    /// create-data-plane tests: with the gate's policy shared, per-endpoint
    /// wiring is what remains to regress. Only denials are exercised
    /// end-to-end — an authorized request proceeds into the L2 template
    /// publication, which is out of scope for authorization tests. Allowed
    /// cases are pinned by the gate's unit tests in the parent module.
    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_ops_admin_gate_denials(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let snapshot = test_server::snapshot(pool.clone(), false).await;
        let server = test_server::TestServer::start(pool, snapshot).await;

        let body = serde_json::json!({"dryRun": true});

        // A request without a bearer token is unauthenticated.
        let response = server
            .rest_client()
            .post("/admin/update-l2-reporting", &body, None)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::UNAUTHORIZED);

        // Alice admins aliceCo/ but holds nothing on ops/. The test Snapshot
        // post-dates the request, so the denial is terminal rather than a
        // 307 authorization retry.
        let alice = uuid::Uuid::from_bytes([0x11; 16]);
        let token = server.make_access_token(alice, Some("alice@example.com"));
        let response = server
            .rest_client()
            .post("/admin/update-l2-reporting", &body, Some(&token))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::FORBIDDEN);

        let text = response.text().await.unwrap();
        assert!(
            text.contains("the presented credential (user: alice@example.com) lacks the capability bits required for this operation against 'ops/'"),
            "unexpected denial body: {text}"
        );
    }
}
