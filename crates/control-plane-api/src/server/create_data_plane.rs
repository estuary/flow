use crate::publications::{
    DoNotRetry, DraftPublication, NoopInitialize, NoopWithCommit, PruneUnboundCollections,
};
use crate::storage_mappings::{fetch_storage_mappings, upsert_storage_mapping};
use anyhow::Context;
use validator::Validate;

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum Category {
    Managed,
    Manual(Manual),
}

#[derive(serde::Deserialize, schemars::JsonSchema, Validate)]
#[serde(rename_all = "camelCase")]
pub struct Manual {
    /// Address of brokers in this data-plane.
    #[validate(url)]
    broker_address: String,
    /// Address of reactors in this data-plane.
    #[validate(url)]
    reactor_address: String,
    /// sops document `{"hmac_keys": [...]}` of the data-plane's base64 HMAC
    /// keys, which the control-plane must be able to decrypt.
    encrypted_hmac_keys: models::RawValue,
    /// Kafka-protocol address of Dekaf in this data-plane (tls:// URL).
    #[serde(default)]
    dekaf_address: Option<String>,
    /// Schema registry HTTP address of Dekaf in this data-plane (https:// URL).
    #[serde(default)]
    dekaf_registry_address: Option<String>,
}

#[derive(serde::Deserialize, schemars::JsonSchema, Validate)]
#[serde(rename_all = "camelCase")]
pub struct Request {
    /// Base name of this data-plane, such as "gcp-us-central1-c1".
    #[validate(nested)]
    name: models::Token,

    /// Private tenant to which this data-plane is provisioned,
    /// or if None the data-plane is public.
    #[validate(nested)]
    #[serde(default)]
    private: Option<models::Prefix>,

    #[validate(nested)]
    category: Category,
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Response {}

#[axum::debug_handler(state=std::sync::Arc<crate::App>)]
#[tracing::instrument(skip(app, env, category), ret, err(Debug, level = tracing::Level::WARN))]
pub async fn create_data_plane(
    axum::extract::State(app): axum::extract::State<std::sync::Arc<crate::App>>,
    env: crate::Envelope,
    super::Request(Request {
        name,
        private,
        category,
    }): super::Request<Request>,
) -> Result<axum::Json<Response>, crate::server::error::ApiError> {
    let claims = env.claims()?;

    // TODO: no capability bit means "may provision data planes", so this
    // requires the `Admin` bundle on `ops/`. Such a bit would authorize
    // creating data planes and their grants.
    let policy_result = super::evaluate_names_authorization(
        env.snapshot(),
        env.subject()?,
        claims.email.as_deref(),
        models::authz::CapabilityBundle::Admin,
        ["ops/"],
    );
    let (_expiry, ()) = env.authorization_outcome(policy_result).await?;

    let (data_plane_fqdn, base_name, pulumi_stack) = match &private {
        None => (
            format!("{name}.dp.estuary-data.com"), // 'aws-eu-west-1-c1.dp.estuary-data.com'
            format!("public/{name}"),              // 'public/aws-eu-west-1-c1'
            format!("public-{name}"),              // 'public-aws-eu-west-1-c1'
        ),
        Some(prefix) => {
            let base_name = format!("private/{prefix}{name}");
            (
                // '9e571ae54b74e18.dp.estuary-data.com'
                format!(
                    "{:x}.dp.estuary-data.com",
                    xxhash_rust::xxh3::xxh3_64(base_name.as_bytes()),
                ),
                // 'private/AcmeCo/aws-eu-west-1-c1'
                base_name,
                // 'private-AcmeCo-aws-eu-west-2-c3'
                format!("private-{}-{name}", prefix.trim_end_matches("/")),
            )
        }
    };
    std::mem::drop(name); // Use `base_name` only.

    let data_plane_name = format!("ops/dp/{base_name}");

    if super::public::graphql::parse_data_plane_name(&data_plane_name).is_none() {
        return Err(tonic::Status::invalid_argument(format!(
            "data plane name '{data_plane_name}' does not match the expected format (e.g., 'ops/dp/public/aws-us-east-1-c1')",
        ))
        .into());
    }

    let ops_l1_inferred_name = format!("ops/rollups/L1/{base_name}/inferred-schemas");
    let ops_l1_stats_name = format!("ops/rollups/L1/{base_name}/catalog-stats");
    let ops_l1_events_name = format!("ops/rollups/L1/{base_name}/events");
    let ops_l2_inferred_transform = format!("from.{data_plane_fqdn}");
    let ops_l2_stats_transform = format!("from.{data_plane_fqdn}");
    let ops_l2_events_transform = format!("from.{data_plane_fqdn}");
    let ops_logs_name = format!("ops/tasks/{base_name}/logs");
    let ops_stats_name = format!("ops/tasks/{base_name}/stats");

    let (
        broker_address,
        reactor_address,
        dekaf_address,
        dekaf_registry_address,
        encrypted_hmac_keys,
    ) = match category {
        Category::Managed => (
            format!("https://gazette.{data_plane_fqdn}"),
            format!("https://reactor.{data_plane_fqdn}"),
            // dekaf_address and dekaf_registry_address are set by the
            // data-plane-controller when Dekaf is actually deployed.
            None,
            None,
            None,
        ),
        Category::Manual(Manual {
            broker_address,
            reactor_address,
            encrypted_hmac_keys,
            dekaf_address,
            dekaf_registry_address,
        }) => {
            // Every Snapshot refresh decrypts these keys, and a refresh fails
            // if any data-plane's keys fail to decrypt. Reject them here instead.
            let hmac_keys = super::snapshot::decrypt_hmac_keys(&encrypted_hmac_keys)
                .await
                .map_err(|err| {
                    tonic::Status::invalid_argument(format!(
                        "failed to decrypt encryptedHmacKeys: {err:#}"
                    ))
                })?;
            tokens::jwt::parse_base64_hmac_keys(hmac_keys.iter())?;

            (
                broker_address,
                reactor_address,
                dekaf_address,
                dekaf_registry_address,
                Some(encrypted_hmac_keys),
            )
        }
    };

    // Grant a private tenant access to their data-plane and task logs & stats.
    // These grants are always safe to create for every tenant, but we only
    // bother to do it for tenants which are actively creating private data-planes.
    if let Some(prefix) = &private {
        // The `ops/dp/private/<tenant>/` grant delegates the
        // `ManageDataPlane` bundle. Legacy `read` stays in `capability`
        // for RLS / `user_roles()` access. The `ops/tasks/private/` grant
        // is strictly for log/stats visibility and stays plain `read`.
        sqlx::query!(
            r#"
            insert into role_grants (subject_role, object_role, capability, bundles, detail) values
                ($1::text, 'ops/dp/private/' || $1, 'read', $2::capability_bundle[], 'private data-plane'),
                ($1::text, 'ops/tasks/private/' || $1, 'read', $3::capability_bundle[], 'private data-plane')
            on conflict do nothing
            "#,
            &prefix as &str,
            &[models::authz::CapabilityBundle::ManageDataPlane]
                as &[models::authz::CapabilityBundle],
            &[] as &[models::authz::CapabilityBundle],
        )
        .execute(&env.pg_pool)
        .await?;
    }

    let insert = sqlx::query!(
        r#"
        insert into data_planes (
            data_plane_name,
            data_plane_fqdn,
            ops_logs_name,
            ops_stats_name,
            ops_l1_inferred_name,
            ops_l1_stats_name,
            ops_l1_events_name,
            ops_l2_inferred_transform,
            ops_l2_stats_transform,
            ops_l2_events_transform,
            broker_address,
            reactor_address,
            dekaf_address,
            dekaf_registry_address,
            hmac_keys,
            encrypted_hmac_keys,
            enable_l2,
            pulumi_stack
        ) values (
            $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
            '{}', coalesce($15, '{}'::json), $16, $17
        )
        on conflict (data_plane_name) do update set
            broker_address = $11,
            reactor_address = $12,
            dekaf_address = coalesce($13, data_planes.dekaf_address),
            dekaf_registry_address = coalesce($14, data_planes.dekaf_registry_address),
            -- A Managed plane passes no keys: keep those already present.
            encrypted_hmac_keys = coalesce($15, data_planes.encrypted_hmac_keys)
        returning logs_token
        ;
        "#,
        &data_plane_name as &String,
        data_plane_fqdn,
        &ops_logs_name as &String,
        &ops_stats_name as &String,
        &ops_l1_inferred_name as &String,
        &ops_l1_stats_name as &String,
        &ops_l1_events_name as &String,
        &ops_l2_inferred_transform,
        &ops_l2_stats_transform,
        &ops_l2_events_transform,
        broker_address,
        reactor_address,
        &dekaf_address as &Option<String>,
        &dekaf_registry_address as &Option<String>,
        &encrypted_hmac_keys as &Option<models::RawValue>,
        encrypted_hmac_keys.is_some(), // Enable L2 if HMAC keys are defined at creation.
        pulumi_stack,
    )
    .fetch_one(&env.pg_pool)
    .await?;

    // We made changes to `data_planes` that must be visible to the
    // DraftPublication we're about to attempt, which resolves
    // `default_data_plane_name` through its threaded Snapshot.
    //
    // Re-sample the App's Watch to observe a newer Snapshot.
    let horizon = tokens::now();
    let refresh = loop {
        let refresh = app.snapshot.token();
        let snapshot = refresh.result().expect("Snapshot refresh never fails");

        if snapshot.taken > horizon {
            break refresh;
        }
        snapshot.request_refresh();
        tracing::info!(?horizon, taken = ?snapshot.taken, "awaiting a future Snapshot");
        () = refresh.expired().await;
    };

    // Install ops logs and stats collections, as well as L1 roll-ups.
    //
    // Three of the L1 roll-ups are derivations, and validating a derivation
    // issues a Validate RPC to its connector, routed *through this very plane*.
    // The plane must therefore already sign claims and answer on the wire:
    //
    //  * A Manual plane passes its encrypted HMAC keys in the request and is registered
    //    only once it serves (the local stack's plane-link unit), so this
    //    publication and its subsequent activations succeed.
    //
    //  * A Managed plane is created keyless and un-provisioned, so this
    //    publication fails on "no usable HMAC key". After data-plane-controller
    //    brings the plane up, the client calls us again to upsert keys
    //    and that attempt succeeds.
    let draft_str = include_str!("../../../../ops-catalog/data-plane-template.bundle.json")
        .replace("BASE_NAME", &base_name);
    let mut draft: tables::DraftCatalog = serde_json::from_str::<models::Catalog>(&draft_str)
        .unwrap()
        .into();

    // c2's catalog-stats L1 is `.../catalog-stats-v2`. Publishing the template's
    // L1 would drop the old L1's `notAfter`, or re-create it once deleted.
    if base_name == "public/gcp-us-central1-c2" {
        draft.collections.remove_by_key(&models::Collection::new(
            "ops/rollups/L1/public/gcp-us-central1-c2/catalog-stats",
        ));
    }

    let publication = DraftPublication {
        subject: env.subject()?.clone(),
        logs_token: insert.logs_token,
        draft,
        dry_run: false,
        detail: Some(format!("publication for data-plane {base_name}")),
        // We've already validated that the user can admin `ops/`,
        // so further authZ checks are unnecessary.
        verify_user_authz: false,
        snapshot: refresh.result().unwrap(),
        default_data_plane_name: Some(data_plane_name.clone()),
        initialize: NoopInitialize,
        finalize: PruneUnboundCollections,
        retry: DoNotRetry,
        with_commit: NoopWithCommit,
    };
    let result = app
        .publisher
        .publish(publication)
        .await
        .context("publishing ops catalog")?;

    for err in result.draft_errors() {
        tracing::error!(error = ?err, "create-data-plane build error");
    }
    let _result = result.error_for_status()?;

    // Update storage mappings for private data planes to add the new data plane as the first option
    if let Some(tenant_prefix) = &private {
        let mut txn = app.pg_pool.begin().await?;
        let recovery_prefix = format!("recovery/{}", tenant_prefix);

        // Fetch existing storage mappings for this tenant
        let existing_mappings =
            fetch_storage_mappings(tenant_prefix, &recovery_prefix, &mut txn).await?;

        for mapping in existing_mappings {
            if mapping.catalog_prefix.starts_with("recovery/") {
                continue;
            }
            // Parse the existing spec
            let mut storage_spec: models::StorageDef = serde_json::from_str(mapping.spec.get())
                .context("deserializing existing storage mapping")?;

            // Add the new data plane to the front of the data_planes list
            // Remove it first if it already exists to avoid duplicates
            storage_spec.data_planes.retain(|dp| dp != &data_plane_name);
            storage_spec.data_planes.insert(0, data_plane_name.clone());

            // Update the storage mapping
            let detail = format!("updated by create-data-plane for {}", data_plane_name);
            upsert_storage_mapping(
                Some(&detail),
                &mapping.catalog_prefix,
                &storage_spec,
                &mut txn,
            )
            .await?;

            tracing::info!(
                tenant_prefix = %tenant_prefix,
                data_plane_name = %data_plane_name,
                "updated storage mapping to prioritize new data plane"
            );
        }

        txn.commit().await?;
    }

    tracing::info!(
        data_plane_fqdn,
        data_plane_name,
        ops_l1_inferred_name,
        ops_l1_stats_name,
        ops_logs_name,
        ops_stats_name,
        broker_address,
        reactor_address,
        ?dekaf_address,
        ?dekaf_registry_address,
        "data-plane created"
    );

    Ok(axum::Json(Response {}))
}

impl Validate for Category {
    fn validate(&self) -> Result<(), validator::ValidationErrors> {
        if let Self::Manual(manual) = &self {
            manual.validate()
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod test {
    use crate::test_server;

    /// Denial-path coverage of the `ops/` admin gate. Only denials are
    /// exercised end-to-end: an authorized request proceeds into data-plane
    /// provisioning, which is out of scope for authorization tests (and would
    /// panic in the test server's NoopBuilder). The allowed case is pinned by
    /// the gate's unit test in the parent module, and the grant walk it
    /// composes is covered by the `tables` crate.
    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_ops_admin_gate_denials(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let snapshot = test_server::snapshot(pool.clone(), false).await;
        let server = test_server::TestServer::start(pool, snapshot).await;

        let body = serde_json::json!({"name": "test-plane", "category": "managed"});

        // A request without a bearer token is unauthenticated.
        let response = server
            .rest_client()
            .post("/admin/create-data-plane", &body, None)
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
            .post("/admin/create-data-plane", &body, Some(&token))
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

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_manual_rejects_undecryptable_hmac_keys(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let alice = uuid::Uuid::from_bytes([0x11; 16]);
        sqlx::query("INSERT INTO user_grants (user_id, object_role, capability) VALUES ($1, 'ops/', 'admin')")
            .bind(alice)
            .execute(&pool)
            .await
            .unwrap();

        let snapshot = test_server::snapshot(pool.clone(), false).await;
        let server = test_server::TestServer::start(pool.clone(), snapshot).await;
        let token = server.make_access_token(alice, Some("alice@example.com"));

        let body = serde_json::json!({
            "name": "local-test-plane",
            "category": {"manual": {
                "brokerAddress": "https://broker.example",
                "reactorAddress": "https://reactor.example",
                "encryptedHmacKeys": {"hmac_keys": ["c2VjcmV0"]},
            }},
        });
        let response = server
            .rest_client()
            .post("/admin/create-data-plane", &body, Some(&token))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);

        let text = response.text().await.unwrap();
        assert!(
            text.contains("failed to decrypt encryptedHmacKeys"),
            "unexpected body: {text}"
        );

        let (count,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM data_planes WHERE data_plane_name = 'ops/dp/public/local-test-plane'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(count, 0);
    }
}
