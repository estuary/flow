//! GraphQL operations over [`crate::sandboxes`].

use async_graphql::Context;
use std::sync::Arc;

/// A Linux environment that runs the user's shell commands. While it runs, an
/// instance hosts it. What it keeps while it's stopped is its `/work`.
#[derive(Debug, async_graphql::SimpleObject)]
pub struct Sandbox {
    pub catalog_name: models::Name,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub state: SandboxState,
    /// When `/work` was last saved, as the sandbox stopped. Null if it never
    /// stopped.
    pub snapshot_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, async_graphql::Enum)]
pub enum SandboxState {
    /// An instance is starting, and the saved `/work` is restored onto it.
    Starting,
    /// The sandbox runs commands. It stops once it runs none for a while.
    Running,
    /// `/work` is being saved, and then the instance terminated.
    Stopping,
    /// The sandbox has no instance. Start it to run commands.
    Stopped,
    /// The sandbox lost its `/work`, and can't start again. Delete it.
    Failed,
}

impl From<crate::sandboxes::Sandbox> for Sandbox {
    fn from(sandbox: crate::sandboxes::Sandbox) -> Self {
        use crate::sandboxes::Status;

        let state = match sandbox.status {
            Status::Starting => SandboxState::Starting,
            Status::Running => SandboxState::Running,
            Status::Stopping => SandboxState::Stopping,
            Status::Stopped => SandboxState::Stopped,
            Status::Failed => SandboxState::Failed,
        };
        Self {
            catalog_name: models::Name::new(sandbox.catalog_name),
            created_at: sandbox.created_at,
            state,
            snapshot_at: sandbox.snapshot_at,
        }
    }
}

#[derive(Debug, Default)]
pub struct SandboxesQuery;

#[async_graphql::Object]
impl SandboxesQuery {
    async fn sandbox(
        &self,
        ctx: &Context<'_>,
        catalog_name: models::Name,
    ) -> async_graphql::Result<Option<Sandbox>> {
        let env = ctx.data::<crate::Envelope>()?;

        // fetch_sandbox will return nothing if the user doesn't own the sandbox at catalog_name
        Ok(fetch_sandbox(env, catalog_name.as_str())
            .await?
            .map(Sandbox::from))
    }

    async fn sandboxes(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<Sandbox>> {
        let env = ctx.data::<crate::Envelope>()?;
        let claims = env.claims()?;

        // A sandbox is readable only by the user who created it.
        // TODO: Authorize by prefix once a sandbox read capability exists,
        // passing `authorized_prefixes` for that capability to `fetch`.
        let names = sqlx::query_scalar!(
            "select catalog_name from internal.sandboxes where user_id = $1",
            claims.sub,
        )
        .fetch_all(&env.pg_pool)
        .await
        .map_err(|err| {
            tracing::error!(?err, %claims.sub, "failed to list sandbox names");
            async_graphql::Error::new("failed to list sandboxes")
        })?;

        let sandboxes = crate::sandboxes::fetch(&env.pg_pool, &names, &[])
            .await
            .map_err(|err| {
                tracing::error!(?err, %claims.sub, "failed to list sandboxes");
                async_graphql::Error::new("failed to list sandboxes")
            })?;

        Ok(sandboxes.into_iter().map(Sandbox::from).collect())
    }
}

#[derive(Debug, Default)]
pub struct SandboxesMutation;

#[async_graphql::Object]
impl SandboxesMutation {
    /// Returns the sandbox while it's STARTING. Poll its state until it's
    /// RUNNING.
    async fn sandbox_create(
        &self,
        ctx: &Context<'_>,
        catalog_name: models::Name,
    ) -> async_graphql::Result<Sandbox> {
        let env = ctx.data::<crate::Envelope>()?;
        let claims = env.claims()?;
        super::verify_authorization(
            env,
            [catalog_name.as_str()],
            models::authz::CapabilityBit::CreateSandbox,
        )
        .await?;

        let tenant = models::tenant_from(catalog_name.as_str());
        let accepted = super::legal_terms::check_consent(
            &env.pg_pool,
            tenant,
            super::legal_terms::LegalTermsType::Sandbox,
            super::legal_terms::ConsentVersion::Gte(1),
        )
        .await
        .map_err(|error| {
            async_graphql::Error::new_with_source(
                anyhow::Error::new(error).context("checking sandbox agreement acceptance"),
            )
        })?;
        if !accepted {
            return Err(async_graphql::Error::new(format!(
                "The tenant must accept a sandbox agreement before creating sandboxes. Accept at {}",
                consent_url(tenant)
            )));
        }
        let providers = &ctx.data::<Arc<crate::App>>()?.sandbox_providers;

        let sandbox =
            crate::sandboxes::create(providers, &env.pg_pool, claims.sub, catalog_name.as_str())
                .await
                .map_err(|err| match err {
                    crate::sandboxes::CreateError::Other(err) => {
                        tracing::error!(?err, %claims.sub, "failed to create sandbox");
                        async_graphql::Error::new(format!("failed to create sandbox: {err:#}"))
                    }
                    refused => async_graphql::Error::new(refused.to_string()),
                })?;

        tracing::info!(%claims.sub, %sandbox.id, "created sandbox");
        Ok(sandbox.into())
    }

    /// Asks a STOPPED sandbox to start, and returns it as it is now. Poll its
    /// state until it's RUNNING. A FAILED sandbox can't start.
    async fn sandbox_start(
        &self,
        ctx: &Context<'_>,
        catalog_name: models::Name,
    ) -> async_graphql::Result<Sandbox> {
        let env = ctx.data::<crate::Envelope>()?;

        // resolve_sandbox will error if the user doesn't own catalog_name
        let sandbox = resolve_sandbox(env, catalog_name.as_str()).await?;
        if sandbox.status == crate::sandboxes::Status::Failed {
            return Err(async_graphql::Error::new(
                "the sandbox failed and lost its files, so it can't start; delete it and create another",
            ));
        }
        send(env, &sandbox, crate::sandboxes::Message::Start).await?;

        Ok(sandbox.into())
    }

    /// Asks a RUNNING sandbox to stop, and returns it as it is now. Its
    /// `/work` is saved, and commands which are running are cancelled. A
    /// sandbox which is STARTING stops once it's running.
    async fn sandbox_stop(
        &self,
        ctx: &Context<'_>,
        catalog_name: models::Name,
    ) -> async_graphql::Result<Sandbox> {
        let env = ctx.data::<crate::Envelope>()?;

        // resolve_sandbox will error if the user doesn't own catalog_name
        let sandbox = resolve_sandbox(env, catalog_name.as_str()).await?;
        send(env, &sandbox, crate::sandboxes::Message::Stop).await?;

        Ok(sandbox.into())
    }

    /// Asks a STOPPED or FAILED sandbox to be deleted, with its saved `/work`.
    /// Stop a sandbox before deleting it. Its catalog name stays reserved until
    /// it's deleted.
    async fn sandbox_delete(
        &self,
        ctx: &Context<'_>,
        catalog_name: models::Name,
    ) -> async_graphql::Result<bool> {
        let env = ctx.data::<crate::Envelope>()?;

        // resolve_sandbox will error if the user doesn't own catalog_name
        let sandbox = resolve_sandbox(env, catalog_name.as_str()).await?;
        if !matches!(
            sandbox.status,
            crate::sandboxes::Status::Stopped | crate::sandboxes::Status::Failed
        ) {
            return Err(async_graphql::Error::new(
                "only a STOPPED or FAILED sandbox can be deleted; stop it with sandboxStop first",
            ));
        }
        send(env, &sandbox, crate::sandboxes::Message::Delete).await?;

        Ok(true)
    }
}

async fn send(
    env: &crate::Envelope,
    sandbox: &crate::sandboxes::Sandbox,
    message: crate::sandboxes::Message,
) -> async_graphql::Result<()> {
    crate::sandboxes::send(&env.pg_pool, sandbox.id, message)
        .await
        .map_err(|err| {
            tracing::error!(?err, %sandbox.id, ?message, "failed to message sandbox controller");
            async_graphql::Error::new("failed to update sandbox")
        })?;

    tracing::info!(%sandbox.id, ?message, "messaged sandbox controller");
    Ok(())
}

async fn fetch_sandbox(
    env: &crate::Envelope,
    catalog_name: &str,
) -> async_graphql::Result<Option<crate::sandboxes::Sandbox>> {
    let claims = env.claims()?;

    crate::sandboxes::fetch_owned(&env.pg_pool, claims, catalog_name)
        .await
        .map_err(|err| {
            tracing::error!(?err, %catalog_name, %claims.sub, "failed to look up sandbox");
            async_graphql::Error::new("failed to look up sandbox")
        })
}

/// Where a tenant's admin accepts the sandbox agreement.
fn consent_url(tenant: &str) -> url::Url {
    let mut url = url::Url::parse("https://dashboard.estuary.dev/legal-consent").unwrap();
    url.query_pairs_mut()
        .append_pair("type", "sandbox")
        .append_pair("tenant", tenant.trim_end_matches('/'));
    url
}

/// Errors if sandbox not found
async fn resolve_sandbox(
    env: &crate::Envelope,
    catalog_name: &str,
) -> async_graphql::Result<crate::sandboxes::Sandbox> {
    fetch_sandbox(env, catalog_name)
        .await?
        .ok_or_else(|| async_graphql::Error::new("sandbox not found"))
}

#[cfg(test)]
mod test {
    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn sandbox_create_requires_agreement(pool: sqlx::PgPool) {
        let user = uuid::Uuid::from_bytes([0x11; 16]);
        sqlx::query("INSERT INTO auth.users (id, email) VALUES ($1, 'alice@example.test')")
            .bind(user)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO tenants (tenant) VALUES ('acmeCo/'), ('acmeCoOther/')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO user_grants (user_id, object_role, capability, bundles)
             VALUES ($1, 'acmeCo/nested/', 'read', ARRAY['create_sandbox']::capability_bundle[])",
        )
        .bind(user)
        .execute(&pool)
        .await
        .unwrap();
        let server = crate::test_server::TestServer::start(
            pool.clone(),
            crate::test_server::snapshot(pool.clone(), false).await,
        )
        .await;
        let token = server.make_access_token(user, None);
        let query = serde_json::json!({"query": r#"mutation {
            sandboxCreate(catalogName: "acmeCo/nested/sandbox") { catalogName }
        }"#});
        let mut outcomes = Vec::new();
        let response: serde_json::Value = server.graphql(&query, Some(&token)).await;
        outcomes.push(response["errors"][0]["message"].clone());

        // MSA consent and another tenant cannot cover this name.
        sqlx::query(
            "INSERT INTO internal.tenant_consent
                 (user_id, user_email, terms_id, tenant_name, tenant_id)
             SELECT $1, 'alice@example.test', l.id, t.tenant, t.id
             FROM internal.legal_terms l CROSS JOIN tenants t
             WHERE l.type = 'msa' OR t.tenant = 'acmeCoOther/'",
        )
        .bind(user)
        .execute(&pool)
        .await
        .unwrap();
        let response: serde_json::Value = server.graphql(&query, Some(&token)).await;
        outcomes.push(response["errors"][0]["message"].clone());

        sqlx::query(
            "INSERT INTO internal.tenant_consent
                 (user_id, user_email, terms_id, tenant_name, tenant_id)
             SELECT $1, 'alice@example.test', l.id, t.tenant, t.id
             FROM internal.legal_terms l CROSS JOIN tenants t
             WHERE l.type = 'sandbox' AND l.version = 1 AND t.tenant = 'acmeCo/'",
        )
        .bind(user)
        .execute(&pool)
        .await
        .unwrap();
        // The test server has no sandbox provider; reaching it proves consent passed.
        let response: serde_json::Value = server.graphql(&query, Some(&token)).await;
        outcomes.push(response["errors"][0]["message"].clone());
        insta::assert_json_snapshot!(outcomes, @r#"
        [
          "The tenant must accept a sandbox agreement before creating sandboxes. Accept at https://dashboard.estuary.dev/legal-consent?type=sandbox&tenant=acmeCo",
          "The tenant must accept a sandbox agreement before creating sandboxes. Accept at https://dashboard.estuary.dev/legal-consent?type=sandbox&tenant=acmeCo",
          "Sandboxes are not configured"
        ]
        "#);
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn sandbox_lifecycle(pool: sqlx::PgPool) {
        let user = uuid::Uuid::from_bytes([0x11; 16]);
        sqlx::query("INSERT INTO auth.users (id, email) VALUES ($1, 'alice@example.test')")
            .bind(user)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO tenants (tenant) VALUES ('acmeCo/')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO user_grants (user_id, object_role, capability, bundles)
             VALUES ($1, 'acmeCo/', 'read', ARRAY['create_sandbox']::capability_bundle[])",
        )
        .bind(user)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO internal.tenant_consent
                 (user_id, user_email, terms_id, tenant_name, tenant_id)
             SELECT $1, 'alice@example.test', l.id, t.tenant, t.id
             FROM internal.legal_terms l CROSS JOIN tenants t
             WHERE l.type = 'sandbox' AND l.version = 1",
        )
        .bind(user)
        .execute(&pool)
        .await
        .unwrap();

        let fake = std::sync::Arc::new(crate::sandboxes::fake::Fake::new("fake"));
        let providers = crate::sandboxes::Providers::new(
            vec![fake.clone() as std::sync::Arc<dyn crate::sandboxes::provider::Provider>],
            Some("fake"),
        )
        .unwrap();
        let server = crate::test_server::TestServer::start_with_sandbox_providers(
            pool.clone(),
            crate::test_server::snapshot(pool.clone(), false).await,
            providers,
        )
        .await;
        let token = server.make_access_token(user, None);

        let mut outcomes = Vec::new();
        let mut run = async |step: &str, query: &str| {
            let response: serde_json::Value = server
                .graphql(&serde_json::json!({ "query": query }), Some(&token))
                .await;
            outcomes.push(serde_json::json!({ step: response }));
        };

        run(
            "create",
            r#"mutation { sandboxCreate(catalogName: "acmeCo/sandbox") { catalogName state } }"#,
        )
        .await;
        run(
            "createAgain",
            r#"mutation { sandboxCreate(catalogName: "acmeCo/sandbox") { catalogName } }"#,
        )
        .await;
        let (snapshots, _snapshots_dir) = crate::sandboxes::fake::snapshots();
        let controller =
            || crate::sandboxes::fake::controller(&server.app.sandbox_providers, &snapshots);
        let errors = crate::sandboxes::fake::run_controllers(&pool, controller()).await;
        assert!(errors.is_empty(), "{errors:?}");
        run("list", r#"query { sandboxes { catalogName state } }"#).await;

        let query =
            r#"query { sandbox(catalogName: "acmeCo/sandbox") { state hasSnapshot: snapshotAt } }"#;
        run(
            "deleteRunning",
            r#"mutation { sandboxDelete(catalogName: "acmeCo/sandbox") }"#,
        )
        .await;
        run(
            "start",
            r#"mutation { sandboxStart(catalogName: "acmeCo/sandbox") { state } }"#,
        )
        .await;
        run(
            "stop",
            r#"mutation { sandboxStop(catalogName: "acmeCo/sandbox") { state } }"#,
        )
        .await;
        let errors = crate::sandboxes::fake::run_controllers(&pool, controller()).await;
        assert!(errors.is_empty(), "{errors:?}");
        run("stopped", query).await;

        run(
            "start",
            r#"mutation { sandboxStart(catalogName: "acmeCo/sandbox") { state } }"#,
        )
        .await;
        let errors = crate::sandboxes::fake::run_controllers(&pool, controller()).await;
        assert!(errors.is_empty(), "{errors:?}");
        run("restarted", query).await;

        run(
            "stop",
            r#"mutation { sandboxStop(catalogName: "acmeCo/sandbox") { state } }"#,
        )
        .await;
        let errors = crate::sandboxes::fake::run_controllers(&pool, controller()).await;
        assert!(errors.is_empty(), "{errors:?}");
        run(
            "delete",
            r#"mutation { sandboxDelete(catalogName: "acmeCo/sandbox") }"#,
        )
        .await;
        let errors = crate::sandboxes::fake::run_controllers(&pool, controller()).await;
        assert!(errors.is_empty(), "{errors:?}");
        run(
            "afterDelete",
            r#"query { sandbox(catalogName: "acmeCo/sandbox") { catalogName } }"#,
        )
        .await;
        run(
            "deleteAgain",
            r#"mutation { sandboxDelete(catalogName: "acmeCo/sandbox") }"#,
        )
        .await;

        // `snapshotAt` varies, so only its presence is kept.
        for outcome in &mut outcomes {
            for response in outcome.as_object_mut().unwrap().values_mut() {
                if let Some(at) = response.pointer_mut("/data/sandbox/hasSnapshot") {
                    *at = (!at.is_null()).into();
                }
            }
        }
        insta::assert_json_snapshot!(serde_json::json!({
            "outcomes": outcomes,
            "calls": fake.calls(),
            "snapshots": std::fs::read_dir(_snapshots_dir.path()).unwrap().count(),
        }));
    }
}
