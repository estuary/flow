//! GraphQL operations over [`crate::sandboxes`].

use async_graphql::Context;
use itertools::Itertools;
use std::sync::Arc;

/// A Linux environment that runs the user's shell commands. While it runs, an
/// instance hosts it. What it keeps while it's stopped is its `/work`.
#[derive(Debug, async_graphql::SimpleObject)]
#[graphql(complex)]
pub struct Sandbox {
    #[graphql(skip)]
    pub id: models::Id,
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
            id: sandbox.id,
            catalog_name: models::Name::new(sandbox.catalog_name),
            created_at: sandbox.created_at,
            state,
            snapshot_at: sandbox.snapshot_at,
        }
    }
}

#[async_graphql::ComplexObject]
impl Sandbox {
    /// Unexpired credential approvals of the sandbox's workspaces.
    async fn credentials(
        &self,
        ctx: &Context<'_>,
    ) -> async_graphql::Result<Vec<SandboxCredential>> {
        let env = ctx.data::<crate::Envelope>()?;

        let credentials = sqlx::query_as!(
            crate::sandboxes::credentials::Credential,
            r#"
            select
                workspace,
                name,
                capability_mask,
                prefix_mask,
                approved_by,
                expires_at
            from internal.sandbox_credentials
            where sandbox_id = $1 and expires_at > now()
            order by workspace, name
            "#,
            self.id as models::Id,
        )
        .fetch_all(&env.pg_pool)
        .await
        .map_err(|err| {
            tracing::error!(?err, sandbox_id = %self.id, "failed to fetch sandbox credentials");
            async_graphql::Error::new("failed to fetch sandbox credentials")
        })?;

        Ok(credentials
            .into_iter()
            .map(SandboxCredential::from)
            .collect())
    }
}

/// A user's approval of a credential for the commands of a sandbox workspace.
/// A command which names the credential receives, as `FLOW_AUTH_TOKEN`, a
/// token minted from the caller's own authority and restricted to the
/// approval's masks. Nothing secret is stored.
#[derive(Debug, async_graphql::SimpleObject)]
pub struct SandboxCredential {
    pub workspace: String,
    pub name: String,
    /// Names of the capability bundles to which minted tokens are restricted.
    pub capability_mask: Vec<String>,
    /// Catalog prefixes to which minted tokens are restricted.
    pub prefix_mask: Vec<String>,
    /// No token is minted from the approval after this time.
    pub expires_at: chrono::DateTime<chrono::Utc>,
}

impl From<crate::sandboxes::credentials::Credential> for SandboxCredential {
    fn from(credential: crate::sandboxes::credentials::Credential) -> Self {
        let crate::sandboxes::credentials::Credential {
            workspace,
            name,
            capability_mask,
            prefix_mask,
            approved_by: _,
            expires_at,
        } = credential;

        Self {
            workspace,
            name,
            capability_mask,
            prefix_mask,
            expires_at,
        }
    }
}

/// How to run commands in a sandbox. Clients dial its gRPC endpoint, which
/// serves the `sandbox.Sandbox` service of
/// `go/protocols/sandbox/sandbox.proto`, and call `Exec`.
#[derive(Debug, async_graphql::SimpleObject)]
pub struct SandboxExecEndpoint {
    /// State of the sandbox. Other fields are set only while it's RUNNING.
    pub state: SandboxState,
    /// URL of the gRPC endpoint. Its scheme selects the transport: `unix` for
    /// a local socket, `http` for plaintext HTTP/2, or `https`. Over `unix`,
    /// send an authority such as `localhost`, not the socket's path.
    pub url: Option<String>,
    /// gRPC metadata to send with each call.
    pub metadata: Option<Vec<SandboxNameValue>>,
    /// When `metadata` expires. Null if it doesn't.
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Environment variables to add to each command's `env`. They include a
    /// `FLOW_AUTH_TOKEN` minted for this command, which expires within an hour.
    pub env: Option<Vec<SandboxNameValue>>,
}

#[derive(Debug, async_graphql::SimpleObject)]
pub struct SandboxNameValue {
    pub name: String,
    pub value: String,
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

    /// Returns how to run a command in workspace `workspace` of a sandbox
    /// owned by the caller. Read it for each command.
    ///
    /// The command's `FLOW_AUTH_TOKEN` is minted from the caller's token.
    /// It has the masks of the named `credential`, which the caller must have
    /// approved for `workspace`. Without one, it identifies the caller and
    /// grants nothing. Callers who may not mint restricted tokens are refused.
    async fn sandbox_exec_endpoint(
        &self,
        ctx: &Context<'_>,
        catalog_name: models::Name,
        workspace: String,
        credential: Option<String>,
    ) -> async_graphql::Result<SandboxExecEndpoint> {
        let env = ctx.data::<crate::Envelope>()?;
        let app = ctx.data::<Arc<crate::App>>()?;
        let claims = env.claims()?;

        if !sandbox_init::is_valid_workspace(&workspace) {
            return Err(async_graphql::Error::new(format!(
                "invalid workspace {workspace:?}: must match {}",
                sandbox_init::WORKSPACE_PATTERN
            )));
        }
        // resolve_sandbox will error if the user doesn't own catalog_name
        let sandbox = resolve_sandbox(env, catalog_name.as_str()).await?;
        let state = Sandbox::from(sandbox.clone()).state;

        let (Some(kind), Some(instance)) = (&sandbox.provider, &sandbox.provider_state) else {
            return Ok(not_running(state));
        };
        if sandbox.status != crate::sandboxes::Status::Running {
            return Ok(not_running(state));
        }

        let token =
            mint_command_token(app, claims, sandbox.id, &workspace, credential.as_deref()).await?;

        let endpoint = async {
            app.sandbox_providers
                .serving(kind, &sandbox.catalog_name)?
                .endpoint(instance)
                .await
        }
        .await
        .map_err(|err| {
            tracing::error!(?err, %sandbox.id, "failed to fetch sandbox endpoint");
            async_graphql::Error::new("failed to fetch sandbox endpoint")
        })?;

        let crate::sandboxes::provider::Endpoint {
            url,
            metadata,
            expires_at,
        } = endpoint;
        let pairs = |pairs: Vec<(String, String)>| {
            pairs
                .into_iter()
                .map(|(name, value)| SandboxNameValue { name, value })
                .collect()
        };

        Ok(SandboxExecEndpoint {
            state,
            url: Some(url),
            metadata: Some(pairs(metadata)),
            expires_at,
            env: Some(pairs(vec![("FLOW_AUTH_TOKEN".to_string(), token)])),
        })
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

    /// Approves a credential for the commands of a sandbox workspace, which
    /// replaces any approval of the same workspace and name.
    ///
    /// The masks narrow the caller's own authority, as do those of
    /// `POST /api/v1/auth/token`. `capabilityMask` names `CapabilityBundle`
    /// values in any case. Each tenant the masks reach must have accepted a
    /// sandbox agreement. Empty masks are allowed, and make a credential which
    /// identifies the user without granting access.
    async fn sandbox_credential_approve(
        &self,
        ctx: &Context<'_>,
        catalog_name: models::Name,
        workspace: String,
        name: String,
        capability_mask: Vec<String>,
        prefix_mask: Vec<String>,
        duration_minutes: i32,
    ) -> async_graphql::Result<SandboxCredential> {
        let env = ctx.data::<crate::Envelope>()?;
        let claims = env.claims()?;

        crate::sandboxes::credentials::validate(&workspace, &name, duration_minutes)
            .map_err(async_graphql::Error::new)?;
        // Store each bundle once, by its name.
        let capability_mask = capability_mask
            .iter()
            .map(|name| models::authz::parse_capability_bundle(name))
            .collect::<Result<Vec<_>, _>>()
            .map_err(async_graphql::Error::new)?
            .into_iter()
            .unique()
            .map(|bundle| <&str>::from(bundle).to_string())
            .collect::<Vec<_>>();
        let tenants = crate::sandboxes::credentials::consent_tenants(&prefix_mask)
            .map_err(async_graphql::Error::new)?;

        // resolve_sandbox will error if the user doesn't own catalog_name
        let sandbox = resolve_sandbox(env, catalog_name.as_str()).await?;
        crate::server::public::token_exchange::verify_may_mint(claims, &env.pg_pool).await?;

        for tenant in &tenants {
            let accepted = super::legal_terms::check_authorized_consent(
                env,
                tenant,
                super::legal_terms::LegalTermsType::Sandbox,
                super::legal_terms::ConsentVersion::Gte(1),
            )
            .await?;

            if !accepted {
                return Err(async_graphql::Error::new(format!(
                    "Tenant {tenant} must accept a sandbox agreement before sandbox credentials may access it. Accept at {}",
                    consent_url(tenant)
                )));
            }
        }

        let credential = crate::sandboxes::credentials::approve(
            &env.pg_pool,
            sandbox.id,
            &workspace,
            &name,
            &capability_mask,
            &prefix_mask,
            claims.sub,
            duration_minutes,
        )
        .await
        .map_err(|err| {
            tracing::error!(?err, %sandbox.id, "failed to approve sandbox credential");
            async_graphql::Error::new("failed to approve sandbox credential")
        })?;

        tracing::info!(
            %claims.sub,
            %sandbox.id,
            %workspace,
            %name,
            ?capability_mask,
            ?prefix_mask,
            %credential.expires_at,
            "approved sandbox credential"
        );
        Ok(credential.into())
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

fn not_running(state: SandboxState) -> SandboxExecEndpoint {
    SandboxExecEndpoint {
        state,
        url: None,
        metadata: None,
        expires_at: None,
        env: None,
    }
}

/// Mints the `FLOW_AUTH_TOKEN` of a command. Without a credential, the token
/// identifies the caller and grants nothing. With one, its approval must be
/// unexpired and the caller's own. The token has the approval's masks, and
/// doesn't outlive the approval.
async fn mint_command_token(
    app: &crate::App,
    claims: &crate::ControlClaims,
    sandbox_id: models::Id,
    workspace: &str,
    credential: Option<&str>,
) -> async_graphql::Result<String> {
    let now = tokens::now();
    let mut expires_at = now + crate::server::public::token_exchange::RESTRICTED_TOKEN_DURATION;

    let (capability_mask, prefix_mask) = match credential {
        None => (Vec::new(), Vec::new()),
        Some(name) => {
            let approval =
                crate::sandboxes::credentials::fetch(&app.pg_pool, sandbox_id, workspace, name)
                    .await
                    .map_err(|err| {
                        tracing::error!(?err, %sandbox_id, "failed to fetch sandbox credential");
                        async_graphql::Error::new("failed to fetch sandbox credential")
                    })?;
            let Some(approval) = approval else {
                return Err(async_graphql::Error::new(format!(
                    "credential {name:?} is not approved for workspace {workspace:?} of this sandbox"
                )));
            };
            if approval.expires_at <= now {
                return Err(async_graphql::Error::new(format!(
                    "credential {name:?} of workspace {workspace:?} expired at {}; approve it again",
                    approval
                        .expires_at
                        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
                )));
            }
            if approval.approved_by != claims.sub {
                return Err(async_graphql::Error::new(format!(
                    "credential {name:?} of workspace {workspace:?} was approved by another user"
                )));
            }

            expires_at = std::cmp::min(expires_at, approval.expires_at);
            // The approval stored only names it parsed.
            let capability_mask = approval
                .capability_mask
                .iter()
                .map(|name| models::authz::parse_capability_bundle(name))
                .collect::<Result<Vec<_>, _>>()
                .expect("approved capability bundles parse");
            (capability_mask, approval.prefix_mask)
        }
    };

    let minted = crate::server::public::token_exchange::mint_restricted_token(
        claims,
        Some(capability_mask),
        Some(prefix_mask),
        now,
        expires_at,
        app,
    )
    .await
    .map_err(|err| match err {
        // A refusal of the caller as a minter refuses every command.
        crate::ApiError::Status(status) if status.code() == tonic::Code::PermissionDenied => {
            async_graphql::Error::new(format!(
                "sandbox commands run with a token minted from yours: {}",
                status.message()
            ))
        }
        err => err.into(),
    })?;

    Ok(minted.access_token)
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
    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn sandbox_credential_approvals(pool: sqlx::PgPool) {
        let alice = uuid::Uuid::from_bytes([0x11; 16]);
        let bob = uuid::Uuid::from_bytes([0x22; 16]);
        sqlx::query(
            "INSERT INTO auth.users (id, email)
             VALUES ($1, 'alice@example.test'), ($2, 'bob@example.test')",
        )
        .bind(alice)
        .bind(bob)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO tenants (tenant) VALUES ('acmeCo/'), ('otherCo/'), ('thirdCo/')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO user_grants (user_id, object_role, capability, bundles) VALUES
             ($1, 'acmeCo/', 'read', ARRAY['create_sandbox']::capability_bundle[]),
             ($1, 'otherCo/', 'read', ARRAY[]::capability_bundle[]),
             ($2, 'acmeCo/', 'read', ARRAY[]::capability_bundle[])",
        )
        .bind(alice)
        .bind(bob)
        .execute(&pool)
        .await
        .unwrap();
        // Only acmeCo/ has accepted the sandbox agreement.
        sqlx::query(
            "INSERT INTO internal.tenant_consent
                 (user_id, user_email, terms_id, tenant_name, tenant_id)
             SELECT $1, 'alice@example.test', l.id, t.tenant, t.id
             FROM internal.legal_terms l CROSS JOIN tenants t
             WHERE l.type = 'sandbox' AND l.version = 1 AND t.tenant = 'acmeCo/'",
        )
        .bind(alice)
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
        let alice_token = server.make_access_token(alice, Some("alice@example.test"));
        let bob_token = server.make_access_token(bob, Some("bob@example.test"));
        let restricted_token = server.make_restricted_access_token(
            alice,
            Some("alice@example.test"),
            Some(Vec::new()),
            None,
        );

        let mut outcomes = Vec::new();
        let mut run = async |step: &str, token: &str, query: &str| {
            let response: serde_json::Value = server
                .graphql(&serde_json::json!({ "query": query }), Some(token))
                .await;
            outcomes.push(serde_json::json!({ step: response }));
        };
        let approve = |workspace: &str,
                       name: &str,
                       capability_mask: &str,
                       prefixes: &str,
                       minutes: i32| {
            format!(
                r#"mutation {{ sandboxCredentialApprove(
                    catalogName: "acmeCo/sandbox", workspace: "{workspace}", name: "{name}",
                    capabilityMask: {capability_mask}, prefixMask: {prefixes}, durationMinutes: {minutes}
                ) {{ workspace name capabilityMask prefixMask }} }}"#
            )
        };

        run(
            "create",
            &alice_token,
            r#"mutation { sandboxCreate(catalogName: "acmeCo/sandbox") { catalogName } }"#,
        )
        .await;

        // An empty-scope credential needs no consent.
        run(
            "approveEmpty",
            &alice_token,
            &approve("ws", "ident", "[]", "[]", 60),
        )
        .await;
        run(
            "approveScoped",
            &alice_token,
            &approve(
                "ws",
                "reader",
                r#"["Viewer", "Viewer"]"#,
                r#"["acmeCo/", "acmeCo/nested/", "ops/dp/public/", "ops/dp/private/acmeCo/"]"#,
                480,
            ),
        )
        .await;

        for (step, token, query) in [
            (
                "invalidWorkspace",
                &alice_token,
                approve("WS", "x", "[]", "[]", 60),
            ),
            (
                "invalidName",
                &alice_token,
                approve("ws", "-x", "[]", "[]", 60),
            ),
            (
                "zeroDuration",
                &alice_token,
                approve("ws", "x", "[]", "[]", 0),
            ),
            (
                "longDuration",
                &alice_token,
                approve("ws", "x", "[]", "[]", 481),
            ),
            (
                "unknownCapability",
                &alice_token,
                approve("ws", "x", r#"["Viewer", "read"]"#, "[]", 60),
            ),
            (
                "invalidPrefix",
                &alice_token,
                approve("ws", "x", "[]", r#"["acmeCo"]"#, 60),
            ),
            (
                "unsupportedPrefix",
                &alice_token,
                approve("ws", "x", "[]", r#"["ops/tasks/"]"#, 60),
            ),
            (
                "consentMissing",
                &alice_token,
                approve("ws", "x", "[]", r#"["acmeCo/", "otherCo/"]"#, 60),
            ),
            (
                "privateDataPlaneConsentMissing",
                &alice_token,
                approve("ws", "x", "[]", r#"["ops/dp/private/otherCo/"]"#, 60),
            ),
            (
                "tenantUnauthorized",
                &alice_token,
                approve("ws", "x", "[]", r#"["thirdCo/"]"#, 60),
            ),
            ("notOwner", &bob_token, approve("ws", "x", "[]", "[]", 60)),
            (
                "restrictedCaller",
                &restricted_token,
                approve("ws", "x", "[]", "[]", 60),
            ),
        ] {
            run(step, token, &query).await;
        }

        // Approving again replaces the approval.
        run(
            "replace",
            &alice_token,
            &approve("ws", "reader", r#"["Admin"]"#, r#"["acmeCo/nested/"]"#, 30),
        )
        .await;
        run(
            "otherWorkspace",
            &alice_token,
            &approve("other-ws", "reader", "[]", "[]", 1),
        )
        .await;

        sqlx::query(
            "UPDATE internal.sandbox_credentials SET expires_at = now() - interval '1 minute'
             WHERE name = 'ident'",
        )
        .execute(&pool)
        .await
        .unwrap();

        run(
            "list",
            &alice_token,
            r#"query { sandbox(catalogName: "acmeCo/sandbox") {
                credentials { workspace name capabilityMask prefixMask }
            } }"#,
        )
        .await;

        // Each row's duration and approver. The expired row remains.
        let rows: Vec<(String, String, i32, bool)> = sqlx::query_as(
            "SELECT workspace, name,
                    extract(epoch from expires_at - created_at)::int4,
                    approved_by = $1
             FROM internal.sandbox_credentials ORDER BY workspace, name",
        )
        .bind(alice)
        .fetch_all(&pool)
        .await
        .unwrap();

        insta::assert_json_snapshot!(serde_json::json!({"outcomes": outcomes, "rows": rows}));
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn sandbox_exec_endpoint(pool: sqlx::PgPool) {
        use proto_flow::sandbox as proto;

        let alice = uuid::Uuid::from_bytes([0x11; 16]);
        let bob = uuid::Uuid::from_bytes([0x22; 16]);
        sqlx::query(
            "INSERT INTO auth.users (id, email)
             VALUES ($1, 'alice@example.test'), ($2, 'bob@example.test')",
        )
        .bind(alice)
        .bind(bob)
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

        let (snapshots, _snapshots_dir) = crate::sandboxes::fake::snapshots();
        let mut sandboxes = Vec::new();
        for name in [
            "acmeCo/sandbox",
            "acmeCo/starting",
            "acmeCo/stopping",
            "acmeCo/stopped",
            "acmeCo/failed",
        ] {
            sandboxes.push(
                crate::sandboxes::fake::create_running(
                    &server.app.sandbox_providers,
                    &snapshots,
                    &pool,
                    alice,
                    name,
                )
                .await,
            );
        }
        sqlx::query(
            "UPDATE internal.sandboxes SET
                status = (regexp_match(catalog_name, '/(.*)'))[1]::internal.sandbox_status,
                provider = CASE WHEN catalog_name IN ('acmeCo/stopped', 'acmeCo/failed') THEN NULL ELSE provider END,
                provider_state = CASE WHEN catalog_name IN ('acmeCo/stopped', 'acmeCo/failed') THEN NULL ELSE provider_state END
             WHERE catalog_name <> 'acmeCo/sandbox'",
        )
        .execute(&pool)
        .await
        .unwrap();

        let approve = async |name: &str, approved_by: uuid::Uuid| {
            crate::sandboxes::credentials::approve(
                &pool,
                sandboxes[0].id,
                "ws",
                name,
                &["Viewer".to_string()],
                &["acmeCo/".to_string()],
                approved_by,
                // Longer than a token lives, so tokens are capped at an hour.
                120,
            )
            .await
            .unwrap();
        };
        approve("expired", alice).await;
        approve("bobs", bob).await;
        approve("good", alice).await;
        sqlx::query(
            "UPDATE internal.sandbox_credentials
             SET expires_at = '2020-01-01T00:00:00Z' WHERE name = 'expired'",
        )
        .execute(&pool)
        .await
        .unwrap();

        let alice_token = server.make_access_token(alice, Some("alice@example.test"));
        let bob_token = server.make_access_token(bob, Some("bob@example.test"));
        let restricted_token = server.make_restricted_access_token(
            alice,
            Some("alice@example.test"),
            None,
            Some(vec!["acmeCo/".to_string()]),
        );
        let query = |catalog_name: &str, workspace: &str, credential: Option<&str>| {
            serde_json::json!({
                "query": r#"query($catalogName: Name!, $workspace: String!, $credential: String) {
                    sandboxExecEndpoint(catalogName: $catalogName, workspace: $workspace, credential: $credential) {
                        state url metadata { name value } expiresAt env { name value }
                    }
                }"#,
                "variables": {
                    "catalogName": catalog_name,
                    "workspace": workspace,
                    "credential": credential,
                },
            })
        };

        let mut outcomes = Vec::new();
        for (step, token, query) in [
            ("unauthenticated", None, query("acmeCo/sandbox", "ws", None)),
            (
                "notOwner",
                Some(&bob_token),
                query("acmeCo/sandbox", "ws", None),
            ),
            (
                "missing",
                Some(&alice_token),
                query("acmeCo/missing", "ws", None),
            ),
            (
                "invalidWorkspace",
                Some(&alice_token),
                query("acmeCo/sandbox", "../ws", None),
            ),
            (
                "starting",
                Some(&alice_token),
                query("acmeCo/starting", "ws", None),
            ),
            (
                "stopping",
                Some(&alice_token),
                query("acmeCo/stopping", "ws", None),
            ),
            (
                "stopped",
                Some(&alice_token),
                query("acmeCo/stopped", "ws", None),
            ),
            (
                "failed",
                Some(&alice_token),
                query("acmeCo/failed", "ws", None),
            ),
            (
                "missingCredential",
                Some(&alice_token),
                query("acmeCo/sandbox", "ws", Some("nope")),
            ),
            (
                "otherWorkspace",
                Some(&alice_token),
                query("acmeCo/sandbox", "other", Some("good")),
            ),
            (
                "expiredCredential",
                Some(&alice_token),
                query("acmeCo/sandbox", "ws", Some("expired")),
            ),
            (
                "nonApprover",
                Some(&alice_token),
                query("acmeCo/sandbox", "ws", Some("bobs")),
            ),
            (
                "restrictedCaller",
                Some(&restricted_token),
                query("acmeCo/sandbox", "ws", Some("good")),
            ),
            (
                "restrictedCallerWithoutCredential",
                Some(&restricted_token),
                query("acmeCo/sandbox", "ws", None),
            ),
        ] {
            let response: serde_json::Value =
                server.graphql(&query, token.map(String::as_str)).await;
            outcomes.push(serde_json::json!({ step: response }));
        }

        // A command run through the endpoint has its minted token.
        let mut running = Vec::new();
        for credential in [None, Some("good")] {
            let response: serde_json::Value = server
                .graphql(
                    &query("acmeCo/sandbox", "ws", credential),
                    Some(&alice_token),
                )
                .await;
            let endpoint = &response["data"]["sandboxExecEndpoint"];
            let pairs = |field: &str| -> Vec<(String, String)> {
                endpoint[field]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|pair| {
                        (
                            pair["name"].as_str().unwrap().to_string(),
                            pair["value"].as_str().unwrap().to_string(),
                        )
                    })
                    .collect()
            };
            let env = pairs("env");
            let mut client = crate::sandboxes::provider::Endpoint {
                url: endpoint["url"].as_str().unwrap().to_string(),
                metadata: pairs("metadata"),
                expires_at: None,
            }
            .dial()
            .unwrap();

            let start = proto::ExecRequest {
                start: Some(proto::exec_request::Start {
                    workspace: "ws".to_string(),
                    command: "printf %s \"$FLOW_AUTH_TOKEN\"".to_string(),
                    env: env.iter().cloned().collect(),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let mut responses = client
                .exec(futures::stream::iter([start]))
                .await
                .unwrap()
                .into_inner();
            let mut stdout = Vec::new();
            while let Some(response) = responses.message().await.unwrap() {
                stdout.extend_from_slice(&response.stdout);
            }
            let (_, token) = &env[0];
            assert_eq!(String::from_utf8(stdout).unwrap(), *token);

            // Claims of the minted token, with its lifetime in place of its times.
            let payload = token.split('.').nth(1).unwrap();
            let payload =
                base64::Engine::decode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, payload)
                    .unwrap();
            let mut claims: serde_json::Value = serde_json::from_slice(&payload).unwrap();
            let claims = claims.as_object_mut().unwrap();
            let lifetime = claims["exp"].as_i64().unwrap() - claims["iat"].as_i64().unwrap();
            claims.remove("exp");
            claims.remove("iat");
            claims.insert("lifetime".to_string(), lifetime.into());

            let mut endpoint = endpoint.clone();
            endpoint["url"] = "<url>".into();
            endpoint["env"] = "<env>".into();
            running.push(serde_json::json!({
                "credential": credential,
                "endpoint": endpoint,
                "claims": claims,
            }));
        }

        insta::assert_json_snapshot!(serde_json::json!({
            "refusals": outcomes,
            "running": running,
        }));
    }
}
