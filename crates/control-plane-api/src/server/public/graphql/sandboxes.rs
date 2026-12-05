//! GraphQL operations over [`crate::sandboxes`].

use async_graphql::{Context, types::connection};
use std::sync::Arc;

/// A Linux environment that runs the user's shell commands. While it runs, an
/// instance hosts it. What it keeps while it's stopped is its `/work`.
#[derive(Debug, async_graphql::SimpleObject)]
#[graphql(complex)]
pub struct Sandbox {
    #[graphql(skip)]
    pub record: crate::sandboxes::Sandbox,
    /// Unique catalog name of the sandbox.
    pub catalog_name: models::Name,
    /// When the sandbox was created.
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// Lifecycle state of the sandbox. It runs commands only while RUNNING.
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
            catalog_name: models::Name::new(sandbox.catalog_name.clone()),
            created_at: sandbox.created_at,
            state,
            snapshot_at: sandbox.snapshot_at,
            record: sandbox,
        }
    }
}

#[async_graphql::ComplexObject]
impl Sandbox {
    /// Unexpired credentials of the sandbox which the caller approved. These
    /// are the credentials the caller's commands may name.
    async fn credentials(
        &self,
        ctx: &Context<'_>,
    ) -> async_graphql::Result<Vec<SandboxCredential>> {
        let env = ctx.data::<crate::Envelope>()?;
        let claims = env.claims()?;

        let credentials = sqlx::query_as!(
            crate::sandboxes::credentials::Credential,
            r#"
            select
                name,
                capability_mask as "capability_mask: Vec<models::authz::CapabilityBundle>",
                prefix_mask,
                approved_by,
                expires_at
            from internal.sandbox_credentials
            where sandbox_id = $1 and approved_by = $2 and expires_at > now()
            order by name
            "#,
            self.record.id as models::Id,
            claims.sub,
        )
        .fetch_all(&env.pg_pool)
        .await
        .map_err(|err| {
            tracing::error!(?err, sandbox_id = %self.record.id, "failed to fetch sandbox credentials");
            async_graphql::Error::new("failed to fetch sandbox credentials")
        })?;

        Ok(credentials
            .into_iter()
            .map(SandboxCredential::from)
            .collect())
    }

    /// How to run one command in the sandbox. Null unless it's RUNNING. Only
    /// the user who created the sandbox may read it, and they need EditSandbox
    /// on its name. Each read mints a token, so read it for each command and
    /// not across a list of sandboxes.
    ///
    /// The command's `FLOW_AUTH_TOKEN` is minted from the caller's token.
    /// It has the masks of the named `credential`, which the caller must have
    /// approved for the sandbox. Without one, it identifies the caller and
    /// grants nothing. Callers who may not mint restricted tokens are refused.
    /// A refusal of the credential has code `SANDBOX_CREDENTIAL_REFUSED`: the
    /// caller may approve a credential and pass it instead.
    async fn exec_endpoint(
        &self,
        ctx: &Context<'_>,
        credential: Option<String>,
    ) -> Option<async_graphql::Result<SandboxExecEndpoint>> {
        // A failing resolver nulls the parents of its field, and here all of
        // `data`. A failure to resolve the field's value nulls only the field,
        // so the refusal keeps the sandbox's other fields.
        let result = async {
            let env = ctx.data::<crate::Envelope>()?;
            let app = ctx.data::<Arc<crate::App>>()?;
            resolve_exec_endpoint(env, app, &self.record, credential).await
        }
        .await;
        result.transpose()
    }
}

/// Resolves `Sandbox.execEndpoint`: authorizes the caller, and mints the
/// command's token if the sandbox is RUNNING.
async fn resolve_exec_endpoint(
    env: &crate::Envelope,
    app: &crate::App,
    sandbox: &crate::sandboxes::Sandbox,
    credential: Option<String>,
) -> async_graphql::Result<Option<SandboxExecEndpoint>> {
    let claims = env.claims()?;

    super::verify_authorization(
        env,
        [sandbox.catalog_name.as_str()],
        models::authz::CapabilityBit::EditSandbox,
    )
    .await?;
    verify_creator(claims, sandbox, "run commands in it")?;

    let (Some(kind), Some(instance)) = (&sandbox.provider, &sandbox.provider_state) else {
        return Ok(None);
    };
    if sandbox.status != crate::sandboxes::Status::Running {
        return Ok(None);
    }

    let CommandToken {
        token,
        expires_at: token_expires_at,
        approval,
    } = mint_command_token(app, claims, env.started, sandbox.id, credential.as_deref()).await?;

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

    Ok(Some(SandboxExecEndpoint {
        url,
        metadata: pairs(metadata),
        expires_at,
        env: pairs(vec![("FLOW_AUTH_TOKEN".to_string(), token)]),
        token_expires_at,
        credential: approval.map(SandboxCredential::from),
    }))
}

/// A user's approval of a credential for the commands of a sandbox. Any
/// command of the sandbox may name the credential, whatever its workspace. It
/// receives, as `FLOW_AUTH_TOKEN`, a token minted from the caller's own
/// authority and restricted to the approval's masks. Nothing secret is stored.
#[derive(Debug, async_graphql::SimpleObject)]
pub struct SandboxCredential {
    /// User-given name of the credential.
    pub name: String,
    /// Capability bundles to which minted tokens are restricted.
    pub capability_mask: Vec<models::authz::CapabilityBundle>,
    /// Catalog prefixes to which minted tokens are restricted.
    pub prefix_mask: Vec<String>,
    /// No token is minted from the approval after this time.
    pub expires_at: chrono::DateTime<chrono::Utc>,
}

impl From<crate::sandboxes::credentials::Credential> for SandboxCredential {
    fn from(credential: crate::sandboxes::credentials::Credential) -> Self {
        let crate::sandboxes::credentials::Credential {
            name,
            capability_mask,
            prefix_mask,
            approved_by: _,
            expires_at,
        } = credential;

        Self {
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
    /// URL of the gRPC endpoint. Its scheme selects the transport: `unix` for
    /// a local socket, or `https`. Over `unix`, send an authority such as
    /// `localhost`, not the socket's path.
    pub url: String,
    /// gRPC metadata to send with each call.
    pub metadata: Vec<SandboxNameValue>,
    /// When `metadata` expires. Null if it doesn't.
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Environment variables to add to each command's `env`. They include a
    /// `FLOW_AUTH_TOKEN` minted for this command, which expires within an hour.
    pub env: Vec<SandboxNameValue>,
    /// When `FLOW_AUTH_TOKEN` expires: an hour after it's minted, or when
    /// `credential`'s approval lapses, if that's sooner.
    pub token_expires_at: chrono::DateTime<chrono::Utc>,
    /// The approval of the named credential, whose masks `FLOW_AUTH_TOKEN`
    /// carries. Null if no credential was named, as the token then grants
    /// nothing.
    pub credential: Option<SandboxCredential>,
}

pub type PaginatedSandboxes = connection::Connection<
    String,
    Sandbox,
    connection::EmptyFields,
    connection::EmptyFields,
    connection::DefaultConnectionName,
    connection::DefaultEdgeName,
    connection::DisableNodesField,
>;

const DEFAULT_PAGE_SIZE: usize = 25;
const MAX_PREFIXES: usize = 20;

#[derive(Debug, Default, async_graphql::InputObject)]
pub struct SandboxesFilter {
    /// Filter on the sandbox's catalog name.
    pub catalog_name: Option<super::filters::PrefixFilter>,
    /// Filter on whether the caller created the sandbox.
    pub created: Option<super::filters::BoolFilter>,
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
    /// Sandboxes the caller may read, in catalog-name order. The caller needs
    /// ViewSandbox on a prefix covering each returned name. Filter on
    /// `created` for only the caller's own sandboxes.
    async fn sandboxes(
        &self,
        ctx: &Context<'_>,
        filter: Option<SandboxesFilter>,
        after: Option<String>,
        first: Option<i32>,
    ) -> async_graphql::Result<PaginatedSandboxes> {
        let env = ctx.data::<crate::Envelope>()?;
        let claims = env.claims()?;

        let SandboxesFilter {
            catalog_name,
            created,
        } = filter.unwrap_or_default();
        let created_eq = created.and_then(|f| f.eq);

        let (view_prefixes, name_starts_with, name_in) =
            super::authorized_prefixes::filtered_authorized_prefixes(
                env.snapshot(),
                env.subject()?,
                models::authz::CapabilityBit::ViewSandbox,
                catalog_name,
                "filter.catalogName",
            )?;

        if view_prefixes.is_empty() {
            return Ok(PaginatedSandboxes::new(false, false));
        }
        if view_prefixes.len() > MAX_PREFIXES {
            return Err(async_graphql::Error::new(
                "Too many accessible prefixes; narrow results with a filter",
            ));
        }

        connection::query_with::<String, _, _, _, async_graphql::Error>(
            after,
            None,
            first,
            None,
            |after, _, first, _| async move {
                let limit = first.unwrap_or(DEFAULT_PAGE_SIZE);

                let rows = sqlx::query_as!(
                    crate::sandboxes::Sandbox,
                    r#"
                    select
                        id as "id!: models::Id",
                        user_id,
                        catalog_name,
                        created_at,
                        status as "status: crate::sandboxes::Status",
                        provider,
                        provider_state,
                        snapshot_at
                    from internal.sandboxes
                    where catalog_name ^@ any($7)
                      and ($2::text is null or catalog_name > $2)
                      and ($3::text is null or catalog_name ^@ $3)
                      and ($4::text[] is null or catalog_name = any($4))
                      and ($6::bool is null or (user_id = $1) = $6)
                    order by catalog_name
                    limit $5 + 1
                    "#,
                    claims.sub,
                    after.as_deref(),
                    name_starts_with.as_deref(),
                    name_in.as_deref(),
                    limit as i64,
                    created_eq,
                    &view_prefixes,
                )
                .fetch_all(&env.pg_pool)
                .await
                .map_err(|err| {
                    tracing::error!(?err, %claims.sub, "failed to list sandboxes");
                    async_graphql::Error::new("failed to list sandboxes")
                })?;

                let has_next = rows.len() > limit;
                let mut conn = connection::Connection::new(after.is_some(), has_next);
                conn.edges = rows
                    .into_iter()
                    .take(limit)
                    .map(|row| connection::Edge::new(row.catalog_name.clone(), row.into()))
                    .collect();
                Ok(conn)
            },
        )
        .await
    }
}

#[derive(Debug, Default)]
pub struct SandboxesMutation;

#[async_graphql::Object]
impl SandboxesMutation {
    /// Returns the sandbox while it's STARTING. Poll its state until it's
    /// RUNNING. The caller needs EditSandbox on `catalogName`.
    async fn create_sandbox(
        &self,
        ctx: &Context<'_>,
        catalog_name: models::Name,
    ) -> async_graphql::Result<Sandbox> {
        let env = ctx.data::<crate::Envelope>()?;
        let claims = env.claims()?;

        super::verify_authorization(
            env,
            [catalog_name.as_str()],
            models::authz::CapabilityBit::EditSandbox,
        )
        .await?;

        if crate::server::is_service_account(&env.pg_pool, claims.sub).await? {
            return Err(async_graphql::Error::new(
                "Service accounts cannot create sandboxes",
            ));
        }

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
                consent_url(ctx, tenant)?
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

    /// Approves a credential for the commands of a sandbox, which replaces any
    /// approval of the same name. Only the user who created the sandbox may
    /// approve, from an unrestricted token, and they need EditSandbox on its
    /// name.
    ///
    /// The masks narrow the caller's own authority. Each tenant the masks reach
    /// must have accepted a sandbox agreement. Empty masks are allowed, and
    /// make a credential which identifies the user without granting access.
    async fn approve_sandbox_credential(
        &self,
        ctx: &Context<'_>,
        catalog_name: models::Name,
        name: String,
        mut capability_mask: Vec<models::authz::CapabilityBundle>,
        prefix_mask: Vec<String>,
        duration_minutes: i32,
    ) -> async_graphql::Result<SandboxCredential> {
        let env = ctx.data::<crate::Envelope>()?;
        let claims = env.claims()?;

        // An approval's masks narrow the token of the user's own session when
        // a command names it, not the approver's token. A restricted token,
        // such as a command's, could otherwise widen its own access.
        if claims.is_restricted() {
            return Err(async_graphql::Error::new(
                "Restricted tokens cannot approve sandbox credentials",
            ));
        }
        super::verify_authorization(
            env,
            [catalog_name.as_str()],
            models::authz::CapabilityBit::EditSandbox,
        )
        .await?;

        crate::sandboxes::credentials::validate(&name, duration_minutes)
            .map_err(async_graphql::Error::new)?;
        capability_mask.sort();
        capability_mask.dedup();

        let sandbox = resolve_sandbox(env, catalog_name.as_str()).await?;
        verify_creator(claims, &sandbox, "approve its credentials")?;
        let tenants = crate::sandboxes::credentials::consent_tenants(&prefix_mask)
            .map_err(async_graphql::Error::new)?;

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
                    consent_url(ctx, tenant)?
                )));
            }
        }

        let credential = crate::sandboxes::credentials::approve(
            &env.pg_pool,
            sandbox.id,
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
            %name,
            ?capability_mask,
            ?prefix_mask,
            %credential.expires_at,
            "approved sandbox credential"
        );
        Ok(credential.into())
    }

    /// Asks a STOPPED sandbox to start, and returns it as it is now. Poll its
    /// state until it's RUNNING. A FAILED sandbox can't start. The caller
    /// needs EditSandbox on the sandbox's name.
    async fn start_sandbox(
        &self,
        ctx: &Context<'_>,
        catalog_name: models::Name,
    ) -> async_graphql::Result<Sandbox> {
        let env = ctx.data::<crate::Envelope>()?;

        super::verify_authorization(
            env,
            [catalog_name.as_str()],
            models::authz::CapabilityBit::EditSandbox,
        )
        .await?;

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
    /// sandbox which is STARTING stops once it's running. The caller needs
    /// EditSandbox on the sandbox's name.
    async fn stop_sandbox(
        &self,
        ctx: &Context<'_>,
        catalog_name: models::Name,
    ) -> async_graphql::Result<Sandbox> {
        let env = ctx.data::<crate::Envelope>()?;

        super::verify_authorization(
            env,
            [catalog_name.as_str()],
            models::authz::CapabilityBit::EditSandbox,
        )
        .await?;

        let sandbox = resolve_sandbox(env, catalog_name.as_str()).await?;
        send(env, &sandbox, crate::sandboxes::Message::Stop).await?;

        Ok(sandbox.into())
    }

    /// Asks the sandbox to be deleted, with its saved `/work`. A sandbox
    /// which isn't STOPPED or FAILED is stopped first, which cancels commands
    /// that are running. Its catalog name stays reserved until it's deleted.
    /// The caller needs EditSandbox on the sandbox's name.
    async fn delete_sandbox(
        &self,
        ctx: &Context<'_>,
        catalog_name: models::Name,
    ) -> async_graphql::Result<bool> {
        let env = ctx.data::<crate::Envelope>()?;

        super::verify_authorization(
            env,
            [catalog_name.as_str()],
            models::authz::CapabilityBit::EditSandbox,
        )
        .await?;

        let sandbox = resolve_sandbox(env, catalog_name.as_str()).await?;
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

/// The `FLOW_AUTH_TOKEN` of a command, and the approval whose masks it carries.
struct CommandToken {
    token: String,
    expires_at: tokens::DateTime,
    approval: Option<crate::sandboxes::credentials::Credential>,
}

/// Mints the `FLOW_AUTH_TOKEN` of a command. Without a credential, the token
/// identifies the caller and grants nothing. With one, its approval must be
/// unexpired and the caller's own. The token has the approval's masks, and
/// doesn't outlive the approval. It's issued at `now`, the start of the
/// request.
async fn mint_command_token(
    app: &crate::App,
    claims: &crate::ControlClaims,
    now: tokens::DateTime,
    sandbox_id: models::Id,
    credential: Option<&str>,
) -> async_graphql::Result<CommandToken> {
    let mut expires_at = now + crate::server::public::token_exchange::RESTRICTED_TOKEN_DURATION;

    // Clients re-approve on this code, whichever the refusal.
    let refused = |message: String| {
        let mut error = async_graphql::Error::new(message);
        error
            .extensions
            .get_or_insert_with(Default::default)
            .set("code", "SANDBOX_CREDENTIAL_REFUSED");
        error
    };

    let approval = match credential {
        None => None,
        Some(name) => {
            let approval = crate::sandboxes::credentials::fetch(&app.pg_pool, sandbox_id, name)
                .await
                .map_err(|err| {
                    tracing::error!(?err, %sandbox_id, "failed to fetch sandbox credential");
                    async_graphql::Error::new("failed to fetch sandbox credential")
                })?;
            let Some(approval) = approval else {
                return Err(refused(format!(
                    "credential {name:?} is not approved for this sandbox"
                )));
            };
            if approval.expires_at <= now {
                return Err(refused(format!(
                    "credential {name:?} expired at {}",
                    approval
                        .expires_at
                        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
                )));
            }
            if approval.approved_by != claims.sub {
                return Err(refused(format!(
                    "credential {name:?} was approved by another user"
                )));
            }

            expires_at = std::cmp::min(expires_at, approval.expires_at);
            Some(approval)
        }
    };
    let (capability_mask, prefix_mask) = match &approval {
        None => (Vec::new(), Vec::new()),
        Some(approval) => (
            approval.capability_mask.clone(),
            approval.prefix_mask.clone(),
        ),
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

    Ok(CommandToken {
        token: minted.access_token,
        expires_at,
        approval,
    })
}

/// Where a tenant's admin accepts the sandbox agreement.
fn consent_url(ctx: &Context<'_>, tenant: &str) -> async_graphql::Result<url::Url> {
    let app = ctx.data::<Arc<crate::App>>()?;
    let mut url = app.dashboard_url.join("legal-consent")?;

    url.query_pairs_mut()
        .append_pair("type", "sandbox")
        .append_pair("tenant", tenant.trim_end_matches('/'));
    Ok(url)
}

/// Refuses a caller who didn't create `sandbox` to `act` on it. A sandbox's
/// commands run as one user and can read one another's environments, so only
/// its creator may run commands or approve the credentials they're minted from.
fn verify_creator(
    claims: &crate::ControlClaims,
    sandbox: &crate::sandboxes::Sandbox,
    act: &str,
) -> async_graphql::Result<()> {
    if sandbox.user_id != claims.sub {
        return Err(async_graphql::Error::new(format!(
            "only the user who created a sandbox may {act}"
        )));
    }
    Ok(())
}

/// Fetches the sandbox named `catalog_name`. Callers first verify the caller's
/// authorization to `catalog_name`.
async fn resolve_sandbox(
    env: &crate::Envelope,
    catalog_name: &str,
) -> async_graphql::Result<crate::sandboxes::Sandbox> {
    crate::sandboxes::fetch(&env.pg_pool, catalog_name)
        .await
        .map_err(|err| {
            tracing::error!(?err, %catalog_name, "failed to look up sandbox");
            async_graphql::Error::new("failed to look up sandbox")
        })?
        .ok_or_else(|| async_graphql::Error::new("sandbox not found"))
}

#[cfg(test)]
mod test {
    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn sandbox_create_refusals(pool: sqlx::PgPool) {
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
             VALUES ($1, 'acmeCo/nested/', 'read', ARRAY['editor']::capability_bundle[])",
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
            createSandbox(catalogName: "acmeCo/nested/sandbox") { catalogName }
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

        sqlx::query("INSERT INTO internal.service_accounts (user_id, catalog_name, created_by) VALUES ($1, 'acmeCo/bot', $1)")
            .bind(user)
            .execute(&pool)
            .await
            .unwrap();
        let response: serde_json::Value = server.graphql(&query, Some(&token)).await;
        outcomes.push(response["errors"][0]["message"].clone());

        insta::assert_json_snapshot!(outcomes, @r#"
        [
          "The tenant must accept a sandbox agreement before creating sandboxes. Accept at https://dashboard.estuary.dev/legal-consent?type=sandbox&tenant=acmeCo",
          "The tenant must accept a sandbox agreement before creating sandboxes. Accept at https://dashboard.estuary.dev/legal-consent?type=sandbox&tenant=acmeCo",
          "Sandboxes are not configured",
          "Service accounts cannot create sandboxes"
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
             VALUES ($1, 'acmeCo/', 'read', ARRAY['editor']::capability_bundle[])",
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
        let server = crate::test_server::TestServer::start_with(
            pool.clone(),
            crate::test_server::snapshot(pool.clone(), false).await,
            crate::test_server::Options {
                sandbox_providers: providers,
                ..Default::default()
            },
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
            r#"mutation { createSandbox(catalogName: "acmeCo/sandbox") { catalogName state } }"#,
        )
        .await;
        run(
            "createAgain",
            r#"mutation { createSandbox(catalogName: "acmeCo/sandbox") { catalogName } }"#,
        )
        .await;
        let (snapshots, _snapshots_dir) = crate::sandboxes::fake::snapshots();
        let controller =
            || crate::sandboxes::fake::controller(&server.app.sandbox_providers, &snapshots);
        let errors = crate::sandboxes::fake::run_controllers(&pool, controller()).await;
        assert!(errors.is_empty(), "{errors:?}");
        run(
            "list",
            r#"query { sandboxes { edges { node { catalogName state } } } }"#,
        )
        .await;

        let query = r#"query { sandboxes(filter: { catalogName: { in: ["acmeCo/sandbox"] } }) {
                edges { node { state hasSnapshot: snapshotAt } }
            } }"#;
        run(
            "start",
            r#"mutation { startSandbox(catalogName: "acmeCo/sandbox") { state } }"#,
        )
        .await;
        run(
            "stop",
            r#"mutation { stopSandbox(catalogName: "acmeCo/sandbox") { state } }"#,
        )
        .await;
        let errors = crate::sandboxes::fake::run_controllers(&pool, controller()).await;
        assert!(errors.is_empty(), "{errors:?}");
        run("stopped", query).await;

        run(
            "start",
            r#"mutation { startSandbox(catalogName: "acmeCo/sandbox") { state } }"#,
        )
        .await;
        let errors = crate::sandboxes::fake::run_controllers(&pool, controller()).await;
        assert!(errors.is_empty(), "{errors:?}");
        run("restarted", query).await;

        // A delete stops the running sandbox first.
        run(
            "deleteRunning",
            r#"mutation { deleteSandbox(catalogName: "acmeCo/sandbox") }"#,
        )
        .await;
        let errors = crate::sandboxes::fake::run_controllers(&pool, controller()).await;
        assert!(errors.is_empty(), "{errors:?}");
        run(
            "afterDelete",
            r#"query { sandboxes(filter: { catalogName: { in: ["acmeCo/sandbox"] } }) {
                edges { node { catalogName } }
            } }"#,
        )
        .await;
        run(
            "deleteAgain",
            r#"mutation { deleteSandbox(catalogName: "acmeCo/sandbox") }"#,
        )
        .await;

        // The user who created this sandbox lacks a grant to its prefix, as if
        // it were revoked. They may no longer start, stop, or delete it.
        crate::sandboxes::create(
            &server.app.sandbox_providers,
            &pool,
            user,
            "acmeCoOther/sandbox",
        )
        .await
        .unwrap();
        run(
            "startWithoutGrant",
            r#"mutation { startSandbox(catalogName: "acmeCoOther/sandbox") { state } }"#,
        )
        .await;
        run(
            "stopWithoutGrant",
            r#"mutation { stopSandbox(catalogName: "acmeCoOther/sandbox") { state } }"#,
        )
        .await;
        run(
            "deleteWithoutGrant",
            r#"mutation { deleteSandbox(catalogName: "acmeCoOther/sandbox") }"#,
        )
        .await;

        // `snapshotAt` varies, so only its presence is kept.
        for outcome in &mut outcomes {
            for response in outcome.as_object_mut().unwrap().values_mut() {
                if let Some(at) = response.pointer_mut("/data/sandboxes/edges/0/node/hasSnapshot") {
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
    async fn sandboxes_list(pool: sqlx::PgPool) {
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
        // The `read` tier carries ViewSandbox, which is all listing needs.
        sqlx::query(
            "INSERT INTO user_grants (user_id, object_role, capability)
             VALUES ($1, 'acmeCo/', 'read')",
        )
        .bind(alice)
        .execute(&pool)
        .await
        .unwrap();

        let fake = std::sync::Arc::new(crate::sandboxes::fake::Fake::new("fake"));
        let providers = crate::sandboxes::Providers::new(
            vec![fake as std::sync::Arc<dyn crate::sandboxes::provider::Provider>],
            Some("fake"),
        )
        .unwrap();
        let server = crate::test_server::TestServer::start_with(
            pool.clone(),
            crate::test_server::snapshot(pool.clone(), false).await,
            crate::test_server::Options {
                sandbox_providers: providers,
                ..Default::default()
            },
        )
        .await;

        for (user, name) in [
            (alice, "acmeCo/one"),
            (bob, "acmeCo/bobs"),
            (alice, "acmeCo/two"),
            (alice, "acmeCo/three"),
        ] {
            crate::sandboxes::create(&server.app.sandbox_providers, &pool, user, name)
                .await
                .unwrap();
        }
        let token = server.make_access_token(alice, Some("alice@example.test"));

        let mut outcomes = Vec::new();
        let mut run = async |step: &str, filter: serde_json::Value, after: Option<&str>| {
            let response: serde_json::Value = server
                .graphql(
                    &serde_json::json!({
                        "query": r#"query($filter: SandboxesFilter, $after: String) {
                            sandboxes(filter: $filter, first: 2, after: $after) {
                                edges { cursor node { catalogName } }
                                pageInfo { hasNextPage hasPreviousPage }
                            }
                        }"#,
                        "variables": { "filter": filter, "after": after },
                    }),
                    Some(&token),
                )
                .await;
            outcomes.push(serde_json::json!({ step: response }));
        };

        // Alice views every sandbox under acmeCo/, Bob's included. `created`
        // selects her own, or others'.
        run("firstPage", serde_json::Value::Null, None).await;
        run("secondPage", serde_json::Value::Null, Some("acmeCo/one")).await;
        run(
            "startsWith",
            serde_json::json!({ "catalogName": { "startsWith": "acmeCo/t" } }),
            None,
        )
        .await;
        run(
            "in",
            serde_json::json!({ "catalogName": { "in": ["acmeCo/one", "acmeCo/bobs"] } }),
            None,
        )
        .await;
        run(
            "created",
            serde_json::json!({ "created": { "eq": true } }),
            None,
        )
        .await;
        run(
            "notCreated",
            serde_json::json!({ "created": { "eq": false } }),
            None,
        )
        .await;
        run(
            "startsWithAndIn",
            serde_json::json!({ "catalogName": { "startsWith": "acmeCo/", "in": ["acmeCo/one"] } }),
            None,
        )
        .await;

        insta::assert_json_snapshot!(outcomes);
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
             ($1, 'acmeCo/', 'read', ARRAY['editor']::capability_bundle[]),
             ($1, 'otherCo/', 'read', ARRAY[]::capability_bundle[]),
             ($2, 'acmeCo/', 'read', ARRAY['editor']::capability_bundle[])",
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
        let server = crate::test_server::TestServer::start_with(
            pool.clone(),
            crate::test_server::snapshot(pool.clone(), false).await,
            crate::test_server::Options {
                sandbox_providers: providers,
                ..Default::default()
            },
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
        let approver_token = server.make_restricted_access_token(
            alice,
            Some("alice@example.test"),
            Some(vec!["Editor".to_string()]),
            None,
        );

        let mut outcomes = Vec::new();
        let mut run = async |step: &str, token: &str, query: &str| {
            let response: serde_json::Value = server
                .graphql(&serde_json::json!({ "query": query }), Some(token))
                .await;
            outcomes.push(serde_json::json!({ step: response }));
        };
        let approve = |name: &str, capability_mask: &str, prefixes: &str, minutes: i32| {
            format!(
                r#"mutation {{ approveSandboxCredential(
                    catalogName: "acmeCo/sandbox", name: "{name}",
                    capabilityMask: {capability_mask}, prefixMask: {prefixes}, durationMinutes: {minutes}
                ) {{ name capabilityMask prefixMask }} }}"#
            )
        };

        run(
            "create",
            &alice_token,
            r#"mutation { createSandbox(catalogName: "acmeCo/sandbox") { catalogName } }"#,
        )
        .await;

        // An empty-scope credential needs no consent.
        run(
            "approveEmpty",
            &alice_token,
            &approve("ident", "[]", "[]", 60),
        )
        .await;
        run(
            "approveScoped",
            &alice_token,
            &approve(
                "reader",
                "[Viewer, Viewer]",
                r#"["acmeCo/", "acmeCo/nested/", "ops/dp/public/", "ops/dp/private/acmeCo/"]"#,
                480,
            ),
        )
        .await;

        for (step, token, query) in [
            ("invalidName", &alice_token, approve("-x", "[]", "[]", 60)),
            ("zeroDuration", &alice_token, approve("x", "[]", "[]", 0)),
            ("longDuration", &alice_token, approve("x", "[]", "[]", 481)),
            (
                "unknownCapability",
                &alice_token,
                approve("x", "[Viewer, read]", "[]", 60),
            ),
            (
                "invalidPrefix",
                &alice_token,
                approve("x", "[]", r#"["acmeCo"]"#, 60),
            ),
            (
                "unsupportedPrefix",
                &alice_token,
                approve("x", "[]", r#"["ops/tasks/"]"#, 60),
            ),
            (
                "consentMissing",
                &alice_token,
                approve("x", "[]", r#"["acmeCo/", "otherCo/"]"#, 60),
            ),
            (
                "privateDataPlaneConsentMissing",
                &alice_token,
                approve("x", "[]", r#"["ops/dp/private/otherCo/"]"#, 60),
            ),
            (
                "tenantUnauthorized",
                &alice_token,
                approve("x", "[]", r#"["thirdCo/"]"#, 60),
            ),
            // Bob holds EditSandbox, but didn't create the sandbox.
            ("otherUser", &bob_token, approve("bobs", "[]", "[]", 60)),
            (
                "restrictedCaller",
                &restricted_token,
                approve("x", "[]", "[]", 60),
            ),
            // A restricted token can't approve, even one which carries EditSandbox.
            (
                "restrictedApprover",
                &approver_token,
                approve("restricted", "[]", "[]", 60),
            ),
        ] {
            run(step, token, &query).await;
        }

        // Approving again replaces the approval.
        run(
            "replace",
            &alice_token,
            &approve("reader", "[Admin]", r#"["acmeCo/nested/"]"#, 30),
        )
        .await;

        sqlx::query(
            "UPDATE internal.sandbox_credentials SET expires_at = now() - interval '1 minute'
             WHERE name = 'ident'",
        )
        .execute(&pool)
        .await
        .unwrap();

        // Bob's approval can't be made through the API, but each user sees
        // only the approvals they made.
        sqlx::query(
            "INSERT INTO internal.sandbox_credentials
                 (sandbox_id, name, capability_mask, prefix_mask, approved_by, expires_at)
             SELECT id, 'bobs', '{}', '{}', $1, now() + interval '1 hour'
             FROM internal.sandboxes WHERE catalog_name = 'acmeCo/sandbox'",
        )
        .bind(bob)
        .execute(&pool)
        .await
        .unwrap();

        let list = r#"query { sandboxes(filter: { catalogName: { in: ["acmeCo/sandbox"] } }) {
            edges { node { credentials { name capabilityMask prefixMask } } }
        } }"#;
        run("list", &alice_token, list).await;
        run("listOtherUser", &bob_token, list).await;

        // Each row's duration and approver. The expired row remains.
        let rows: Vec<(String, i32, bool)> = sqlx::query_as(
            "SELECT name,
                    extract(epoch from expires_at - created_at)::int4,
                    approved_by = $1
             FROM internal.sandbox_credentials ORDER BY name",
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
        let carol = uuid::Uuid::from_bytes([0x33; 16]);
        sqlx::query(
            "INSERT INTO auth.users (id, email) VALUES
             ($1, 'alice@example.test'), ($2, 'bob@example.test'), ($3, 'carol@example.test')",
        )
        .bind(alice)
        .bind(bob)
        .bind(carol)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO tenants (tenant) VALUES ('acmeCo/')")
            .execute(&pool)
            .await
            .unwrap();
        // Bob may view acmeCo/'s sandboxes, but holds no EditSandbox there.
        // Carol holds EditSandbox, but didn't create the sandbox.
        sqlx::query(
            "INSERT INTO user_grants (user_id, object_role, capability, bundles)
             VALUES ($1, 'acmeCo/', 'read', ARRAY['editor']::capability_bundle[]),
                    ($2, 'acmeCo/', 'read', '{}'),
                    ($3, 'acmeCo/', 'read', ARRAY['editor']::capability_bundle[])",
        )
        .bind(alice)
        .bind(bob)
        .bind(carol)
        .execute(&pool)
        .await
        .unwrap();

        let fake = std::sync::Arc::new(crate::sandboxes::fake::Fake::new("fake"));
        let providers = crate::sandboxes::Providers::new(
            vec![fake.clone() as std::sync::Arc<dyn crate::sandboxes::provider::Provider>],
            Some("fake"),
        )
        .unwrap();
        let server = crate::test_server::TestServer::start_with(
            pool.clone(),
            crate::test_server::snapshot(pool.clone(), false).await,
            crate::test_server::Options {
                sandbox_providers: providers,
                ..Default::default()
            },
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

        let approve = async |name: &str, approved_by: uuid::Uuid, minutes: i32| {
            crate::sandboxes::credentials::approve(
                &pool,
                sandboxes[0].id,
                name,
                &[models::authz::CapabilityBundle::Viewer],
                &["acmeCo/".to_string()],
                approved_by,
                minutes,
            )
            .await
            .unwrap();
        };
        approve("expired", alice, 120).await;
        approve("bobs", bob, 120).await;
        // Longer than a token lives, so its tokens are capped at an hour.
        approve("good", alice, 120).await;
        // Shorter, so its tokens lapse with it.
        approve("brief", alice, 30).await;
        sqlx::query(
            "UPDATE internal.sandbox_credentials
             SET expires_at = '2020-01-01T00:00:00Z' WHERE name = 'expired'",
        )
        .execute(&pool)
        .await
        .unwrap();

        let alice_token = server.make_access_token(alice, Some("alice@example.test"));
        let bob_token = server.make_access_token(bob, Some("bob@example.test"));
        let carol_token = server.make_access_token(carol, Some("carol@example.test"));
        let restricted_token = server.make_restricted_access_token(
            alice,
            Some("alice@example.test"),
            None,
            Some(vec!["acmeCo/".to_string()]),
        );
        let query = |catalog_name: &str, credential: Option<&str>| {
            serde_json::json!({
                "query": r#"query($catalogName: String!, $credential: String) {
                    sandboxes(filter: { catalogName: { in: [$catalogName] } }) {
                        edges { node {
                            state
                            execEndpoint(credential: $credential) {
                                url metadata { name value } expiresAt env { name value }
                                tokenExpiresAt
                                credential { name capabilityMask prefixMask expiresAt }
                            }
                        } }
                    }
                }"#,
                "variables": {
                    "catalogName": catalog_name,
                    "credential": credential,
                },
            })
        };

        let mut outcomes = Vec::new();
        for (step, token, query) in [
            ("unauthenticated", None, query("acmeCo/sandbox", None)),
            (
                "viewerWithoutEdit",
                Some(&bob_token),
                query("acmeCo/sandbox", None),
            ),
            (
                "editorNotCreator",
                Some(&carol_token),
                query("acmeCo/sandbox", None),
            ),
            ("missing", Some(&alice_token), query("acmeCo/missing", None)),
            (
                "starting",
                Some(&alice_token),
                query("acmeCo/starting", None),
            ),
            (
                "stopping",
                Some(&alice_token),
                query("acmeCo/stopping", None),
            ),
            ("stopped", Some(&alice_token), query("acmeCo/stopped", None)),
            ("failed", Some(&alice_token), query("acmeCo/failed", None)),
            (
                "missingCredential",
                Some(&alice_token),
                query("acmeCo/sandbox", Some("nope")),
            ),
            (
                "expiredCredential",
                Some(&alice_token),
                query("acmeCo/sandbox", Some("expired")),
            ),
            (
                "nonApprover",
                Some(&alice_token),
                query("acmeCo/sandbox", Some("bobs")),
            ),
            (
                "restrictedCaller",
                Some(&restricted_token),
                query("acmeCo/sandbox", Some("good")),
            ),
            (
                "restrictedCallerWithoutCredential",
                Some(&restricted_token),
                query("acmeCo/sandbox", None),
            ),
        ] {
            let response: serde_json::Value =
                server.graphql(&query, token.map(String::as_str)).await;
            outcomes.push(serde_json::json!({ step: response }));
        }

        // A command run through the endpoint has its minted token.
        let mut running = Vec::new();
        for credential in [None, Some("good"), Some("brief")] {
            let response: serde_json::Value = server
                .graphql(&query("acmeCo/sandbox", credential), Some(&alice_token))
                .await;
            let endpoint = &response["data"]["sandboxes"]["edges"][0]["node"]["execEndpoint"];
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
            let exp = claims["exp"].as_i64().unwrap();
            claims.remove("exp");
            claims.remove("iat");
            claims.insert("lifetime".to_string(), lifetime.into());

            // The endpoint reports when its token expires, which is no later
            // than its approval.
            let timestamp = |value: &serde_json::Value| {
                chrono::DateTime::parse_from_rfc3339(value.as_str().unwrap())
                    .unwrap()
                    .timestamp()
            };
            assert_eq!(timestamp(&endpoint["tokenExpiresAt"]), exp);
            if credential.is_some() {
                assert!(exp <= timestamp(&endpoint["credential"]["expiresAt"]));
            }

            let mut endpoint = endpoint.clone();
            endpoint["url"] = "<url>".into();
            endpoint["env"] = "<env>".into();
            endpoint["tokenExpiresAt"] = "<exp>".into();
            if credential.is_some() {
                endpoint["credential"]["expiresAt"] = "<expiresAt>".into();
            }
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
