use crate::AuthZResult;
use anyhow::Context;
use axum::{http::StatusCode, response::IntoResponse};
use std::sync::Arc;

mod authorize_dekaf;
mod authorize_task;
mod authorize_task_secret;
mod authorize_user_collection;
mod authorize_user_prefix;
mod authorize_user_secret;
mod authorize_user_task;
mod create_data_plane;
mod error;
pub mod public;
pub mod snapshot;
mod task_residency;
mod task_update;
mod update_l2_reporting;

pub use error::{ApiError, AuthZRetry};
pub use snapshot::Snapshot;

/// Request wraps a JSON-deserialized request type T which
/// also implements the validator::Validate trait.
#[derive(Debug, Clone, Copy, Default)]
pub struct Request<T>(pub T);

/// Rejection is an error type of reasons why an API request may fail.
#[derive(Debug, thiserror::Error)]
pub enum Rejection {
    #[error(transparent)]
    ValidationError(#[from] validator::ValidationErrors),
    #[error(transparent)]
    JsonError(#[from] axum::extract::rejection::JsonRejection),
}

/// App is the wired application state of the control-plane API.
pub struct App {
    pub oauth: Option<Arc<public::oauth::Config>>,
    pub dashboard_url: url::Url,
    pub id_generator: std::sync::Mutex<models::IdGenerator>,
    pub billing_provider: Option<Arc<dyn crate::billing::BillingProvider>>,
    pub catalog_stats: Option<Arc<catalog_stats::Client>>,
    pub control_plane_jwt_decode_keys: Vec<tokens::jwt::DecodingKey>,
    pub control_plane_jwt_encode_key: tokens::jwt::EncodingKey,
    pub pg_pool: sqlx::PgPool,
    pub publisher: crate::publications::Publisher,
    pub snapshot: Arc<dyn tokens::Watch<Snapshot>>,
    /// Providers of sandbox instances. Without a default provider, sandboxes
    /// can't be created. See `server::public::graphql::sandboxes`.
    pub sandbox_providers: Arc<crate::sandboxes::Providers>,
    /// Signing secret for verifying inbound Stripe webhook deliveries. `None`
    /// when unconfigured, in which case the webhook endpoint fails closed rather
    /// than trusting any request. See `server::public::stripe_webhooks`.
    pub stripe_webhook_secret: Option<String>,
}

impl App {
    pub fn new(
        id_generator: models::IdGenerator,
        billing_provider: Option<Arc<dyn crate::billing::BillingProvider>>,
        catalog_stats: Option<Arc<catalog_stats::Client>>,
        dashboard_url: url::Url,
        jwt_secret: &[u8],
        pg_pool: sqlx::PgPool,
        publisher: crate::publications::Publisher,
        snapshot: Arc<dyn tokens::Watch<Snapshot>>,
        sandbox_providers: Arc<crate::sandboxes::Providers>,
        stripe_webhook_secret: Option<String>,
    ) -> Self {
        Self {
            oauth: None,
            dashboard_url,
            id_generator: std::sync::Mutex::new(id_generator),
            billing_provider,
            catalog_stats,
            control_plane_jwt_decode_keys: vec![tokens::jwt::DecodingKey::from_secret(jwt_secret)],
            control_plane_jwt_encode_key: tokens::jwt::EncodingKey::from_secret(jwt_secret),
            pg_pool,
            publisher,
            snapshot,
            sandbox_providers,
            stripe_webhook_secret,
        }
    }
}

/// Wake a tenant's controller so it reconciles billing / tenant changes. The
/// underlying SQL function lazily creates the controller task on first use.
///
/// Shared by the billing GraphQL mutations and the Stripe webhook handler. The
/// wake is gated on the tenant actually existing: the `WHERE EXISTS` keeps the
/// volatile `wake_tenant_controller` function from being evaluated for an
/// unknown tenant, which would otherwise create an orphan controller task (and
/// would fault on the `catalog_tenant` cast for a malformed name). Callers that
/// receive the tenant from an untrusted source (e.g. Stripe-provided metadata)
/// rely on this guard, so a no-op for an unknown tenant is expected and fine.
pub(crate) async fn wake_tenant_controller(
    pool: &sqlx::PgPool,
    tenant: &str,
) -> anyhow::Result<bool> {
    let res = sqlx::query!(
        "SELECT internal.wake_tenant_controller($1::TEXT) \
         WHERE EXISTS (SELECT 1 FROM tenants WHERE tenant = $1::TEXT)",
        tenant,
    )
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0u64)
}

/// Evaluate whether `subject` holds the `required` capability bits to all of
/// the enumerated `prefixes_or_names`. `user_email` names the subject in a
/// denial.
/// Return a policy_result shape which fits Envelope::authorization_outcome.
///
/// `required` accepts any value that converts into a `CapabilityBits`:
/// a `models::authz::CapabilityBundle`, a single `models::authz::CapabilityBit`
/// bit, or an explicit `CapabilityBits`.
pub fn evaluate_names_authorization<S>(
    snapshot: &Snapshot,
    subject: &models::authz::Subject,
    user_email: Option<&str>,
    required: impl Into<models::authz::CapabilityBits>,
    prefixes_or_names: impl IntoIterator<Item = S>,
) -> AuthZResult<()>
where
    S: AsRef<str> + std::fmt::Display,
{
    let required = required.into();
    let user = credential_user(user_email);

    for prefix_or_name in prefixes_or_names.into_iter() {
        if !snapshot.is_user_authorized(subject, prefix_or_name.as_ref(), required) {
            return Err(tonic::Status::permission_denied(format!(
                "the presented credential{user} lacks the capability bits required for this operation against '{prefix_or_name}'",
            )));
        }
    }
    Ok((None, ()))
}

/// Names the user of a presented credential within a denial.
fn credential_user(user_email: Option<&str>) -> String {
    user_email
        .map(|email| format!(" (user: {email})"))
        .unwrap_or_default()
}

/// Build the agent's API router.
pub fn build_router(
    app: Arc<App>,
    allow_origin: &[String],
    alert_config_defaults: models::AlertConfig,
) -> anyhow::Result<axum::Router<()>> {
    use axum::routing::post;

    let allow_origin = allow_origin
        .into_iter()
        .map(|o| o.parse())
        .collect::<Result<Vec<_>, _>>()
        .context("failed to parse allowed origins")?;

    let allow_headers = [
        "Cache-Control",
        "Content-Language",
        "Content-Length",
        "Content-Type",
        "Expires",
        "Last-Modified",
        "Pragma",
        "Authorization",
    ]
    .into_iter()
    .map(|h| h.parse().unwrap())
    .collect::<Vec<_>>();

    // Sets the Access-Control-Max-Age header to 1 hour, to allow browsers to
    // avoid making a ton of extra pre-flight requests. We don't change this
    // often, so 1 hour seemed like a reasonable bound on when clients would
    // observe any changes to cors. Max supported by chome is 2 hours.
    let cors_max_age = std::time::Duration::from_secs(60 * 60 * 1);
    let cors = tower_http::cors::CorsLayer::new()
        .max_age(cors_max_age)
        .allow_methods(tower_http::cors::AllowMethods::mirror_request())
        .allow_origin(tower_http::cors::AllowOrigin::list(allow_origin))
        .allow_headers(allow_headers);

    let public_api_router = public::api_v1_router(app.clone(), alert_config_defaults);

    let main_router = axum::Router::new()
        .route("/authorize/task", post(authorize_task::authorize_task))
        .route(
            "/authorize/task/decrypt-secret",
            post(authorize_task_secret::authorize_task_secret),
        )
        .route("/authorize/dekaf", post(authorize_dekaf::authorize_dekaf))
        .route(
            "/authorize/user/collection",
            post(authorize_user_collection::authorize_user_collection).options(preflight_handler),
        )
        .route(
            "/authorize/user/prefix",
            post(authorize_user_prefix::authorize_user_prefix).options(preflight_handler),
        )
        .route(
            "/authorize/user/decrypt-secret",
            axum::routing::get(authorize_user_secret::authorize_user_secret)
                .options(preflight_handler),
        )
        .route(
            "/authorize/user/task",
            post(authorize_user_task::authorize_user_task).options(preflight_handler),
        )
        .route("/task/set-secret", post(task_update::task_set_secret))
        .route("/task/update-config", post(task_update::task_update_config))
        .route(
            "/admin/create-data-plane",
            post(create_data_plane::create_data_plane),
        )
        .route(
            "/admin/update-l2-reporting",
            post(update_l2_reporting::update_l2_reporting),
        )
        .merge(public_api_router)
        .merge(if app.oauth.is_some() {
            public::oauth::router()
        } else {
            axum::Router::new()
        })
        .layer(
            tower_http::trace::TraceLayer::new_for_http()
                .on_failure(tower_http::trace::DefaultOnFailure::new().level(tracing::Level::INFO)),
        )
        .layer(cors)
        .with_state(app);

    Ok(main_router)
}

async fn preflight_handler() -> impl IntoResponse {
    (StatusCode::NO_CONTENT, "")
}

impl<T, S> axum::extract::FromRequest<S> for Request<T>
where
    T: serde::de::DeserializeOwned + validator::Validate,
    S: Send + Sync,
    axum::extract::Json<T>:
        axum::extract::FromRequest<S, Rejection = axum::extract::rejection::JsonRejection>,
{
    type Rejection = Rejection;

    fn from_request(
        req: axum::extract::Request,
        state: &S,
    ) -> impl std::future::Future<Output = Result<Self, Self::Rejection>> + Send {
        async move {
            let axum::extract::Json(value) =
                axum::extract::Json::<T>::from_request(req, state).await?;
            value.validate()?;
            Ok(Request(value))
        }
    }
}

impl axum::response::IntoResponse for Rejection {
    fn into_response(self) -> axum::response::Response {
        match self {
            Rejection::ValidationError(inner) => {
                let message = format!("Input validation error: [{inner}]").replace('\n', ", ");
                (StatusCode::BAD_REQUEST, message).into_response()
            }
            Rejection::JsonError(inner) => inner.into_response(),
        }
    }
}

/// Returns whether `user_id` is a service-account identity.
///
/// Service-account credentials are administered through createApiKey /
/// revokeApiKey. The self-service refresh-token mutations and the
/// restricted-token mint reject a service-account caller: a valid key could
/// otherwise mint replacement or derived credentials for its own account —
/// sidestepping the CreateApiKey gate and the admin-chosen expiry — or revoke
/// keys outside the admin-facing flow.
pub(crate) async fn is_service_account(
    pg_pool: &sqlx::PgPool,
    user_id: uuid::Uuid,
) -> sqlx::Result<bool> {
    let is_service_account = sqlx::query_scalar!(
        r#"
        SELECT EXISTS(
            SELECT 1 FROM internal.service_accounts WHERE user_id = $1
        ) AS "is_service_account!"
        "#,
        user_id,
    )
    .fetch_one(pg_pool)
    .await?;

    Ok(is_service_account)
}

pub async fn exchange_refresh_token(
    pg_pool: &sqlx::PgPool,
    refresh_token: &str,
) -> tonic::Result<String> {
    #[derive(Debug, serde::Deserialize)]
    struct RefreshToken {
        id: models::Id,
        secret: String,
    }

    let bearer = tokens::jwt::parse_base64(refresh_token)?;
    let bearer: RefreshToken = serde_json::from_slice(&bearer)
        .map_err(|err| tonic::Status::invalid_argument(format!("invalid bearer token: {err}")))?;

    // Reuse the same exchange-and-sanitize path as the POST /api/v1/auth/token
    // endpoint. This path only needs a freshly minted access token to verify
    // in-process; any refresh-token rotation in the response is irrelevant
    // here, since single-use tokens are exchanged via that endpoint rather than
    // presented as bearer credentials.
    let response =
        public::token_exchange::generate_access_token(pg_pool, bearer.id, &bearer.secret).await?;

    Ok(response.access_token)
}

/// Parse a data-plane claims token without verifying its signature.
/// Returns an `Unverified` wrapper to make clear the claims have not been verified.
fn parse_untrusted_data_plane_claims(
    token: &str,
    required_capability: u32,
) -> tonic::Result<tokens::jwt::Unverified<proto_gazette::Claims>> {
    let unverified = tokens::jwt::parse_unverified::<proto_gazette::Claims>(token.as_bytes())?;
    let claims = unverified.claims();

    tracing::debug!(?claims, "decoded authorization request");

    if claims.sub.is_empty() {
        return Err(tonic::Status::unauthenticated(
            "missing required JWT `sub` claim (task or shard ID)",
        ));
    }
    if claims.iss.is_empty() {
        return Err(tonic::Status::unauthenticated(
            "missing required JWT `iss` claim (data-plane FQDN)",
        ));
    }
    if claims.cap & required_capability != required_capability {
        let required_capability = match required_capability {
            proto_flow::capability::AUTHORIZE => "AUTHORIZE".to_string(),
            proto_flow::capability::TASK_UPDATE => "TASK_UPDATE".to_string(),
            other => format!("{other:#x}"),
        };
        return Err(tonic::Status::unauthenticated(format!(
            "missing required {required_capability} capability"
        )));
    }

    Ok(unverified)
}

fn ops_suffix(task: &snapshot::SnapshotTask) -> String {
    let ops_kind = match task.spec_type {
        models::CatalogType::Capture => "capture",
        models::CatalogType::Collection => "derivation",
        models::CatalogType::Materialization => "materialization",
        models::CatalogType::Test => "test",
    };
    format!(
        "/kind={ops_kind}/name={}/pivot=00",
        labels::percent_encoding(&task.task_name).to_string(),
    )
}

/// Maps a user's requested bundle to its claim bits, and to the Gazette
/// capabilities those bits convey:
///
/// * `JournalRead` conveys LIST and READ.
/// * `JournalAppend` conveys APPEND.
/// * `SpecEdit` conveys APPLY.
///
/// Other bits of the bundle convey nothing, and are not claim bits.
fn map_bundle_to_gazette(
    bundle: models::authz::CapabilityBundle,
) -> (models::authz::CapabilityBits, u32) {
    use models::authz::CapabilityBit::{JournalAppend, JournalRead, SpecEdit};
    use proto_gazette::capability::{APPEND, APPLY, LIST, READ};

    let mut claim_bits = models::authz::CapabilityBits::empty();
    let mut cap = 0;

    for (bit, gazette) in [
        (JournalRead, LIST | READ),
        (JournalAppend, APPEND),
        (SpecEdit, APPLY),
    ] {
        if bundle.bits().contains(bit) {
            claim_bits |= bit;
            cap |= gazette;
        }
    }
    (claim_bits, cap)
}

/// Authorizes a user's request for `bundle` to `object_role_or_name`, and
/// returns the request's claim bits and their Gazette capabilities
/// (`map_bundle_to_gazette`). The user must hold the claim bits to the object,
/// and only the claim bits: other bits of the bundle authorize nothing here.
fn evaluate_user_claims(
    snapshot: &Snapshot,
    subject: &models::authz::Subject,
    user_email: Option<&str>,
    object_role_or_name: &str,
    bundle: models::authz::CapabilityBundle,
) -> tonic::Result<(models::authz::CapabilityBits, u32)> {
    let (claim_bits, cap) = map_bundle_to_gazette(bundle);

    if claim_bits.is_empty() {
        return Err(tonic::Status::invalid_argument(format!(
            "the {bundle} capability bundle conveys no journal or shard capability bits",
        )));
    }
    if !snapshot.is_user_authorized(subject, object_role_or_name, claim_bits) {
        return Err(tonic::Status::permission_denied(format!(
            "the presented credential{} lacks the journal and shard capability bits of the {bundle} capability bundle against '{object_role_or_name}'",
            credential_user(user_email),
        )));
    }
    Ok((claim_bits, cap))
}

/// Requires the full `Admin` bundle to `estuary_support/` of a user whose
/// claim bits include `SpecEdit`, and who would be issued APPLY.
///
/// This check is separate from `evaluate_user_claims`. There, `SpecEdit` to
/// the object says the user may change its specs. Here, changing them directly
/// on the data plane is restricted to support staff. Applying JournalSpecs and
/// ShardSpecs directly bypasses the control plane's validation. It's not opened
/// to users until we well understand what a user could do with it to themselves
/// or to the platform.
///
/// It requires the full `Admin` bundle on purpose. A token narrowed by a
/// capability mask then cannot obtain APPLY, unless its mask is `Admin` itself.
fn evaluate_support_apply(
    snapshot: &Snapshot,
    subject: &models::authz::Subject,
    user_email: Option<&str>,
    object_role_or_name: &str,
    bundle: models::authz::CapabilityBundle,
    claim_bits: models::authz::CapabilityBits,
) -> tonic::Result<()> {
    if !claim_bits.contains(models::authz::CapabilityBit::SpecEdit) {
        return Ok(());
    }
    if !snapshot.is_user_authorized(
        subject,
        "estuary_support/",
        models::authz::CapabilityBundle::Admin,
    ) {
        return Err(tonic::Status::permission_denied(format!(
            "the presented credential{} requests APPLY to '{object_role_or_name}' through the {bundle} capability bundle, and APPLY requires the Admin capability bundle on 'estuary_support/'",
            credential_user(user_email),
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_server::snapshot_of_grants;

    /// The `ops/` admin gate of the /admin/* endpoints, expressed as
    /// evaluate_names_authorization over the Snapshot's grant walk.
    #[test]
    fn test_evaluate_ops_admin_gate() {
        use models::authz::CapabilityBundle::{Admin, Viewer};
        let user = uuid::Uuid::from_bytes([0x11; 16]);
        let subject = models::authz::Subject::unrestricted(user);
        let email = Some("user@example.test");
        let evaluate = |snapshot: &Snapshot| {
            evaluate_names_authorization(snapshot, &subject, email, Admin, ["ops/"])
        };

        // A direct admin grant to `ops/` is authorized.
        let snapshot = snapshot_of_grants(&[(user, "ops/", Admin)], &[]);
        assert!(evaluate(&snapshot).is_ok());

        // Admin of an unrelated tenant is denied.
        let snapshot = snapshot_of_grants(&[(user, "acmeCo/", Admin)], &[]);
        let status = evaluate(&snapshot).unwrap_err();
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
        assert_eq!(
            status.message(),
            "the presented credential (user: user@example.test) lacks the capability bits required for this operation against 'ops/'"
        );

        // Capability bits stay internal even when the caller checks one directly.
        let bit_denial = evaluate_names_authorization(
            &snapshot,
            &subject,
            email,
            models::authz::CapabilityBit::EditBilling,
            ["ops/"],
        )
        .unwrap_err();
        assert_eq!(bit_denial.message(), status.message());

        // A Viewer grant to `ops/` is not admin.
        let snapshot = snapshot_of_grants(&[(user, "ops/", Viewer)], &[]);
        assert!(evaluate(&snapshot).is_err());
    }
}
