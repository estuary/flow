use crate::Snapshot;
use std::sync::Arc;

pub fn init() -> tracing::subscriber::DefaultGuard {
    // Enable tracing for the test server.
    let subscriber = tracing_subscriber::FmtSubscriber::builder()
        .with_env_filter(
            tracing_subscriber::EnvFilter::builder()
                .with_default_directive(tracing::level_filters::LevelFilter::DEBUG.into())
                .from_env_lossy(),
        )
        .finish();

    tracing::subscriber::set_default(subscriber)
}

pub struct GatedSnapshot {
    gate: bool,
    actual: Option<Snapshot>,
}

impl tokens::Source for GatedSnapshot {
    type Token = Snapshot;
    type Revoke = tokens::WaitForCancellationFutureOwned;

    async fn refresh(
        &mut self,
        _started: tokens::DateTime,
    ) -> tonic::Result<Result<(Self::Token, chrono::TimeDelta, Self::Revoke), chrono::TimeDelta>>
    {
        let snapshot = if self.gate {
            self.gate = false;
            Snapshot::empty()
        } else {
            self.actual
                .take()
                .expect("not refreshed again after actual snapshot")
        };

        let revoked = snapshot.revoke.clone().cancelled_owned();
        Ok(Ok((snapshot, chrono::TimeDelta::MAX, revoked)))
    }
}

pub async fn snapshot(pg_pool: sqlx::PgPool, gate: bool) -> Arc<dyn tokens::Watch<Snapshot>> {
    use tokens::Source;

    let mut actual = crate::snapshot::PgSnapshotSource::new(pg_pool);
    let (mut snapshot, _valid_for, _revoke) = actual
        .refresh(tokens::DateTime::UNIX_EPOCH)
        .await
        .unwrap()
        .unwrap();

    // Shift `taken` well past the test's wall-clock runtime. A denial is only
    // terminal while the snapshot is `taken_after` the request's start; a request
    // that begins after `taken` instead takes the provisional path, cancels the
    // snapshot, and awaits a refresh this single-shot gated source can't serve
    // (it panics rather than re-serve). An hour comfortably exceeds any test, so
    // every request stays inside the window and denials remain terminal.
    snapshot.taken += chrono::TimeDelta::hours(1);

    let source = GatedSnapshot {
        gate,
        actual: Some(snapshot),
    };
    tokens::watch(source).ready_owned().await
}

pub struct TestServer {
    pub app: Arc<crate::App>,
    pub addr: std::net::SocketAddr,
    pub encoding_key: tokens::jwt::EncodingKey,
    pub decoding_keys: Vec<tokens::jwt::DecodingKey>,
    _shutdown_tx: tokio::sync::oneshot::Sender<()>,
}

/// Dependencies of a TestServer's App which tests may replace.
pub struct Options {
    pub billing_provider: Option<Arc<dyn crate::billing::BillingProvider>>,
    /// A BigTable catalog stats client, for tests against the emulator.
    pub catalog_stats: Option<Arc<catalog_stats::Client>>,
    pub alert_config_defaults: models::AlertConfig,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            billing_provider: Some(Arc::new(crate::billing::InMemoryBillingProvider::new())),
            catalog_stats: None,
            alert_config_defaults: models::AlertConfig::default(),
        }
    }
}

impl TestServer {
    pub async fn start(pg_pool: sqlx::PgPool, snapshot: Arc<dyn tokens::Watch<Snapshot>>) -> Self {
        Self::start_with(pg_pool, snapshot, Options::default()).await
    }

    pub async fn start_with(
        pg_pool: sqlx::PgPool,
        snapshot: Arc<dyn tokens::Watch<Snapshot>>,
        options: Options,
    ) -> Self {
        let Options {
            billing_provider,
            catalog_stats,
            alert_config_defaults,
        } = options;

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        // TODO(johnny): Aggregate into a sink?
        let (logs_tx, _logs_rx) = tokio::sync::mpsc::channel(1);

        // Build an invalid Publisher that will blow up if used.
        let publisher = crate::publications::Publisher::new(
            &url::Url::parse("file:///invalid").unwrap(),
            &logs_tx,
            pg_pool.clone(),
            models::IdGenerator::new(0),
            Box::new(NoopBuilder),
        );

        let app = Arc::new(crate::App::new(
            models::IdGenerator::new(0),
            billing_provider,
            catalog_stats,
            b"test-jwt-secret-for-integration-tests",
            pg_pool.clone(),
            publisher,
            snapshot,
            Some(crate::server::public::stripe_webhooks::tests::DEV_WEBHOOK_SECRET.to_string()),
        ));
        let encoding_key = app.control_plane_jwt_encode_key.clone();
        let decoding_keys = app.control_plane_jwt_decode_keys.clone();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind test server");
        let addr = listener.local_addr().expect("failed to get local addr");

        let router =
            crate::server::build_router(app.clone(), &[addr.to_string()], alert_config_defaults)
                .unwrap();

        tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    _ = shutdown_rx.await;
                })
                .await
                .expect("server error");
        });

        TestServer {
            app,
            addr,
            encoding_key,
            decoding_keys,
            _shutdown_tx: shutdown_tx,
        }
    }

    /// Get the base URL for the test server.
    pub fn base_url(&self) -> url::Url {
        format!("http://{}", self.addr).parse().expect("valid URL")
    }

    /// Create a valid access token for a test user.
    /// The token includes all required claims for the server's JWT validation.
    pub fn make_access_token(&self, user_id: uuid::Uuid, email: Option<&str>) -> String {
        self.make_restricted_access_token(user_id, email, None, None)
    }

    /// Like `make_access_token`, with optional capability and prefix
    /// restrictions. Unlike a token from the real mint, it keeps the
    /// `authenticated` role, so it exercises restriction enforcement in
    /// isolation from the PostgREST-rejecting role.
    pub fn make_restricted_access_token(
        &self,
        user_id: uuid::Uuid,
        email: Option<&str>,
        capability_mask: Option<Vec<String>>,
        prefix_mask: Option<Vec<String>>,
    ) -> String {
        let now = tokens::now();
        self.sign_claims(&models::authorizations::ControlClaims {
            iat: now.timestamp() as u64,
            exp: (now + chrono::Duration::hours(1)).timestamp() as u64,
            sub: user_id,
            role: "authenticated".to_string(),
            aud: "authenticated".to_string(),
            email: email.map(String::from),
            app_metadata: None,
            capability_mask,
            prefix_mask,
        })
    }

    /// Sign arbitrary claims with the server's key. Tests use this to forge
    /// bearers that the `make_access_token*` helpers deliberately never
    /// produce, such as a non-`authenticated` Postgres role or an unusual
    /// expiry.
    pub fn sign_claims(&self, claims: &models::authorizations::ControlClaims) -> String {
        jsonwebtoken::encode(&jsonwebtoken::Header::default(), claims, &self.encoding_key)
            .expect("failed to encode JWT")
    }

    /// Verify an access token the server minted, using the same keys the
    /// server verifies bearers with, and return its claims. Panics on a bad
    /// signature or expired token, since a test holding such a token has
    /// already failed.
    pub fn verify_access_token(&self, token: &str) -> crate::ControlClaims {
        tokens::jwt::verify::<crate::ControlClaims>(token.as_bytes(), 0, &self.decoding_keys)
            .expect("server-minted access token must verify")
            .claims()
            .clone()
    }

    /// Verify an access token as `verify_access_token` does, and return its
    /// whole payload, including claims that `ControlClaims` doesn't parse.
    pub fn verify_access_token_payload(&self, token: &str) -> serde_json::Value {
        self.verify_access_token(token);
        tokens::jwt::parse_unverified::<serde_json::Value>(token.as_bytes())
            .unwrap()
            .claims()
            .clone()
    }

    /// Insert a refresh token of `user_id` directly, so a test isolates its
    /// exchange from how credentials are created.
    pub async fn insert_refresh_token(
        &self,
        user_id: uuid::Uuid,
        multi_use: bool,
        secret: &str,
    ) -> models::Id {
        sqlx::query_scalar(
            "INSERT INTO refresh_tokens (id, user_id, multi_use, valid_for, hash, detail)
             VALUES (internal.id_generator(), $1, $2, interval '30 days', crypt($3, gen_salt('bf')), 'test')
             RETURNING id",
        )
        .bind(user_id)
        .bind(multi_use)
        .bind(secret)
        .fetch_one(&self.app.pg_pool)
        .await
        .unwrap()
    }

    /// Exchange a new multi-use refresh token of `user_id` through
    /// `POST /api/v1/auth/token`. Returns the access token and its verified
    /// payload. The real SQL `generate_access_token` signs it, so the test
    /// needs the `jwt_sign_polyfill` fixture.
    pub async fn exchange_refresh_token(&self, user_id: uuid::Uuid) -> (String, serde_json::Value) {
        let secret = "multi-use-secret";
        let id = self.insert_refresh_token(user_id, true, secret).await;

        let response = self
            .rest_client()
            .post(
                "/api/v1/auth/token",
                &serde_json::json!({
                    "grant_type": "refresh_token",
                    "refresh_token_id": id,
                    "secret": secret,
                }),
                None,
            )
            .send()
            .await
            .unwrap();
        let status = response.status();
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(status, reqwest::StatusCode::OK, "exchange failed: {body}");

        let access_token = body["access_token"].as_str().unwrap().to_string();
        let payload = self.verify_access_token_payload(&access_token);
        (access_token, payload)
    }

    /// Create a fixed user token PendingWatch (immutable).
    pub fn make_fixed_user_tokens(
        &self,
        user_id: uuid::Uuid,
        email: Option<&str>,
    ) -> tokens::PendingWatch<flow_client_next::user_auth::UserToken> {
        let access_token = self.make_access_token(user_id, email);
        tokens::fixed(Ok(flow_client_next::user_auth::UserToken {
            access_token: Some(access_token),
            refresh_token: None,
        }))
    }

    /// Create a rest::Client pointing at this server.
    pub fn rest_client(&self) -> flow_client_next::rest::Client {
        flow_client_next::rest::Client {
            base_url: self.base_url(),
            http_client: reqwest::Client::new(),
        }
    }

    /// Run a GraphQL request against this test server.
    pub async fn graphql<Request, Response>(
        &self,
        request: &Request,
        access_token: Option<&str>,
    ) -> Response
    where
        Request: serde::Serialize,
        Response: serde::de::DeserializeOwned,
    {
        self.rest_client()
            .post("/api/graphql", &request, access_token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Response>()
            .await
            .unwrap()
    }
}

/// A no-op Builder for integration testing.
/// This builder will panic if `build` is called.
#[derive(Debug)]
struct NoopBuilder;

#[async_trait::async_trait]
impl crate::publications::builds::Builder for NoopBuilder {
    async fn build(
        &self,
        _snapshot: &crate::Snapshot,
        _builds_root: &url::Url,
        _draft: tables::DraftCatalog,
        _live: tables::LiveCatalog,
        _pub_id: models::Id,
        _build_id: models::Id,
        _tmpdir: &std::path::Path,
        _logs_tx: crate::logs::Tx,
        _logs_token: sqlx::types::Uuid,
    ) -> anyhow::Result<build::Output> {
        panic!("NoopBuilder::build called in test - this should not happen for authorization tests")
    }
}

/// Build grant tables from compact (subject, object, bundle) tuples,
/// shared by tests which pin grant-walk authorization semantics.
pub fn make_grants(
    user_grants: &[(uuid::Uuid, &str, models::authz::CapabilityBundle)],
    role_grants: &[(&str, &str, models::authz::CapabilityBundle)],
) -> (tables::UserGrants, tables::RoleGrants) {
    let user_grants = tables::UserGrants::from_iter(user_grants.iter().map(|(id, obj, bundle)| {
        tables::UserGrant {
            user_id: *id,
            object_role: models::Prefix::new(*obj),
            capability_bits: bundle.bits(),
        }
    }));
    let role_grants =
        tables::RoleGrants::from_iter(role_grants.iter().map(|(sub, obj, bundle)| {
            tables::RoleGrant {
                subject_role: models::Prefix::new(*sub),
                object_role: models::Prefix::new(*obj),
                capability_bits: bundle.bits(),
            }
        }));
    (user_grants, role_grants)
}

/// Build a Snapshot holding only the given user and role grants.
pub fn snapshot_of_grants(
    user_grants: &[(uuid::Uuid, &str, models::authz::CapabilityBundle)],
    role_grants: &[(&str, &str, models::authz::CapabilityBundle)],
) -> Snapshot {
    let (user_grants, role_grants) = make_grants(user_grants, role_grants);
    let mut snapshot = Snapshot::empty();
    snapshot.user_grants = user_grants;
    snapshot.role_grants = role_grants;
    snapshot
}

/// The HMAC key every data-plane of the `data_planes` fixture signs with:
/// its "c2VjcmV0", base64-decoded.
pub const FIXTURE_HMAC_KEY: &[u8] = b"secret";

/// Mint the data-plane-signed token which the reactor-facing routes verify.
///
/// The key is a parameter rather than looked up from `iss`, so that a case can
/// deliberately sign with the wrong plane's key. `sub` is advisory on every
/// route that reads one, and is simply the task name.
pub fn data_plane_token<S: AsRef<str>>(
    iss: &str,
    hmac_key: &[u8],
    cap: u32,
    labels: impl IntoIterator<Item = (S, S)>,
    sub: &str,
) -> String {
    let now = tokens::now().timestamp() as u64;

    let claims = proto_gazette::Claims {
        iat: now,
        exp: now + 100,
        cap,
        iss: iss.to_string(),
        sel: proto_gazette::LabelSelector {
            include: Some(labels::build_set(labels)),
            exclude: None,
        },
        sub: sub.to_string(),
    };
    tokens::jwt::sign(&claims, &tokens::jwt::EncodingKey::from_secret(hmac_key)).unwrap()
}

/// A stand-in for what config-encryption's `/secret/encrypt` returns. Only the
/// fields the control plane reads are real, and `value` is ciphertext that
/// nothing in this crate can decrypt.
pub fn wrapped(name: &str, ciphertext: &str, last_modified: &str) -> serde_json::Value {
    serde_json::json!({
        "name": name,
        "value": format!("ENC[AES256_GCM,data:{ciphertext},type:str]"),
        "sops": {
            "lastmodified": last_modified,
            "mac": format!("ENC[AES256_GCM,data:mac-{ciphertext}]"),
            "encrypted_regex": "^value$",
            "version": "3.11.0",
        },
    })
}

/// Reduce a secret-bearing response to a snapshot-able summary.
///
/// Errors are a bare status message rather than JSON, so only a success is
/// parsed. The wrapped document itself is elided: its content is opaque
/// ciphertext, and only its presence is what a route decides.
pub async fn summarize_secret(response: reqwest::Response) -> String {
    let status = response.status().as_u16();
    let body = response.text().await.unwrap();

    if status != 200 {
        return format!("{status} {body}");
    }
    let body: serde_json::Value = serde_json::from_str(&body).unwrap();

    match body.get("document") {
        Some(_) => format!(
            "200 secretId={}",
            body["secretId"].as_str().unwrap_or("<missing>")
        ),
        None => format!("200 retryMillis={}", body["retryMillis"]),
    }
}
