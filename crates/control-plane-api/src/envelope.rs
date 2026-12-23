use std::sync::Arc;

/// MaybeControlClaims represents the presence or absence of a verified
/// control-plane bearer token. When present, it holds the token's claims and
/// the authorization Subject parsed from them.
#[derive(Debug)]
pub struct MaybeControlClaims(
    Option<(
        tokens::jwt::Verified<crate::ControlClaims>,
        models::authz::Subject,
    )>,
);

impl MaybeControlClaims {
    /// Parses the Subject of verified claims. Claims whose masks don't parse
    /// are an authentication failure: the token is rejected whole.
    pub fn with_verified(
        verified: tokens::jwt::Verified<crate::ControlClaims>,
    ) -> tonic::Result<Self> {
        let subject = verified.claims().parse_subject().map_err(|err| {
            tonic::Status::unauthenticated(format!(
                "authorization bearer has an invalid mask: {err}"
            ))
        })?;
        Ok(Self(Some((verified, subject))))
    }

    pub fn with_unauthenticated() -> Self {
        Self(None)
    }

    pub fn result(&self) -> tonic::Result<(&crate::ControlClaims, &models::authz::Subject)> {
        match &self.0 {
            Some((verified, subject)) => Ok((verified.claims(), subject)),
            None => Err(tonic::Status::unauthenticated(
                "This is an authenticated API but the request is missing a required Authorization: Bearer token",
            )),
        }
    }
}

/// Locale is a placeholder, since we only support a single locale today. Once
/// we support more than one locale, we should try to determine this
/// automatically based on the request headers. For now, we just hard code it.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum Locale {
    EnUS, // English, US, the only locale we currently have translations for
}

impl AsRef<str> for Locale {
    fn as_ref(&self) -> &str {
        match *self {
            Locale::EnUS => "en-US",
        }
    }
}

/// Envelope packages common fields and request-derived parameters which are
/// universal across the Estuary API.
#[derive(Debug)]
pub struct Envelope {
    /// The original request URI.
    pub original_uri: axum::http::Uri,
    /// The verified control-plane claims, if any.
    pub maybe_claims: MaybeControlClaims,
    /// If provided, the `retryAfter` query parameter attached to the request.
    /// This parameter is used to detect clients that don't honor the Retry-After
    /// header sent with 307 Temporary Redirect responses.
    ///
    /// If absent, it's set to the Unix epoch.
    pub retry_after: tokens::DateTime,
    /// The Snapshot Refresh to use throughout request processing.
    pub refresh: Arc<tokens::Refresh<crate::Snapshot>>,
    /// When the server received the request, by its own clock.
    pub received: tokens::DateTime,
    /// If provided, the `started` query parameter attached to the request.
    /// This establishes the logical start time of the request operation and is
    /// used to resolve causal ordering with respect to `refresh`.
    ///
    /// If absent, it's `received`. Clients supply it, so it's bounded by
    /// `bound_started`: assign it only through `set_started`.
    pub started: tokens::DateTime,
    /// Was `started` provided on the request?
    pub started_set: bool,
    /// The `awaitSnapshot` query parameter attached to the request: the client
    /// needs a Snapshot taken at or after `started`, even if nothing is denied.
    /// Enforced only where `require_fresh_snapshot` is called.
    pub await_snapshot: bool,
    /// Database pool to use during request processing.
    pub pg_pool: sqlx::PgPool,
    /// The desired locale for any internationalized text values. This is
    /// primarily just used with connectors at the moment, though it could be
    /// used by any api that returns human-readable text.
    pub locale: Locale,
}

impl Envelope {
    /// Sets the logical start of the request, as `bound_started` bounds it.
    pub fn set_started(&mut self, started: tokens::DateTime) {
        self.started = bound_started(started, self.received);
    }

    /// Returns verified ControlClaims or an unauthenticated error.
    pub fn claims(&self) -> tonic::Result<&crate::ControlClaims> {
        Ok(self.maybe_claims.result()?.0)
    }

    /// Returns the Subject of verified ControlClaims or an unauthenticated error.
    pub fn subject(&self) -> tonic::Result<&models::authz::Subject> {
        Ok(self.maybe_claims.result()?.1)
    }

    /// Returns the request's associated Snapshot.
    pub fn snapshot(&self) -> &crate::Snapshot {
        self.refresh.result().expect("Snapshot refresh never fails")
    }

    /// Evaluate an authorization policy result and return its outcome.
    ///
    /// This method handles the complexity of Snapshot refresh, retry logic,
    /// and cordoning. Call it with a AuthZResult from your authorization
    /// evaluation policy function.
    pub async fn authorization_outcome<Ok>(
        &self,
        policy_result: crate::AuthZResult<Ok>,
    ) -> Result<(tokens::DateTime, Ok), crate::ApiError> {
        let snapshot = self.snapshot();

        // Select an expiration for the evaluated authorization (presuming it succeeds)
        // which is at-most MAX_AUTHORIZATION in the future relative to when the
        // Snapshot was taken. Jitter to smooth the load of re-authorizations.
        use rand::Rng;
        let exp = snapshot.taken
            + chrono::TimeDelta::seconds(rand::rng().random_range(
                (crate::Snapshot::MAX_AUTHORIZATION.num_seconds() / 2)
                    ..crate::Snapshot::MAX_AUTHORIZATION.num_seconds(),
            ));

        let status = match policy_result {
            // Authorization is valid and not cordoned.
            Ok((None, ok)) => return Ok((exp, ok)),
            // Authorization is valid but cordoned after a future `cordon_at`.
            Ok((Some(cordon_at), ok)) if cordon_at > self.started => {
                return Ok((std::cmp::min(exp, cordon_at), ok));
            }
            // Authorization is invalid and the Snapshot was taken after the
            // start of the authorization request. Terminal failure.
            Err(status) if snapshot.taken_after(self.started) => {
                return Err(status.into());
            }
            // Authorization is valid but is currently cordoned, and we must
            // hold it in limbo until the cordoned condition is resolved
            // by a future Snapshot.
            Ok((Some(cordon_at), _ok)) => tonic::Status::unavailable(format!(
                "this resource is temporarily unavailable due to an ongoing data-plane migration (cordoned at {cordon_at})"
            )),
            // Authorization is invalid but the Snapshot is older than the start
            // of the authorization request. It's possible that the requestor has
            // more-recent knowledge that the authorization is valid.
            Err(status) => status,
        };

        // We must await a future Snapshot to determine the definitive outcome.
        Err(self.retry_with_next_snapshot(status).await)
    }

    /// If the client set `awaitSnapshot`, requires a Snapshot taken at or after
    /// `started`, and otherwise retries the request with the next one.
    ///
    /// A query which filters by the user's grants can't tell a missing grant
    /// from one its Snapshot predates, so it never reaches the retries of
    /// `authorization_outcome`.
    pub async fn require_fresh_snapshot(&self) -> Result<(), crate::ApiError> {
        // `Snapshot::taken_after` would reject the Snapshot that this request
        // itself prompts, as it's taken within TEMPORAL_SKEW of `started`.
        // The client would then wait out another MIN_REFRESH_INTERVAL.
        if !self.await_snapshot || self.snapshot().taken >= self.started {
            return Ok(());
        }
        let status = tonic::Status::unavailable(format!(
            "awaiting a snapshot taken at or after {}",
            self.started
        ));
        Err(self.retry_with_next_snapshot(status).await)
    }

    /// Requests an early Snapshot refresh, and returns a retry of this request
    /// which is evaluated against the refreshed Snapshot.
    async fn retry_with_next_snapshot(&self, status: tonic::Status) -> crate::ApiError {
        let snapshot = self.snapshot();
        snapshot.revoke.cancel(); // Request early refresh.

        let failed = tokens::now();
        let retry_delta = self.retry_after - failed;

        tracing::warn!(
            started=%self.started,
            taken=%snapshot.taken,
            code=?status.code(),
            error=%status.message(),
            "provisional authorization failure",
        );

        let retry_after = if retry_delta > tokens::TimeDelta::zero() {
            // The client didn't honor a Retry-After we previously sent.
            // Assume they don't support it and block server-side.
            // Then use an Retry-After of the epoch to tell our future selves
            // that we must block server-side, should we need to.
            () = self.refresh.expired().await;

            tokens::DateTime::UNIX_EPOCH
        } else {
            // Determine the remaining "cool off" time before the next Snapshot starts.
            let cool_off = std::cmp::max(
                (snapshot.taken + crate::Snapshot::MIN_REFRESH_INTERVAL) - failed,
                tokens::TimeDelta::zero(),
            );

            // We don't know how long a Snapshot fetch will take. Currently it's ~1-5 seconds,
            // but our real objective here is to smooth the herd of retries awaiting a refresh.
            failed + cool_off + tokens::TimeDelta::milliseconds(rand::random_range(500..10_000))
        };

        crate::ApiError::AuthZRetry(crate::AuthZRetry {
            original_uri: self.original_uri.clone(),
            started: self.started,
            failed,
            retry_after,
            status,
        })
    }
}

/// How far `Envelope::started` may precede `Envelope::received`. It spans a
/// client's retries while it awaits an authoritative Snapshot. Retries that
/// outlast it, as under a long cordon, see `started` advance with `received`.
pub const MAX_STARTED_AGE: chrono::TimeDelta = crate::Snapshot::MAX_REFRESH_INTERVAL;

/// Clamps a client-supplied `started` to within `MAX_STARTED_AGE` before
/// `received`.
///
/// Clamping, rather than rejecting, keeps a client with a skewed clock or a
/// long retry loop working. A later `started` is the conservative direction
/// for each use:
/// - A Snapshot must be newer to be authoritative (`Snapshot::taken_after`).
/// - A cordoned authorization is more often held for retry, rather than
///   issued until its cordon (`Envelope::authorization_outcome`).
/// - An expiry check runs as of a later time.
///
/// The upper bound keeps a caller from choosing a future time, such as the
/// anchor of a token's expiry. The lower bound keeps an expiry check from
/// running as of a long-past time.
pub fn bound_started(started: tokens::DateTime, received: tokens::DateTime) -> tokens::DateTime {
    started.clamp(received - MAX_STARTED_AGE, received)
}

#[derive(Debug, thiserror::Error)]
pub enum Rejection {
    #[error(transparent)]
    Query(#[from] axum::extract::rejection::QueryRejection),
    #[error(transparent)]
    Bearer(#[from] axum_extra::typed_header::TypedHeaderRejection),
    #[error(transparent)]
    Status(#[from] tonic::Status),
}

impl axum::response::IntoResponse for Rejection {
    fn into_response(self) -> axum::response::Response {
        match self {
            Rejection::Query(rej) => rej.into_response(),
            Rejection::Bearer(rej) => rej.into_response(),
            Rejection::Status(status) => crate::status_into_response(status),
        }
    }
}

impl axum::extract::FromRequestParts<Arc<crate::App>> for Envelope {
    type Rejection = Rejection;

    fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        state: &Arc<crate::App>,
    ) -> impl std::future::Future<Output = Result<Self, Self::Rejection>> + Send {
        async move {
            let received = tokens::now();

            // Extract the original request URI.
            // This may not equal `parts.uri` if an outer service unwrapped
            // prefixes of the path, so we use the OriginalUri extractor.
            let axum::extract::OriginalUri(original_uri) =
                Result::<_, std::convert::Infallible>::unwrap(
                    axum::extract::OriginalUri::from_request_parts(parts, state).await,
                );

            // Extract query parameters used for timings of authorization retries.
            #[derive(Debug, Default, serde::Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct Params {
                /// The logical start time of the request, maintained across retries.
                started: Option<tokens::DateTime>,
                /// The retry-after timestamp from a previous 307 response.
                retry_after: Option<tokens::DateTime>,
                /// Whether to await a Snapshot taken at or after `started`.
                #[serde(default)]
                await_snapshot: bool,
            }

            let axum::extract::Query(Params {
                started,
                retry_after,
                await_snapshot,
            }) = axum::extract::Query::<Params>::from_request_parts(parts, state).await?;

            // Extract optional bearer token and parse into verified claims, if present.
            use axum_extra::{
                TypedHeader,
                headers::{Authorization, authorization::Bearer},
            };
            let maybe_bearer =
                Option::<TypedHeader<Authorization<Bearer>>>::from_request_parts(parts, state)
                    .await?;

            let refresh = state.snapshot.token();
            let snapshot = refresh.result().expect("Snapshot refresh never fails");

            let maybe_claims = match maybe_bearer {
                Some(TypedHeader(auth)) => {
                    let mut token = auth.token();
                    let exchanged_token: Option<String>;

                    // Is this is a refresh token? If so, first exchange for an access token.
                    if !token.contains(".") {
                        exchanged_token = Some(
                            crate::server::exchange_refresh_token(&state.pg_pool, token).await?,
                        );
                        token = exchanged_token.as_ref().unwrap();
                    }

                    let verified = tokens::jwt::verify::<crate::ControlClaims>(
                        token.as_bytes(),
                        0,
                        &state.control_plane_jwt_decode_keys,
                    )?;

                    if verified.claims().aud != "authenticated" {
                        return Err(tonic::Status::unauthenticated(
                            "authorization bearer claims missing required `aud` of 'authenticated'",
                        )
                        .into());
                    }

                    // The GraphQL HTTP span declares `enduser.id`. It is recorded before the checks below, so their refusals identify the caller.
                    tracing::Span::current()
                        .record("enduser.id", tracing::field::display(verified.claims().sub));

                    // A banned or deleted user's access tokens stay validly
                    // signed until they expire, so refuse them here. The
                    // Snapshot learns of a ban within MAX_REFRESH_INTERVAL.
                    if snapshot.is_user_disabled(verified.claims().sub, tokens::now()) {
                        return Err(tonic::Status::unauthenticated(
                            "invalid, expired, or unknown credential",
                        )
                        .into());
                    }

                    MaybeControlClaims::with_verified(verified)?
                }
                None => MaybeControlClaims::with_unauthenticated(),
            };

            // Placeholder. In the future, we should determine this value from
            // the request headers (e.g. Accept-Language and/or the auth token).
            // For now, we hard code it, because we don't have translations for
            // any other locales anyway.
            let locale = Locale::EnUS;

            Ok(Envelope {
                maybe_claims,
                retry_after: retry_after.unwrap_or(tokens::DateTime::UNIX_EPOCH),
                refresh,
                received,
                started_set: started.is_some(),
                started: bound_started(started.unwrap_or(received), received),
                await_snapshot,
                pg_pool: state.pg_pool.clone(),
                original_uri,
                locale,
            })
        }
    }
}

// Empty impl allows aide to generate OpenAPI specs for handlers using this extractor.
// The extractor is an internal detail and doesn't appear in the API documentation.
impl aide::operation::OperationInput for Envelope {}

#[cfg(test)]
mod test {
    use crate::test_server;

    #[test]
    fn bound_started_clamps_to_the_window_before_received() {
        let received: tokens::DateTime = "2026-12-07T12:00:00Z".parse().unwrap();

        let cases = [
            "2026-12-07T12:00:00Z", // At receipt.
            "2026-12-07T11:57:30Z", // Within the window.
            "2026-12-07T11:55:00Z", // At the window's start.
            "2026-12-07T11:54:59Z", // Just before it.
            "2026-12-07T12:00:01Z", // A skewed client clock.
            "2100-01-01T00:00:00Z", // Far future.
            "1960-01-01T00:00:00Z", // Before the Unix epoch.
        ]
        .map(|started| {
            let bound = super::bound_started(started.parse().unwrap(), received);
            format!("{started} => {}", bound.to_rfc3339())
        });

        insta::assert_debug_snapshot!(cases, @r#"
        [
            "2026-12-07T12:00:00Z => 2026-12-07T12:00:00+00:00",
            "2026-12-07T11:57:30Z => 2026-12-07T11:57:30+00:00",
            "2026-12-07T11:55:00Z => 2026-12-07T11:55:00+00:00",
            "2026-12-07T11:54:59Z => 2026-12-07T11:55:00+00:00",
            "2026-12-07T12:00:01Z => 2026-12-07T12:00:00+00:00",
            "2100-01-01T00:00:00Z => 2026-12-07T12:00:00+00:00",
            "1960-01-01T00:00:00Z => 2026-12-07T11:55:00+00:00",
        ]
        "#);
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_disabled_user_tokens_are_refused(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        // Alice is active. Bob is banned, Carol's ban has lapsed,
        // and Dave is deleted.
        sqlx::query(
            r#"
            insert into auth.users (id, email, banned_until, deleted_at) values
              ('22222222-2222-2222-2222-222222222222', 'bob@example.test', now() + interval '1 day', null),
              ('33333333-3333-3333-3333-333333333333', 'carol@example.test', now() - interval '1 day', null),
              ('44444444-4444-4444-4444-444444444444', 'dave@example.test', null, now());
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();

        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), false).await,
        )
        .await;

        let query = serde_json::json!({
            "query": r#"query { liveSpecs(by: { prefix: "aliceCo/" }) { edges { node { catalogName } } } }"#,
        });

        let mut outcomes = Vec::new();
        for (name, byte) in [
            ("alice", 0x11),
            ("bob", 0x22),
            ("carol", 0x33),
            ("dave", 0x44),
        ] {
            let token = server.make_access_token(uuid::Uuid::from_bytes([byte; 16]), None);
            let response = server
                .rest_client()
                .post("/api/graphql", &query, Some(&token))
                .send()
                .await
                .unwrap();
            outcomes.push((name, response.status().as_u16()));
        }

        insta::assert_debug_snapshot!(outcomes, @r#"
        [
            (
                "alice",
                200,
            ),
            (
                "bob",
                401,
            ),
            (
                "carol",
                200,
            ),
            (
                "dave",
                401,
            ),
        ]
        "#);
    }
}
