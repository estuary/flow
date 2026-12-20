use tokens::TimeDelta;

/// RefreshToken is the structure of an Estuary user refresh token.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct RefreshToken {
    pub id: models::Id,
    pub secret: String,
}

/// UserTokens composes a pair of access and refresh tokens.
#[derive(Clone, Default)]
pub struct UserToken {
    pub access_token: Option<String>,
    pub refresh_token: Option<RefreshToken>,
}

impl UserToken {
    pub fn access_ref(&self) -> Option<&str> {
        self.access_token.as_ref().map(String::as_str)
    }
}

/// UserTokenSource is a tokens::Source which emits UserTokens.
/// It continues from existing `tokens`, exchanging a refresh token for fresh
/// access tokens as needed.
///
/// `may_create` permits minting a brand-new refresh token from a bare access
/// token. This is reserved for explicit credential establishment
/// (`flowctl auth login` / `auth token`): in every other context a bare access
/// token (for example a `FLOW_AUTH_TOKEN` access token used in automation) is
/// surfaced as-is and allowed to expire, so we never strand abandoned refresh
/// tokens on the control-plane.
///
/// A restricted access token, which carries a capability or prefix mask, is
/// always surfaced as-is and allowed to expire. The control plane refuses to
/// create a refresh token from it, and exchanging a refresh token would
/// replace it with an unrestricted one.
pub struct UserTokenSource {
    pub rest: crate::rest::Client,
    pub tokens: UserToken,
    pub may_create: bool,
}

/// The claims of an access token which mark it as restricted.
#[derive(serde::Deserialize)]
struct MaskClaims {
    #[serde(default)]
    capability_mask: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    prefix_mask: Option<serde::de::IgnoredAny>,
}

impl MaskClaims {
    fn is_restricted(&self) -> bool {
        self.capability_mask.is_some() || self.prefix_mask.is_some()
    }
}

/// Returns whether `access_token` parses as a restricted access token.
/// Its signature and expiry are not checked.
pub fn is_restricted(access_token: &str) -> bool {
    tokens::jwt::parse_unverified::<MaskClaims>(access_token.as_bytes())
        .is_ok_and(|unverified| unverified.claims().is_restricted())
}

impl tokens::Source for UserTokenSource {
    type Token = UserToken;
    type Revoke = std::future::Pending<()>;

    async fn refresh(
        &mut self,
        _started: tokens::DateTime,
    ) -> tonic::Result<Result<(Self::Token, TimeDelta, Self::Revoke), TimeDelta>> {
        // Map a Some(access_token) into Some((access_token, valid_for, restricted)).
        let access_token = if let Some(token) = &self.tokens.access_token {
            let unverified = tokens::jwt::parse_unverified::<MaskClaims>(token.as_bytes())?;
            let restricted = unverified.claims().is_restricted();
            Some((token, unverified.valid_for(), restricted))
        } else {
            None
        };

        let valid_for = match (access_token, &self.tokens.refresh_token) {
            // No access or refresh token.
            (None, None) => TimeDelta::MAX,

            // A restricted access token is surfaced as-is until it expires,
            // whether or not there's a refresh token.
            (Some((_access_token, valid_for, true)), _) => {
                if valid_for <= TimeDelta::zero() {
                    return Err(tonic::Status::unauthenticated(
                        "restricted access token has expired, and cannot be refreshed",
                    ));
                }
                valid_for
            }

            // If `valid_for` is at least a minute in the future, then return it.
            // Common case when resuming from a recent, saved configuration.
            (Some((_, valid_for, false)), Some(_)) if valid_for > TimeDelta::minutes(1) => {
                valid_for
            }

            // We have an access token but no refresh token, and we're permitted
            // to create one.
            (Some((access_token, _valid_for, false)), None) if self.may_create => {
                let (refresh_token, access_token, valid_for) =
                    create_refresh_token(&self.rest, access_token).await?;

                self.tokens = UserToken {
                    access_token: Some(access_token),
                    refresh_token: Some(refresh_token),
                };
                valid_for
            }

            // We have an access token but no refresh token, and may NOT create
            // one. Surface the access token as-is and let it run to expiry,
            // never minting or rotating a refresh token (e.g. a FLOW_AUTH_TOKEN
            // access token used in automation). Once it has expired, fail rather
            // than attempt a rotation we cannot perform.
            (Some((_access_token, valid_for, false)), None) => {
                if valid_for <= TimeDelta::zero() {
                    return Err(tonic::Status::unauthenticated(
                        "access token has expired and there is no refresh token with which to obtain a new one",
                    ));
                }
                valid_for
            }

            // We have no access token, or it's expiring soon. Generate a new one.
            (_maybe_access_token, Some(refresh_token)) => {
                let (refresh_token, access_token, valid_for) =
                    exchange_refresh_token(&self.rest, refresh_token).await?;

                self.tokens = UserToken {
                    access_token: Some(access_token),
                    refresh_token: Some(refresh_token),
                };
                valid_for
            }
        };

        Ok(Ok((self.tokens.clone(), valid_for, std::future::pending())))
    }
}

/// Create a multi-use refresh token of the user of `access_token`, and
/// exchange it for a fresh access token.
pub async fn create_refresh_token(
    rest: &crate::rest::Client,
    access_token: &str,
) -> tonic::Result<(RefreshToken, String, TimeDelta)> {
    #[derive(serde::Deserialize)]
    struct Data {
        #[serde(rename = "createRefreshToken")]
        refresh_token: RefreshToken,
    }
    #[derive(serde::Deserialize)]
    struct GraphqlError {
        message: String,
    }
    #[derive(serde::Deserialize)]
    struct Response {
        data: Option<Data>,
        #[serde(default)]
        errors: Vec<GraphqlError>,
    }

    let response: Response = post(
        rest,
        "/api/graphql",
        &serde_json::json!({
            "query": "mutation { createRefreshToken(validFor: \"P90D\", multiUse: true, detail: \"Created by flow-client\") { id secret } }",
        }),
        Some(access_token),
    )
    .await?;

    let refresh_token = match response {
        Response {
            data: Some(Data { refresh_token }),
            errors,
        } if errors.is_empty() => refresh_token,
        Response { errors, .. } => {
            let messages = errors
                .into_iter()
                .map(|err| err.message)
                .collect::<Vec<_>>();
            return Err(tonic::Status::unauthenticated(format!(
                "failed to create a refresh token: {}",
                messages.join("; ")
            )));
        }
    };

    tracing::info!(refresh_id = %refresh_token.id, "created new refresh token");

    exchange_refresh_token(rest, &refresh_token).await
}

/// Exchange `refresh_token` for a fresh access token, and return the refresh
/// token to use next: a single-use token is rotated by its exchange.
pub async fn exchange_refresh_token(
    rest: &crate::rest::Client,
    refresh_token: &RefreshToken,
) -> tonic::Result<(RefreshToken, String, TimeDelta)> {
    #[derive(serde::Deserialize)]
    struct Response {
        access_token: String,
        refresh_token: Option<RefreshToken>, // Set iff the token was single-use.
    }

    let Response {
        access_token,
        refresh_token: next_refresh_token,
    } = post(
        rest,
        "/api/v1/auth/token",
        &serde_json::json!({
            "grant_type": "refresh_token",
            "refresh_token_id": refresh_token.id,
            "secret": refresh_token.secret,
        }),
        None, // The credential is the body's refresh token.
    )
    .await?;

    let unverified =
        tokens::jwt::parse_unverified::<serde::de::IgnoredAny>(access_token.as_bytes())?;
    let valid_for = unverified.valid_for();

    tracing::info!(refresh_id = %refresh_token.id, ?valid_for, "exchanged refresh token for a new access token");

    Ok((
        next_refresh_token.unwrap_or_else(|| refresh_token.clone()),
        access_token,
        valid_for,
    ))
}

/// POST `request` as JSON to `path` and decode its JSON response.
/// An unsuccessful HTTP status maps to its near-equivalent gRPC code.
async fn post<Response>(
    rest: &crate::rest::Client,
    path: &'static str,
    request: &serde_json::Value,
    access_token: Option<&str>,
) -> tonic::Result<Response>
where
    Response: serde::de::DeserializeOwned,
{
    let unavailable =
        |err: reqwest::Error| tonic::Status::unavailable(format!("POST {path}: {err}"));

    let response = rest
        .post(path, request, access_token)
        .send()
        .await
        .map_err(unavailable)?;
    let status = response.status();
    let body = response.bytes().await.map_err(unavailable)?;

    if !status.is_success() {
        return Err(tonic::Status::new(
            tokens::rest::http_status_code_to_grpc(status.as_u16()),
            format!(
                "POST {path}: {}",
                String::from_utf8_lossy(&body[..body.len().min(512)])
            ),
        ));
    }
    // The body isn't included in errors, as it may hold credentials.
    serde_json::from_slice(&body).map_err(|err| {
        tonic::Status::internal(format!(
            "failed to decode the response of POST {path}: {err}"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokens::Source;

    // A client pointed nowhere: create/exchange paths would error if reached,
    // so these tests double as assertions that those network paths are NOT hit.
    fn dummy_rest() -> crate::rest::Client {
        crate::rest::Client::new(&url::Url::parse("http://localhost/").unwrap(), "test")
    }

    // Build a parseable access-token JWT expiring `valid_for` from now. Only the
    // `exp` claim (read by parse_unverified) matters; the signature is ignored.
    fn access_token(valid_for: TimeDelta) -> String {
        let exp = (tokens::now() + valid_for).timestamp();
        tokens::jwt::sign(
            serde_json::json!({ "exp": exp }),
            &tokens::jwt::EncodingKey::from_secret(b"test"),
        )
        .unwrap()
    }

    // Like `access_token`, but restricted by a prefix mask.
    fn restricted_access_token(valid_for: TimeDelta) -> String {
        let exp = (tokens::now() + valid_for).timestamp();
        tokens::jwt::sign(
            serde_json::json!({ "exp": exp, "prefix_mask": ["acmeCo/"] }),
            &tokens::jwt::EncodingKey::from_secret(b"test"),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn anonymous_source_surfaces_no_tokens() {
        let mut source = UserTokenSource {
            rest: dummy_rest(),
            tokens: UserToken::default(),
            may_create: false,
        };
        let (token, valid_for, _) = source.refresh(tokens::now()).await.unwrap().unwrap();
        assert!(token.access_token.is_none());
        assert!(token.refresh_token.is_none());
        assert_eq!(valid_for, TimeDelta::MAX);
    }

    #[tokio::test]
    async fn bare_access_token_without_create_is_surfaced_as_is() {
        // A FLOW_AUTH_TOKEN-style access token, with no refresh token and no
        // permission to create one, is surfaced unchanged and NOT exchanged for
        // a refresh token.
        let jwt = access_token(TimeDelta::hours(1));
        let mut source = UserTokenSource {
            rest: dummy_rest(),
            tokens: UserToken {
                access_token: Some(jwt.clone()),
                refresh_token: None,
            },
            may_create: false,
        };
        let (token, valid_for, _) = source.refresh(tokens::now()).await.unwrap().unwrap();
        assert_eq!(token.access_token.as_deref(), Some(jwt.as_str()));
        assert!(token.refresh_token.is_none());
        assert!(valid_for > TimeDelta::minutes(30));
    }

    #[tokio::test]
    async fn expired_access_token_without_create_fails() {
        let jwt = access_token(TimeDelta::minutes(-5));
        let mut source = UserTokenSource {
            rest: dummy_rest(),
            tokens: UserToken {
                access_token: Some(jwt),
                refresh_token: None,
            },
            may_create: false,
        };
        let Err(status) = source.refresh(tokens::now()).await else {
            panic!("expected an unauthenticated error");
        };
        assert_eq!(status.code(), tonic::Code::Unauthenticated);
    }

    #[tokio::test]
    async fn valid_access_and_refresh_resumes_without_exchange() {
        // A still-valid access token plus a refresh token resumes from saved
        // configuration without exchanging (which would hit the network).
        let jwt = access_token(TimeDelta::hours(1));
        let mut source = UserTokenSource {
            rest: dummy_rest(),
            tokens: UserToken {
                access_token: Some(jwt.clone()),
                refresh_token: Some(RefreshToken {
                    id: models::Id::zero(),
                    secret: "secret".to_string(),
                }),
            },
            may_create: false,
        };
        let (token, valid_for, _) = source.refresh(tokens::now()).await.unwrap().unwrap();
        assert_eq!(token.access_token.as_deref(), Some(jwt.as_str()));
        assert!(token.refresh_token.is_some());
        assert!(valid_for > TimeDelta::minutes(30));
    }

    #[tokio::test]
    async fn restricted_access_token_is_never_refreshed() {
        let refresh_token = Some(RefreshToken {
            id: models::Id::zero(),
            secret: "secret".to_string(),
        });

        // Neither permission to create a refresh token, nor an available
        // refresh token and a nearly-expired access token, causes a refresh.
        for (valid_for, refresh_token, may_create) in [
            (TimeDelta::hours(1), None, true),
            (TimeDelta::seconds(30), refresh_token.clone(), false),
        ] {
            let jwt = restricted_access_token(valid_for);
            let mut source = UserTokenSource {
                rest: dummy_rest(),
                tokens: UserToken {
                    access_token: Some(jwt.clone()),
                    refresh_token,
                },
                may_create,
            };
            let (token, _valid_for, _) = source.refresh(tokens::now()).await.unwrap().unwrap();
            assert_eq!(token.access_token.as_deref(), Some(jwt.as_str()));
        }

        // Once expired, it fails rather than exchange the refresh token for an
        // unrestricted one.
        let mut source = UserTokenSource {
            rest: dummy_rest(),
            tokens: UserToken {
                access_token: Some(restricted_access_token(TimeDelta::minutes(-5))),
                refresh_token,
            },
            may_create: false,
        };
        let Err(status) = source.refresh(tokens::now()).await else {
            panic!("expected an unauthenticated error");
        };
        assert_eq!(status.code(), tonic::Code::Unauthenticated);
    }

    #[test]
    fn restricted_access_tokens_are_recognized() {
        let expired = restricted_access_token(TimeDelta::minutes(-5));
        assert!(is_restricted(&expired));
        assert!(!is_restricted(&access_token(TimeDelta::hours(1))));
        assert!(!is_restricted("not-a-jwt"));
    }
}
