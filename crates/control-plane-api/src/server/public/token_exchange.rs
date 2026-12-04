use itertools::Itertools;
use std::sync::Arc;

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
#[serde(tag = "grant_type", deny_unknown_fields)]
pub enum TokenRequest {
    #[serde(rename = "token_exchange")]
    /// Requires one or both masks to be provided.
    TokenExchange {
        /// None is unrestricted, empty list means no capability bits are allowed.
        /// Each entry is the name of a capability bundle, as in `TeamAdmin`.
        capability_mask: Option<Vec<String>>,
        /// None is unrestricted, empty list means no prefixes are allowed
        prefix_mask: Option<Vec<String>>,
    },
    #[serde(rename = "refresh_token")]
    RefreshToken {
        refresh_token_id: models::Id,
        secret: String,
    },
}

#[derive(Debug, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TokenResponse {
    pub access_token: String,
    // Multi-use credentials do not rotate, so their exchange responses omit this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<RefreshTokenResponse>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct RefreshTokenResponse {
    pub id: models::Id,
    pub secret: String,
}

/// Callers must authorize the user before minting.
pub(crate) async fn create_refresh_token(
    pg_pool: &sqlx::PgPool,
    user_id: uuid::Uuid,
    multi_use: bool,
    valid_for: &str,
    detail: Option<&str>,
) -> Result<Option<RefreshTokenResponse>, sqlx::Error> {
    let row = sqlx::query!(
        r#"
            WITH new_token AS (
                SELECT gen_random_uuid()::text AS secret
            )
            INSERT INTO refresh_tokens (user_id, multi_use, valid_for, hash, detail)
            SELECT
                $1,
                $2,
                v.valid_for,
                crypt(nt.secret, gen_salt('bf')),
                $4
            FROM new_token nt, (SELECT $3::text::interval AS valid_for) v
            WHERE v.valid_for > interval '0' AND v.valid_for <= interval '366 days'
            RETURNING
                id AS "id!: models::Id",
                (SELECT secret FROM new_token) AS "secret!: String"
            "#,
        user_id,
        multi_use,
        valid_for,
        detail,
    )
    .fetch_optional(pg_pool)
    .await?;
    Ok(row.map(|row| RefreshTokenResponse {
        id: row.id,
        secret: row.secret,
    }))
}

pub async fn handle_post_token(
    axum::extract::State(app): axum::extract::State<Arc<crate::App>>,
    // Only the token_exchange grant authenticates via the Authorization
    // header. The refresh_token grant carries its credential in the body and
    // must neither act on nor fail because of a header, so the Envelope is
    // extracted from these (cloned) parts only once the body selects that grant.
    mut parts: axum::http::request::Parts,
    axum::Json(req): axum::Json<TokenRequest>,
) -> Result<axum::Json<TokenResponse>, crate::ApiError> {
    match req {
        TokenRequest::RefreshToken {
            refresh_token_id,
            secret,
        } => {
            let response = generate_access_token(&app.pg_pool, refresh_token_id, &secret).await?;
            Ok(axum::Json(response))
        }
        TokenRequest::TokenExchange {
            capability_mask,
            prefix_mask,
        } => {
            use axum::extract::FromRequestParts;
            let env = crate::Envelope::from_request_parts(&mut parts, &app).await?;
            let capability_mask = capability_mask
                .map(|names| {
                    names
                        .iter()
                        .map(|name| models::authz::parse_capability_bundle(name))
                        .collect::<Result<Vec<_>, _>>()
                })
                .transpose()
                .map_err(tonic::Status::invalid_argument)?;
            let now = tokens::now();
            let response = mint_restricted_token(
                env.claims()?,
                capability_mask,
                prefix_mask,
                now,
                now + RESTRICTED_TOKEN_DURATION,
                &app,
            )
            .await?;
            Ok(axum::Json(response))
        }
    }
}

// Exchange a refresh token for an access token by calling the SQL
// `generate_access_token` function and returning its parsed response.
//
// Shared by `POST /api/v1/auth/token`, the OAuth backend, and bearer-credential
// authentication (`crate::server::exchange_refresh_token`) so credential errors
// are sanitized consistently.
//
// The SQL delegation is transitional: dekaf (via flow-client) and released
// flowctl versions still authenticate against the PostgREST
// `/rpc/generate_access_token` surface, so the function must keep working
// unchanged. Once they've moved to this endpoint, the SQL function can retire,
// and refresh-token minting can fold into an application-layer path. New
// clients should target this endpoint rather than PostgREST.
pub(crate) async fn generate_access_token(
    pg_pool: &sqlx::PgPool,
    refresh_token_id: models::Id,
    secret: &str,
) -> tonic::Result<TokenResponse> {
    let response = sqlx::query!(
        "select generate_access_token($1, $2) as token",
        refresh_token_id as models::Id,
        secret,
    )
    .fetch_one(pg_pool)
    .await
    .map_err(|err| {
        // `generate_access_token` signals an unusable credential (unknown id,
        // bad secret, or expired/revoked token) by `raise`-ing, which surfaces
        // as SQLSTATE P0001. Those are the only legitimate 401s, and we collapse
        // them into a single generic message so the response neither reveals
        // which check failed nor leaks the raw DB error. Any other error is an
        // internal fault: log the detail and return 500.
        if err.as_database_error().and_then(|e| e.code()).as_deref() == Some("P0001") {
            tonic::Status::unauthenticated("invalid, expired, or unknown credential")
        } else {
            tracing::error!(?err, "failed to exchange refresh token");
            tonic::Status::internal("failed to exchange refresh token")
        }
    })?;

    serde_json::from_value(response.token.unwrap_or_default()).map_err(|err| {
        tracing::error!(
            ?err,
            "generate_access_token returned an unparseable response"
        );
        tonic::Status::internal("invalid token response")
    })
}

/// Lifetime of a restricted token minted by the token exchange, and the most
/// that a sandbox command's minted token may have.
pub(crate) const RESTRICTED_TOKEN_DURATION: std::time::Duration =
    std::time::Duration::from_secs(3600);

/// Refuses a caller who may not mint restricted tokens.
pub(crate) async fn verify_may_mint(
    claims: &crate::ControlClaims,
    pg_pool: &sqlx::PgPool,
) -> Result<(), crate::ApiError> {
    if claims.is_restricted() {
        return Err(crate::ApiError::Status(tonic::Status::permission_denied(
            "Restricted tokens cannot mint new tokens",
        )));
    }
    // Only user sessions mint. Machine bearers (e.g. scoped CI roles) also
    // carry `aud: authenticated`, but they don't act for a user with grants.
    if claims.role != "authenticated" {
        return Err(crate::ApiError::Status(tonic::Status::permission_denied(
            "Restricted tokens can only be minted from a user session",
        )));
    }
    if crate::server::is_service_account(pg_pool, claims.sub).await? {
        return Err(crate::ApiError::Status(tonic::Status::permission_denied(
            "Service account tokens cannot be used to mint restricted tokens",
        )));
    }
    Ok(())
}

/// Mint a restricted access token for the authenticated caller, issued at
/// `issued_at` (usually now) and expiring at `expires_at`.
///
/// Capability and prefix masks narrow the user's grants. A mask which a
/// verifier would reject is refused here, rather than signed.
pub(crate) async fn mint_restricted_token(
    claims: &crate::ControlClaims,
    capability_mask: Option<Vec<models::authz::CapabilityBundle>>,
    prefix_mask: Option<Vec<String>>,
    issued_at: tokens::DateTime,
    expires_at: tokens::DateTime,
    app: &crate::App,
) -> Result<TokenResponse, crate::ApiError> {
    verify_may_mint(claims, &app.pg_pool).await?;

    if capability_mask.is_none() && prefix_mask.is_none() {
        return Err(crate::ApiError::Status(tonic::Status::invalid_argument(
            "At least one of capability_mask or prefix_mask is required",
        )));
    }
    // Claims name each bundle once, in request order.
    let capability_mask = capability_mask.map(|bundles| {
        bundles
            .into_iter()
            .unique()
            .map(|bundle| <&str>::from(bundle).to_string())
            .collect::<Vec<_>>()
    });
    if let Some(prefix_mask) = &prefix_mask {
        models::authz::parse_prefix_mask(prefix_mask).map_err(tonic::Status::invalid_argument)?;
    }

    let claims = models::authorizations::ControlClaims {
        aud: claims.aud.clone(),
        iat: issued_at.timestamp() as u64,
        exp: expires_at.timestamp() as u64,
        sub: claims.sub,
        // PostgREST uses this claim for `SET ROLE`. No Postgres role has this
        // name, so PostgREST refuses the token instead of serving it with the
        // user's unmasked RLS grants. Never create a role with this name.
        role: "postgrest_cant_use_this_token".to_string(),
        email: claims.email.clone(),
        capability_mask,
        prefix_mask,
    };

    let access_token = tokens::jwt::sign(&claims, &app.control_plane_jwt_encode_key)?;
    tracing::info!(
        %claims.sub,
        capability_mask = ?claims.capability_mask,
        exp = claims.exp,
        prefix_mask = ?claims.prefix_mask,
        "minted restricted token"
    );

    Ok(TokenResponse {
        access_token,
        refresh_token: None,
    })
}

#[cfg(test)]
mod test {
    use crate::test_server;

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_mint_prefix_masked_token(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
        )
        .await;
        let alice = uuid::Uuid::from_bytes([0x11; 16]);
        let alice_token = server.make_access_token(alice, Some("alice@example.test"));

        let read_data = serde_json::json!({
            "query": r#"query {
                liveSpecs(by: { prefix: "aliceCo/data/" }) {
                    edges { node { catalogName } }
                }
            }"#,
        });
        let unrestricted: serde_json::Value = server.graphql(&read_data, Some(&alice_token)).await;
        insta::assert_json_snapshot!(unrestricted, @r#"
        {
          "data": {
            "liveSpecs": {
              "edges": [
                {
                  "node": {
                    "catalogName": "aliceCo/data/foo"
                  }
                }
              ]
            }
          }
        }
        "#);

        for (prefix_mask, capability_mask, allowed) in [
            (
                serde_json::json!(["aliceCo/in/", "aliceCo/out/"]),
                serde_json::Value::Null,
                true,
            ),
            (
                serde_json::json!(["aliceCo/in/", "aliceCo/out/"]),
                serde_json::json!(["Admin"]),
                true,
            ),
            (
                serde_json::json!(["aliceCo/in/", "aliceCo/out/"]),
                serde_json::json!(["Viewer"]),
                false,
            ),
            (serde_json::json!([]), serde_json::Value::Null, false),
            (
                serde_json::json!(["otherCo/"]),
                serde_json::Value::Null,
                false,
            ),
        ] {
            let mut request = serde_json::json!({
                "grant_type": "token_exchange",
                "prefix_mask": prefix_mask,
            });
            if !capability_mask.is_null() {
                request["capability_mask"] = capability_mask.clone();
            }
            let minted = server
                .rest_client()
                .post("/api/v1/auth/token", &request, Some(&alice_token))
                .send()
                .await
                .unwrap();
            assert_eq!(minted.status(), reqwest::StatusCode::OK);
            let body: serde_json::Value = minted.json().await.unwrap();
            let token = body["access_token"].as_str().unwrap();
            let claims = server.verify_access_token(token);
            assert_eq!(
                serde_json::to_value(&claims.prefix_mask).unwrap(),
                prefix_mask
            );
            assert_eq!(
                serde_json::to_value(&claims.capability_mask).unwrap(),
                capability_mask
            );

            // Admin operations are limited to the requested prefixes.
            for prefix in ["aliceCo/in/", "aliceCo/out/", "aliceCo/", "otherCo/"] {
                let response: serde_json::Value = server
                    .graphql(
                        &serde_json::json!({
                            "query": r#"mutation($prefix: String!) {
                        updateAlertConfig(catalogPrefixOrName: $prefix, config: {}) {
                            catalogPrefixOrName
                        }
                    }"#,
                            "variables": {"prefix": prefix},
                        }),
                        Some(token),
                    )
                    .await;
                assert_eq!(
                    response.get("errors").is_none(),
                    allowed && matches!(prefix, "aliceCo/in/" | "aliceCo/out/"),
                    "prefix_mask {prefix_mask}, capability_mask {capability_mask}, prefix {prefix}: {response}"
                );
            }

            // The outgoing write/read grants could leak catalog reads without
            // granting Admin, so an admin-only mutation cannot detect that leak.
            let read: serde_json::Value = server.graphql(&read_data, Some(token)).await;
            insta::allow_duplicates! {
                insta::assert_json_snapshot!(read, @r#"
                {
                  "data": null,
                  "errors": [
                    {
                      "extensions": {
                        "code": "FORBIDDEN",
                        "requiredBundleOptions": [
                          "CatalogRead",
                          "Viewer",
                          "Writer",
                          "Editor",
                          "Admin"
                        ]
                      },
                      "locations": [
                        {
                          "column": 17,
                          "line": 2
                        }
                      ],
                      "message": "PermissionDenied: the presented credential (user: alice@example.test) lacks the capability bits required for this operation against 'aliceCo/data/'. Retry with one of: CatalogRead, Viewer, Writer, Editor, Admin",
                      "path": [
                        "liveSpecs"
                      ]
                    }
                  ]
                }
                "#);
            }
        }

        for request in [
            serde_json::json!({"grant_type": "token_exchange"}),
            serde_json::json!({"grant_type": "token_exchange", "prefix_mask": null, "capability_mask": null}),
        ] {
            let rejected = server
                .rest_client()
                .post("/api/v1/auth/token", &request, Some(&alice_token))
                .send()
                .await
                .unwrap();
            assert_eq!(rejected.status(), reqwest::StatusCode::BAD_REQUEST);
            let message = rejected.text().await.unwrap();
            insta::allow_duplicates! {
                insta::assert_snapshot!(message,
                    @"At least one of capability_mask or prefix_mask is required");
            }
        }

        let rejected = server
            .rest_client()
            .post(
                "/api/v1/auth/token",
                &serde_json::json!({"grant_type": "token_exchange", "prefix_mask": "aliceCo/"}),
                Some(&alice_token),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(rejected.status(), reqwest::StatusCode::UNPROCESSABLE_ENTITY);
    }

    /// Checks caller eligibility, including rejection of masked callers and
    /// non-user or service-account callers.
    /// Also checks request validation, JWT signatures, identity and mask claims,
    /// and the fixed one-hour lifetime independent of the bearer's expiry.
    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_mint_restricted_token(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
        )
        .await;

        let alice = uuid::Uuid::from_bytes([0x11; 16]);
        let alice_token = server.make_access_token(alice, Some("alice@example.test"));

        // === A mask a verifier would reject is refused, not signed ===
        // Any unknown bundle or invalid prefix fails the whole request.
        let mut refusals = Vec::new();
        for request in [
            serde_json::json!({"capability_mask": ["Viewer", "FutureBundle"]}),
            // Postgres's spelling of a bundle is not its name.
            serde_json::json!({"capability_mask": ["team_admin"]}),
            serde_json::json!({"prefix_mask": ["aliceCo/", "aliceCo"]}),
            serde_json::json!({"prefix_mask": [""]}),
            serde_json::json!({"capability_mask": ["Viewer"], "prefix_mask": ["/aliceCo/"]}),
        ] {
            let mut body = request.clone();
            body["grant_type"] = "token_exchange".into();
            let refused = server
                .rest_client()
                .post("/api/v1/auth/token", &body, Some(&alice_token))
                .send()
                .await
                .unwrap();
            refusals.push(serde_json::json!({
                "request": request,
                "status": refused.status().as_u16(),
                "message": refused.text().await.unwrap(),
            }));
        }
        insta::assert_json_snapshot!(refusals, @r#"
        [
          {
            "message": "Unknown capability bundle \"FutureBundle\": use any of Viewer, Writer, Editor, Admin, Billing, TeamAdmin, ManageServiceAccounts, ManageDataPlane, CreateSandbox, Delegate, Assume, ViewBilling, EditBilling, EditSecret, ViewDataPlanePrivateNetworking, ModifyDataPlanePrivateNetworking, CatalogRead.",
            "request": {
              "capability_mask": [
                "Viewer",
                "FutureBundle"
              ]
            },
            "status": 400
          },
          {
            "message": "Unknown capability bundle \"team_admin\": use any of Viewer, Writer, Editor, Admin, Billing, TeamAdmin, ManageServiceAccounts, ManageDataPlane, CreateSandbox, Delegate, Assume, ViewBilling, EditBilling, EditSecret, ViewDataPlanePrivateNetworking, ModifyDataPlanePrivateNetworking, CatalogRead.",
            "request": {
              "capability_mask": [
                "team_admin"
              ]
            },
            "status": 400
          },
          {
            "message": "Invalid prefix \"aliceCo\": use a nonempty catalog prefix ending in '/'.",
            "request": {
              "prefix_mask": [
                "aliceCo/",
                "aliceCo"
              ]
            },
            "status": 400
          },
          {
            "message": "Invalid prefix \"\": use a nonempty catalog prefix ending in '/'.",
            "request": {
              "prefix_mask": [
                ""
              ]
            },
            "status": 400
          },
          {
            "message": "Invalid prefix \"/aliceCo/\": use a nonempty catalog prefix ending in '/'.",
            "request": {
              "capability_mask": [
                "Viewer"
              ],
              "prefix_mask": [
                "/aliceCo/"
              ]
            },
            "status": 400
          }
        ]
        "#);

        // === The minted token names each bundle once ===
        let minted = server
            .rest_client()
            .post(
                "/api/v1/auth/token",
                &serde_json::json!({
                    "grant_type": "token_exchange",
                    "capability_mask": ["Viewer", "Admin", "TeamAdmin", "Admin"],
                }),
                Some(&alice_token),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(minted.status(), reqwest::StatusCode::OK);
        let body: serde_json::Value = minted.json().await.unwrap();
        assert!(
            body.get("refresh_token").is_none(),
            "a restricted token must not come with a refresh token: {body}"
        );

        let claims = server.verify_access_token(body["access_token"].as_str().unwrap());
        assert_eq!(
            claims.exp - claims.iat,
            super::RESTRICTED_TOKEN_DURATION.as_secs(),
            "the minted token expires after RESTRICTED_TOKEN_DURATION"
        );
        insta::assert_json_snapshot!(claims, {
            ".iat" => "[iat]",
            ".exp" => "[exp]",
        }, @r#"
        {
          "aud": "authenticated",
          "iat": "[iat]",
          "exp": "[exp]",
          "sub": "11111111-1111-1111-1111-111111111111",
          "role": "postgrest_cant_use_this_token",
          "email": "alice@example.test",
          "capability_mask": [
            "Viewer",
            "Admin",
            "TeamAdmin"
          ]
        }
        "#);

        // === Unknown request fields are rejected ===
        // A field this server does not know (such as `prefixes`) must fail
        // the request rather than mint a token that silently ignores it.
        let rejected = server
            .rest_client()
            .post(
                "/api/v1/auth/token",
                &serde_json::json!({
                    "grant_type": "token_exchange",
                    "capability_mask": ["Viewer"],
                    "prefixes": ["aliceCo/"],
                }),
                Some(&alice_token),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(rejected.status(), reqwest::StatusCode::UNPROCESSABLE_ENTITY);
        insta::assert_snapshot!(
            rejected.text().await.unwrap(),
            @"Failed to deserialize the JSON body into the target type: unknown field `prefixes`, expected `capability_mask` or `prefix_mask`"
        );

        // === An empty mask mints an identity-only token ===
        // The claim must be present-but-empty, not absent: `None` would be an
        // unmasked token with the caller's full authority.
        let minted = server
            .rest_client()
            .post(
                "/api/v1/auth/token",
                &serde_json::json!({
                    "grant_type": "token_exchange",
                    "capability_mask": [],
                }),
                Some(&alice_token),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(minted.status(), reqwest::StatusCode::OK);
        let body: serde_json::Value = minted.json().await.unwrap();

        let claims = server.verify_access_token(body["access_token"].as_str().unwrap());
        insta::assert_json_snapshot!(claims, {
            ".iat" => "[iat]",
            ".exp" => "[exp]",
        }, @r#"
        {
          "aud": "authenticated",
          "iat": "[iat]",
          "exp": "[exp]",
          "sub": "11111111-1111-1111-1111-111111111111",
          "role": "postgrest_cant_use_this_token",
          "email": "alice@example.test",
          "capability_mask": []
        }
        "#);

        // Exercise restriction checks independently of the minted token's role.
        for (capability_mask, prefix_mask) in [
            (Some(vec!["Viewer".to_string()]), None),
            (None, Some(vec!["aliceCo/".to_string()])),
        ] {
            let restricted_bearer = server.make_restricted_access_token(
                alice,
                Some("alice@example.test"),
                capability_mask,
                prefix_mask,
            );
            let rejected = server
                .rest_client()
                .post(
                    "/api/v1/auth/token",
                    &serde_json::json!({
                        "grant_type": "token_exchange",
                        "capability_mask": ["Viewer"],
                    }),
                    Some(&restricted_bearer),
                )
                .send()
                .await
                .unwrap();
            assert_eq!(rejected.status(), reqwest::StatusCode::FORBIDDEN);
            let message = rejected.text().await.unwrap();
            insta::allow_duplicates! {
                insta::assert_snapshot!(message,
                    @"Restricted tokens cannot mint new tokens");
            }
        }

        // === The lifetime is fixed, not capped by the bearer's ===
        // A bearer with ten minutes left still mints a full-hour token. A cap
        // would bound nothing, since an unmasked bearer can already obtain
        // long-lived credentials via createRefreshToken, and a predictable
        // lifetime is simpler for clients to reason about.
        let life_extending_token = {
            let now = tokens::now();
            server.sign_claims(&models::authorizations::ControlClaims {
                iat: now.timestamp() as u64,
                exp: (now + chrono::Duration::minutes(10)).timestamp() as u64,
                sub: alice,
                role: "authenticated".to_string(),
                aud: "authenticated".to_string(),
                email: Some("alice@example.test".to_string()),
                capability_mask: None,
                prefix_mask: None,
            })
        };
        let bearer_exp = server.verify_access_token(&life_extending_token).exp;

        let minted = server
            .rest_client()
            .post(
                "/api/v1/auth/token",
                &serde_json::json!({
                    "grant_type": "token_exchange",
                    "capability_mask": ["Viewer"],
                }),
                Some(&life_extending_token),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(minted.status(), reqwest::StatusCode::OK);
        let body: serde_json::Value = minted.json().await.unwrap();

        let claims = server.verify_access_token(body["access_token"].as_str().unwrap());
        assert_eq!(
            claims.exp - claims.iat,
            super::RESTRICTED_TOKEN_DURATION.as_secs(),
            "the lifetime is the constant even when the bearer expires sooner"
        );
        assert!(
            claims.exp > bearer_exp,
            "the minted token outlives the bearer that minted it"
        );

        // === The grant requires an authenticated caller ===
        // The route itself accepts anonymous requests (the refresh_token grant
        // needs no bearer), so the 401 comes from this grant's use of the
        // claims rather than from the extractor.
        let anonymous = server
            .rest_client()
            .post(
                "/api/v1/auth/token",
                &serde_json::json!({
                    "grant_type": "token_exchange",
                    "capability_mask": ["Viewer"],
                }),
                None,
            )
            .send()
            .await
            .unwrap();
        assert_eq!(anonymous.status(), reqwest::StatusCode::UNAUTHORIZED);
        insta::assert_snapshot!(
            anonymous.text().await.unwrap(),
            @"This is an authenticated API but the request is missing a required Authorization: Bearer token"
        );

        // === Only the `authenticated` Postgres role may mint ===
        // Scoped CI and dekaf bearers carry other `role` claims. They pass the
        // Envelope's `aud` check, but they are machine credentials rather than
        // a user session with grants to narrow, so the grant refuses them.
        let dekaf_claims = {
            let now = tokens::now();
            models::authorizations::ControlClaims {
                iat: now.timestamp() as u64,
                exp: (now + chrono::Duration::hours(1)).timestamp() as u64,
                sub: alice,
                role: "dekaf".to_string(),
                aud: "authenticated".to_string(),
                email: None,
                capability_mask: None,
                prefix_mask: None,
            }
        };
        let dekaf_token = server.sign_claims(&dekaf_claims);

        let refused = server
            .rest_client()
            .post(
                "/api/v1/auth/token",
                &serde_json::json!({"grant_type": "token_exchange", "capability_mask": ["Viewer"]}),
                Some(&dekaf_token),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(refused.status(), reqwest::StatusCode::FORBIDDEN);
        insta::assert_snapshot!(refused.text().await.unwrap(),
            @"Restricted tokens can only be minted from a user session");

        // === Service accounts cannot mint ===
        // Create an account as alice, then fabricate the access token its API
        // key would exchange into. This is equivalent to a bearer exchange
        // without needing the `jwt_sign_polyfill` fixture.
        let created: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation {
                        createServiceAccount(catalogName: "aliceCo/mint-bot", grants: []) {
                            catalogName
                        }
                    }"#
                }),
                Some(&alice_token),
            )
            .await;
        assert!(
            created["errors"].is_null(),
            "creating the service account should succeed: {created}"
        );
        let sa_user_id: uuid::Uuid = sqlx::query_scalar!(
            r#"SELECT user_id FROM internal.service_accounts WHERE catalog_name = 'aliceCo/mint-bot'::catalog_name"#
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let sa_token = server.make_access_token(sa_user_id, None);

        let refused = server
            .rest_client()
            .post(
                "/api/v1/auth/token",
                &serde_json::json!({"grant_type": "token_exchange", "capability_mask": ["Viewer"]}),
                Some(&sa_token),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(refused.status(), reqwest::StatusCode::FORBIDDEN);
        insta::assert_snapshot!(refused.text().await.unwrap(),
            @"Service account tokens cannot be used to mint restricted tokens");
    }

    /// A token minted by the endpoint is honored by GraphQL authorization:
    /// alice is admin of `aliceCo/`, and `updateAlertConfig` on that prefix
    /// requires admin, so the outcome depends solely on the mask. A minted
    /// masked token also cannot mint again, so a holder cannot widen its mask.
    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_minted_token_enforces_mask(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
        )
        .await;

        let alice = uuid::Uuid::from_bytes([0x11; 16]);
        let alice_token = server.make_access_token(alice, Some("alice@example.test"));

        // The admin mask runs first and creates the config row; the two
        // denials that follow prove the mask attenuates a user who genuinely
        // holds admin.
        for (name, mask) in [
            ("admin", serde_json::json!(["Admin"])),
            ("viewer", serde_json::json!(["Viewer"])),
            ("empty", serde_json::json!([])),
        ] {
            let minted = server
                .rest_client()
                .post(
                    "/api/v1/auth/token",
                    &serde_json::json!({
                        "grant_type": "token_exchange",
                        "capability_mask": mask,
                    }),
                    Some(&alice_token),
                )
                .send()
                .await
                .unwrap();
            assert_eq!(
                minted.status(),
                reqwest::StatusCode::OK,
                "minting the {name} mask should succeed"
            );
            let body: serde_json::Value = minted.json().await.unwrap();
            let masked_token = body["access_token"].as_str().unwrap();

            let response: serde_json::Value = server
                .graphql(
                    &serde_json::json!({
                        "query": r#"
                        mutation {
                            updateAlertConfig(
                                catalogPrefixOrName: "aliceCo/"
                                config: {}
                            ) {
                                catalogPrefixOrName
                                created
                            }
                        }"#
                    }),
                    Some(masked_token),
                )
                .await;
            insta::assert_json_snapshot!(format!("enforces_mask_{name}"), response);
        }

        // === A masked token cannot mint again ===
        let minted = server
            .rest_client()
            .post(
                "/api/v1/auth/token",
                &serde_json::json!({
                    "grant_type": "token_exchange",
                    "capability_mask": ["Admin"],
                }),
                Some(&alice_token),
            )
            .send()
            .await
            .unwrap();
        let body: serde_json::Value = minted.json().await.unwrap();
        let masked_token = body["access_token"].as_str().unwrap();

        let widened = server
            .rest_client()
            .post(
                "/api/v1/auth/token",
                &serde_json::json!({
                    "grant_type": "token_exchange",
                    "capability_mask": ["Admin", "Viewer"],
                }),
                Some(masked_token),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(widened.status(), reqwest::StatusCode::FORBIDDEN);
        insta::assert_snapshot!(
            widened.text().await.unwrap(),
            @"Restricted tokens cannot mint new tokens"
        );
    }

    /// A presented token whose mask names an unknown bundle or an invalid
    /// prefix fails authentication. It is not honored as a token narrowed to
    /// the mask's valid parts, which alone would be authorized here.
    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_malformed_mask_rejects_token(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
        )
        .await;

        let alice = uuid::Uuid::from_bytes([0x11; 16]);
        let read_data = serde_json::json!({
            "query": r#"query {
                liveSpecs(by: { prefix: "aliceCo/data/" }) {
                    edges { node { catalogName } }
                }
            }"#,
        });
        let strings = |values: &[&str]| values.iter().map(|v| v.to_string()).collect::<Vec<_>>();

        let mut outcomes = Vec::new();
        for (capability_mask, prefix_mask) in [
            (Some(strings(&["Viewer"])), Some(strings(&["aliceCo/"]))),
            (Some(strings(&["Viewer", "FutureBundle"])), None),
            (
                Some(strings(&["Viewer"])),
                Some(strings(&["aliceCo/", "aliceCo"])),
            ),
            (None, Some(strings(&["aliceCo/", ""]))),
        ] {
            let token = server.make_restricted_access_token(
                alice,
                Some("alice@example.test"),
                capability_mask.clone(),
                prefix_mask.clone(),
            );

            let read = server
                .rest_client()
                .post("/api/graphql", &read_data, Some(&token))
                .send()
                .await
                .unwrap();
            let read_status = read.status().as_u16();
            let read_body = read.text().await.unwrap();

            let mint = server
                .rest_client()
                .post(
                    "/api/v1/auth/token",
                    &serde_json::json!({"grant_type": "token_exchange", "capability_mask": []}),
                    Some(&token),
                )
                .send()
                .await
                .unwrap();

            outcomes.push(serde_json::json!({
                "capability_mask": capability_mask,
                "prefix_mask": prefix_mask,
                "graphql": [read_status, read_body],
                "mint": [mint.status().as_u16(), mint.text().await.unwrap()],
            }));
        }
        insta::assert_json_snapshot!(outcomes, @r#"
        [
          {
            "capability_mask": [
              "Viewer"
            ],
            "graphql": [
              200,
              "{\"data\":{\"liveSpecs\":{\"edges\":[{\"node\":{\"catalogName\":\"aliceCo/data/foo\"}}]}}}"
            ],
            "mint": [
              403,
              "Restricted tokens cannot mint new tokens"
            ],
            "prefix_mask": [
              "aliceCo/"
            ]
          },
          {
            "capability_mask": [
              "Viewer",
              "FutureBundle"
            ],
            "graphql": [
              401,
              "authorization bearer has an invalid mask: Unknown capability bundle \"FutureBundle\": use any of Viewer, Writer, Editor, Admin, Billing, TeamAdmin, ManageServiceAccounts, ManageDataPlane, CreateSandbox, Delegate, Assume, ViewBilling, EditBilling, EditSecret, ViewDataPlanePrivateNetworking, ModifyDataPlanePrivateNetworking, CatalogRead."
            ],
            "mint": [
              401,
              "authorization bearer has an invalid mask: Unknown capability bundle \"FutureBundle\": use any of Viewer, Writer, Editor, Admin, Billing, TeamAdmin, ManageServiceAccounts, ManageDataPlane, CreateSandbox, Delegate, Assume, ViewBilling, EditBilling, EditSecret, ViewDataPlanePrivateNetworking, ModifyDataPlanePrivateNetworking, CatalogRead."
            ],
            "prefix_mask": null
          },
          {
            "capability_mask": [
              "Viewer"
            ],
            "graphql": [
              401,
              "authorization bearer has an invalid mask: Invalid prefix \"aliceCo\": use a nonempty catalog prefix ending in '/'."
            ],
            "mint": [
              401,
              "authorization bearer has an invalid mask: Invalid prefix \"aliceCo\": use a nonempty catalog prefix ending in '/'."
            ],
            "prefix_mask": [
              "aliceCo/",
              "aliceCo"
            ]
          },
          {
            "capability_mask": null,
            "graphql": [
              401,
              "authorization bearer has an invalid mask: Invalid prefix \"\": use a nonempty catalog prefix ending in '/'."
            ],
            "mint": [
              401,
              "authorization bearer has an invalid mask: Invalid prefix \"\": use a nonempty catalog prefix ending in '/'."
            ],
            "prefix_mask": [
              "aliceCo/",
              ""
            ]
          }
        ]
        "#);
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(
            path = "../../fixtures",
            scripts("sso_tenant", "data_planes", "bob_co", "bob_co2")
        )
    )]
    async fn test_unheld_mask_bundles_are_inert(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
        )
        .await;

        let bob = uuid::Uuid::from_bytes([0x22; 16]);
        let carol = uuid::Uuid::from_bytes([0x33; 16]);

        // Bob, a genuine admin of `bobCo2/`, seeds a config row so that a
        // Viewer read below has something to return.
        let bob_token = server.make_access_token(bob, Some("bob@example.test"));
        let seeded: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation {
                        updateAlertConfig(catalogPrefixOrName: "bobCo2/", config: {}) {
                            catalogPrefixOrName
                        }
                    }"#
                }),
                Some(&bob_token),
            )
            .await;
        assert!(
            seeded["errors"].is_null(),
            "bob should be able to seed the config: {seeded}"
        );

        // === Minting accepts a bundle the caller does not hold ===
        let carol_token = server.make_access_token(carol, Some("carol@example.test"));
        let minted = server
            .rest_client()
            .post(
                "/api/v1/auth/token",
                &serde_json::json!({
                    "grant_type": "token_exchange",
                    "capability_mask": ["Admin"],
                }),
                Some(&carol_token),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(
            minted.status(),
            reqwest::StatusCode::OK,
            "a mask wider than the caller's grants is still minted"
        );
        let body: serde_json::Value = minted.json().await.unwrap();
        let masked_token = body["access_token"].as_str().unwrap();

        // === The unheld admin bit confers nothing ===
        let denied: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation {
                        updateAlertConfig(catalogPrefixOrName: "bobCo2/", config: {}) {
                            catalogPrefixOrName
                        }
                    }"#
                }),
                Some(masked_token),
            )
            .await;
        assert!(denied["data"].is_null(), "mutation must not run: {denied}");
        assert_eq!(
            denied["errors"][0]["message"],
            "PermissionDenied: the presented credential (user: carol@example.test) lacks the capability bits required for this operation against 'bobCo2/'. Retry with one of: TeamAdmin, Admin",
            "the mask cannot grant admin carol lacks: {denied}"
        );

        // === The Viewer bits carol does hold keep working ===
        // `admin` includes Viewer, and carol's grant is Viewer, so the
        // intersection is exactly her real authority.
        let read: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    query {
                        alertConfigs(filter: { catalogPrefixOrName: { startsWith: "bobCo2/" } }) {
                            edges { node { catalogPrefixOrName } }
                        }
                    }"#
                }),
                Some(masked_token),
            )
            .await;
        assert!(read["errors"].is_null(), "the read must succeed: {read}");
        assert_eq!(
            read["data"]["alertConfigs"]["edges"],
            serde_json::json!([{ "node": { "catalogPrefixOrName": "bobCo2/" } }]),
            "carol still reads what Viewer allows: {read}"
        );
    }

    /// The `refresh_token` grant authenticates with the credential in its body
    /// and must ignore the `Authorization` header entirely: the header is
    /// neither acted on nor allowed to fail the request. The sharpest case is
    /// a client that sends its single-use credential in both places. If the
    /// header were exchanged first, that exchange would rotate the secret and
    /// discard the replacement, the body exchange would then fail, and the
    /// client would be locked out. Instead the credential rotates exactly
    /// once and the response carries the replacement.
    ///
    /// Runs the real SQL `generate_access_token` under the `jwt_sign_polyfill`
    /// fixture, which supplies the signing secret and HS256 `sign()` that the
    /// sqlx::test database otherwise lacks.
    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(
            path = "../../fixtures",
            scripts("data_planes", "alice", "jwt_sign_polyfill")
        )
    )]
    async fn test_refresh_grant_ignores_authorization_header(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
        )
        .await;

        let alice = uuid::Uuid::from_bytes([0x11; 16]);

        // Insert a rotating credential directly to isolate exchange behavior.
        let secret = "single-use-secret";
        let id: models::Id = sqlx::query_scalar(
            "INSERT INTO refresh_tokens (id, user_id, multi_use, valid_for, hash, detail)
             VALUES (internal.id_generator(), $1, false, interval '30 days', crypt($2, gen_salt('bf')), 'single-use')
             RETURNING id",
        )
        .bind(alice)
        .bind(secret)
        .fetch_one(&pool)
        .await
        .unwrap();

        let uses = || async {
            sqlx::query_scalar::<_, i32>("SELECT uses FROM refresh_tokens WHERE id = $1")
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap()
        };
        let refresh_body = |secret: &str| {
            serde_json::json!({
                "grant_type": "refresh_token",
                "refresh_token_id": id,
                "secret": secret,
            })
        };
        let bearer_credential = |secret: &str| {
            use base64::Engine;
            base64::engine::general_purpose::STANDARD
                .encode(serde_json::json!({ "id": id, "secret": secret }).to_string())
        };

        // === The same single-use credential in header and body rotates once ===
        let exchanged = server
            .rest_client()
            .post(
                "/api/v1/auth/token",
                &refresh_body(secret),
                Some(&bearer_credential(secret)),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(exchanged.status(), reqwest::StatusCode::OK);
        let body: super::TokenResponse = exchanged.json().await.unwrap();
        assert_eq!(uses().await, 1, "the credential was exchanged exactly once");

        let rotated = body
            .refresh_token
            .expect("a single-use exchange returns the replacement credential");
        assert_eq!(rotated.id, id);
        assert_ne!(rotated.secret, secret, "the secret was rotated");

        // The SQL-minted access token is a full-authority user token that
        // verifies under the server's keys.
        let claims = server.verify_access_token(&body.access_token);
        insta::assert_json_snapshot!(claims, {
            ".iat" => "[iat]",
            ".exp" => "[exp]",
        }, @r#"
        {
          "aud": "authenticated",
          "iat": "[iat]",
          "exp": "[exp]",
          "sub": "11111111-1111-1111-1111-111111111111",
          "role": "authenticated"
        }
        "#);

        // The pre-rotation secret is dead, and the replacement works. This is
        // what a header exchange would have broken: the client would hold only
        // the dead secret.
        let stale = server
            .rest_client()
            .post("/api/v1/auth/token", &refresh_body(secret), None)
            .send()
            .await
            .unwrap();
        assert_eq!(stale.status(), reqwest::StatusCode::UNAUTHORIZED);
        assert_eq!(uses().await, 1, "a failed exchange does not count as a use");

        let mut secret = rotated.secret;
        let renewed = server
            .rest_client()
            .post("/api/v1/auth/token", &refresh_body(&secret), None)
            .send()
            .await
            .unwrap();
        assert_eq!(renewed.status(), reqwest::StatusCode::OK);
        let body: super::TokenResponse = renewed.json().await.unwrap();
        secret = body.refresh_token.unwrap().secret;
        assert_eq!(uses().await, 2);

        // === Malformed and expired headers are ignored on the refresh grant ===
        // Each of these would be rejected by the Envelope extractor, so a
        // successful exchange proves the header was never examined.
        let expired_bearer = {
            let now = tokens::now();
            server.sign_claims(&models::authorizations::ControlClaims {
                iat: (now - chrono::Duration::hours(2)).timestamp() as u64,
                exp: (now - chrono::Duration::hours(1)).timestamp() as u64,
                sub: alice,
                role: "authenticated".to_string(),
                aud: "authenticated".to_string(),
                email: None,
                capability_mask: None,
                prefix_mask: None,
            })
        };
        for (name, header) in [
            ("a non-bearer scheme", "Basic Zm9vOmJhcg==".to_string()),
            ("an unparseable bearer", "Bearer not.a.jwt".to_string()),
            ("an expired bearer", format!("Bearer {expired_bearer}")),
        ] {
            let exchanged = server
                .rest_client()
                .post("/api/v1/auth/token", &refresh_body(&secret), None)
                .header("Authorization", &header)
                .send()
                .await
                .unwrap();
            let status = exchanged.status();
            let body: serde_json::Value = exchanged.json().await.unwrap();
            assert_eq!(
                status,
                reqwest::StatusCode::OK,
                "{name} in the header must not affect the refresh grant: {body}"
            );
            secret = body["refresh_token"]["secret"]
                .as_str()
                .unwrap()
                .to_string();
        }
        assert_eq!(uses().await, 5);

        // === Contrast: the token_exchange grant does read the header ===
        // The same expired bearer is rejected there, so the refresh grant's
        // indifference above is a property of the grant, not of the route.
        let refused = server
            .rest_client()
            .post(
                "/api/v1/auth/token",
                &serde_json::json!({
                    "grant_type": "token_exchange",
                    "capability_mask": ["Viewer"],
                }),
                Some(&expired_bearer),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(refused.status(), reqwest::StatusCode::UNAUTHORIZED);
    }
}
