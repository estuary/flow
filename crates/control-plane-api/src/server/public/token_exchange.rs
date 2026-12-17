use std::sync::Arc;

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
#[serde(tag = "grant_type", deny_unknown_fields)]
pub enum TokenRequest {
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

// The grant authenticates with the credential in its body, and ignores any
// Authorization header.
pub async fn handle_post_token(
    axum::extract::State(app): axum::extract::State<Arc<crate::App>>,
    axum::Json(req): axum::Json<TokenRequest>,
) -> Result<axum::Json<TokenResponse>, crate::ApiError> {
    let TokenRequest::RefreshToken {
        refresh_token_id,
        secret,
    } = req;
    let response = generate_access_token(&app.pg_pool, refresh_token_id, &secret).await?;
    Ok(axum::Json(response))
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

#[cfg(test)]
mod test {
    use crate::test_server;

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

        let secret = "single-use-secret";
        let id = server.insert_refresh_token(alice, false, secret).await;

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
          "role": "authenticated",
          "email": "alice@example.com"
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
                app_metadata: None,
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
    }

    /// An exchanged access token carries the claims that a sign-in session
    /// takes from the user's `auth.users` row, and none of the session's own
    /// claims (`session_id`, `aal`, `amr`, `client_id`, `scope`).
    ///
    /// Alice, of the `alice` fixture, has only an email. Bob signs in through
    /// SSO, so his `app_metadata.providers` holds an `sso:` entry. Carol is
    /// anonymous (`is_anonymous` is true), and her row has no email, phone or
    /// metadata.
    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(
            path = "../../fixtures",
            scripts("data_planes", "alice", "jwt_sign_polyfill")
        )
    )]
    async fn test_exchanged_token_carries_user_claims(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
        )
        .await;

        let alice = uuid::Uuid::from_bytes([0x11; 16]);
        let bob = uuid::Uuid::from_bytes([0x22; 16]);
        let carol = uuid::Uuid::from_bytes([0x33; 16]);

        sqlx::query(
            r#"
            INSERT INTO auth.users (id, email, phone, raw_app_meta_data, raw_user_meta_data, is_anonymous) VALUES
                (
                    $1,
                    'bob@acme.example',
                    '15555550100',
                    '{"provider": "sso:aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "providers": ["sso:aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"]}',
                    '{"full_name": "Bob Example"}',
                    false
                ),
                ($2, NULL, NULL, NULL, NULL, true)
            "#,
        )
        .bind(bob)
        .bind(carol)
        .execute(&pool)
        .await
        .unwrap();

        let mut payloads = Vec::new();
        for user_id in [alice, bob, carol] {
            let (_, payload) = server.exchange_refresh_token(user_id).await;
            assert_eq!(
                payload["exp"].as_u64().unwrap() - payload["iat"].as_u64().unwrap(),
                3600
            );
            payloads.push(payload);
        }

        insta::assert_json_snapshot!(payloads, {
            "[].iat" => "[iat]",
            "[].exp" => "[exp]",
        }, @r#"
        [
          {
            "app_metadata": null,
            "aud": "authenticated",
            "email": "alice@example.com",
            "exp": "[exp]",
            "iat": "[iat]",
            "is_anonymous": false,
            "phone": "",
            "role": "authenticated",
            "sub": "11111111-1111-1111-1111-111111111111",
            "user_metadata": null
          },
          {
            "app_metadata": {
              "provider": "sso:aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
              "providers": [
                "sso:aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
              ]
            },
            "aud": "authenticated",
            "email": "bob@acme.example",
            "exp": "[exp]",
            "iat": "[iat]",
            "is_anonymous": false,
            "phone": "15555550100",
            "role": "authenticated",
            "sub": "22222222-2222-2222-2222-222222222222",
            "user_metadata": {
              "full_name": "Bob Example"
            }
          },
          {
            "app_metadata": null,
            "aud": "authenticated",
            "email": "",
            "exp": "[exp]",
            "iat": "[iat]",
            "is_anonymous": true,
            "phone": "",
            "role": "authenticated",
            "sub": "33333333-3333-3333-3333-333333333333",
            "user_metadata": null
          }
        ]
        "#);
    }
}
