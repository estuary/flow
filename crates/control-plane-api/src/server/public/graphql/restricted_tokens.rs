use super::Sensitive;
use async_graphql::Context;
use itertools::Itertools;

/// The longest lifetime a restricted token may be minted with.
const MAX_RESTRICTED_TOKEN_DURATION: std::time::Duration = std::time::Duration::from_secs(3600);

#[derive(Debug, Clone, async_graphql::SimpleObject)]
pub struct RestrictedToken {
    /// Bearer access token carrying the requested masks.
    pub access_token: Sensitive,
    /// Capability bundles of the token's capability mask, each named once.
    pub capability_bundles: Vec<models::authz::CapabilityBundle>,
    /// Catalog prefixes of the token's prefix mask.
    pub prefixes: Vec<String>,
    pub expires_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Default)]
pub struct RestrictedTokensMutation;

#[async_graphql::Object]
impl RestrictedTokensMutation {
    /// Mint an access token which acts for the authenticated user with
    /// narrowed authority. Its capability bits are those of the user's grants
    /// which `capabilityBundles` also contain, at only those prefixes under
    /// `prefixes`.
    ///
    /// The token cannot be refreshed, and cannot mint other tokens. Only an
    /// unrestricted user session may mint one: a restricted token or a service
    /// account may not.
    async fn create_restricted_token(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "Capability bundles of the token's capability mask; at least one")]
        capability_bundles: Vec<models::authz::CapabilityBundle>,
        #[graphql(desc = "Catalog prefixes of the token's prefix mask; at least one")]
        prefixes: Vec<String>,
        #[graphql(
            desc = "ISO 8601 duration of token validity (e.g. PT30M); must be greater than zero and at most one hour",
            default_with = "String::from(\"PT1H\")"
        )]
        valid_for: String,
    ) -> async_graphql::Result<RestrictedToken> {
        let env = ctx.data::<crate::Envelope>()?;
        let app = ctx.data::<std::sync::Arc<crate::App>>()?;
        let claims = env.claims()?;

        if claims.is_restricted() {
            return Err(async_graphql::Error::new(
                "restricted tokens cannot mint new tokens",
            ));
        }
        // Only user sessions mint. Machine bearers (e.g. scoped CI roles) also
        // carry `aud: authenticated`, but they don't act for a user with grants.
        if claims.role != "authenticated" {
            return Err(async_graphql::Error::new(
                "restricted tokens can only be minted from a user session",
            ));
        }
        if crate::server::is_service_account(&env.pg_pool, claims.sub).await? {
            return Err(async_graphql::Error::new(
                "service accounts cannot mint restricted tokens",
            ));
        }

        // An empty mask would mint a token which authorizes nothing.
        if capability_bundles.is_empty() {
            return Err(async_graphql::Error::new(
                "capabilityBundles must name at least one bundle",
            ));
        }
        if prefixes.is_empty() {
            return Err(async_graphql::Error::new(
                "prefixes must name at least one prefix",
            ));
        }
        // Refuse a mask which a verifier would reject, rather than sign it.
        let prefixes =
            models::authz::parse_prefix_mask(&prefixes).map_err(async_graphql::Error::new)?;

        let valid_for = parse_valid_for(&env.pg_pool, &valid_for).await?;
        if valid_for.is_zero() || valid_for > MAX_RESTRICTED_TOKEN_DURATION {
            return Err(async_graphql::Error::new(
                "validFor must be greater than zero and at most one hour",
            ));
        }

        let capability_bundles: Vec<_> = capability_bundles.into_iter().unique().collect();
        let issued_at = env.started;
        // Claims have whole seconds, and `expiresAt` reports the token's own.
        let expires_at = chrono::DateTime::from_timestamp((issued_at + valid_for).timestamp(), 0)
            .expect("expiry is within chrono's range");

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
            app_metadata: claims.app_metadata.clone(),
            capability_mask: Some(
                capability_bundles
                    .iter()
                    .map(|bundle| <&str>::from(bundle).to_string())
                    .collect(),
            ),
            prefix_mask: Some(prefixes.clone()),
        };
        let access_token = tokens::jwt::sign(&claims, &app.control_plane_jwt_encode_key)?;

        tracing::info!(
            %claims.sub,
            capability_mask = ?claims.capability_mask,
            exp = claims.exp,
            prefix_mask = ?claims.prefix_mask,
            "minted restricted token"
        );

        Ok(RestrictedToken {
            access_token: Sensitive::new(access_token),
            capability_bundles,
            prefixes,
            expires_at,
        })
    }
}

/// Parse an ISO 8601 duration with Postgres, as `createRefreshToken` does, so
/// the two mutations accept the same spellings.
async fn parse_valid_for(
    pg_pool: &sqlx::PgPool,
    valid_for: &str,
) -> async_graphql::Result<std::time::Duration> {
    let invalid =
        || async_graphql::Error::new("validFor must be an ISO 8601 duration (e.g. PT30M)");

    // ISO 8601 durations begin with 'P'. Postgres also accepts its own
    // spellings, such as "1 hour", which this mutation does not.
    if !valid_for.starts_with('P') {
        return Err(invalid());
    }

    let micros = sqlx::query_scalar!(
        r#"SELECT (EXTRACT(EPOCH FROM $1::text::interval) * 1000000)::bigint AS "micros!""#,
        valid_for,
    )
    .fetch_one(pg_pool)
    .await
    .map_err(|err| {
        // Postgres raises SQLSTATE 22007 (invalid_datetime_format) for a
        // malformed interval, 22015 (interval_field_overflow) for one too
        // extreme to parse, and 22003 (numeric_value_out_of_range) for one
        // whose microseconds overflow a bigint.
        let code = err.as_database_error().and_then(|e| e.code());
        if matches!(code.as_deref(), Some("22007" | "22015" | "22003")) {
            invalid()
        } else {
            tracing::error!(?err, "failed to parse validFor");
            async_graphql::Error::new("failed to parse validFor")
        }
    })?;

    // A negative duration is reported as zero, which the caller rejects.
    Ok(std::time::Duration::from_micros(micros.max(0) as u64))
}

#[cfg(test)]
mod test {
    use crate::test_server;

    async fn mint(
        server: &test_server::TestServer,
        bearer: Option<&str>,
        variables: serde_json::Value,
    ) -> serde_json::Value {
        // Omit `validFor` unless it's given, to exercise its default.
        let (declare, pass) = if variables.get("validFor").is_some() {
            (", $validFor: String!", ", validFor: $validFor")
        } else {
            ("", "")
        };
        let query = format!(
            r#"mutation($capabilityBundles: [CapabilityBundle!]!, $prefixes: [String!]!{declare}) {{
                createRestrictedToken(capabilityBundles: $capabilityBundles, prefixes: $prefixes{pass}) {{
                    accessToken
                    capabilityBundles
                    prefixes
                    expiresAt
                }}
            }}"#
        );
        server
            .graphql(
                &serde_json::json!({"query": query, "variables": variables}),
                bearer,
            )
            .await
    }

    /// Returns the error message of a refused mint, or panics if it succeeded.
    async fn refusal(
        server: &test_server::TestServer,
        bearer: Option<&str>,
        variables: serde_json::Value,
    ) -> String {
        let response = mint(server, bearer, variables).await;
        response["errors"][0]["message"]
            .as_str()
            .unwrap_or_else(|| panic!("expected a refusal: {response}"))
            .to_string()
    }

    /// Checks caller eligibility, request validation, the minted claims, and
    /// the token's lifetime.
    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_create_restricted_token(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
        )
        .await;

        let alice = uuid::Uuid::from_bytes([0x11; 16]);
        let alice_token = server.make_access_token(alice, Some("alice@example.test"));

        // === Invalid requests are refused, not signed ===
        let mut refusals = Vec::new();
        for variables in [
            serde_json::json!({"capabilityBundles": ["Viewer", "FutureBundle"], "prefixes": ["aliceCo/"]}),
            // Postgres's spelling of a bundle is not its name.
            serde_json::json!({"capabilityBundles": ["team_admin"], "prefixes": ["aliceCo/"]}),
            serde_json::json!({"capabilityBundles": [], "prefixes": ["aliceCo/"]}),
            serde_json::json!({"capabilityBundles": ["Viewer"], "prefixes": []}),
            serde_json::json!({"capabilityBundles": ["Viewer"], "prefixes": ["aliceCo/", "aliceCo"]}),
            serde_json::json!({"capabilityBundles": ["Viewer"], "prefixes": [""]}),
            serde_json::json!({"capabilityBundles": ["Viewer"], "prefixes": ["/aliceCo/"]}),
            serde_json::json!({"capabilityBundles": ["Viewer"], "prefixes": ["aliceCo/"], "validFor": "PT0S"}),
            serde_json::json!({"capabilityBundles": ["Viewer"], "prefixes": ["aliceCo/"], "validFor": "PT1H1S"}),
            serde_json::json!({"capabilityBundles": ["Viewer"], "prefixes": ["aliceCo/"], "validFor": "P1D"}),
            serde_json::json!({"capabilityBundles": ["Viewer"], "prefixes": ["aliceCo/"], "validFor": "P-1D"}),
            serde_json::json!({"capabilityBundles": ["Viewer"], "prefixes": ["aliceCo/"], "validFor": "1 hour"}),
            serde_json::json!({"capabilityBundles": ["Viewer"], "prefixes": ["aliceCo/"], "validFor": "Pgarbage"}),
            serde_json::json!({"capabilityBundles": ["Viewer"], "prefixes": ["aliceCo/"], "validFor": "P999999999999Y"}),
        ] {
            let message = refusal(&server, Some(&alice_token), variables.clone()).await;
            refusals.push(serde_json::json!({"variables": variables, "message": message}));
        }
        insta::assert_json_snapshot!(refusals, @r#"
        [
          {
            "message": "Invalid value for argument \"capabilityBundles.1\", enumeration type \"CapabilityBundle\" does not contain the value \"FutureBundle\"",
            "variables": {
              "capabilityBundles": [
                "Viewer",
                "FutureBundle"
              ],
              "prefixes": [
                "aliceCo/"
              ]
            }
          },
          {
            "message": "Invalid value for argument \"capabilityBundles.0\", enumeration type \"CapabilityBundle\" does not contain the value \"team_admin\"",
            "variables": {
              "capabilityBundles": [
                "team_admin"
              ],
              "prefixes": [
                "aliceCo/"
              ]
            }
          },
          {
            "message": "capabilityBundles must name at least one bundle",
            "variables": {
              "capabilityBundles": [],
              "prefixes": [
                "aliceCo/"
              ]
            }
          },
          {
            "message": "prefixes must name at least one prefix",
            "variables": {
              "capabilityBundles": [
                "Viewer"
              ],
              "prefixes": []
            }
          },
          {
            "message": "Invalid prefix \"aliceCo\": use a nonempty catalog prefix ending in '/'.",
            "variables": {
              "capabilityBundles": [
                "Viewer"
              ],
              "prefixes": [
                "aliceCo/",
                "aliceCo"
              ]
            }
          },
          {
            "message": "Invalid prefix \"\": use a nonempty catalog prefix ending in '/'.",
            "variables": {
              "capabilityBundles": [
                "Viewer"
              ],
              "prefixes": [
                ""
              ]
            }
          },
          {
            "message": "Invalid prefix \"/aliceCo/\": use a nonempty catalog prefix ending in '/'.",
            "variables": {
              "capabilityBundles": [
                "Viewer"
              ],
              "prefixes": [
                "/aliceCo/"
              ]
            }
          },
          {
            "message": "validFor must be greater than zero and at most one hour",
            "variables": {
              "capabilityBundles": [
                "Viewer"
              ],
              "prefixes": [
                "aliceCo/"
              ],
              "validFor": "PT0S"
            }
          },
          {
            "message": "validFor must be greater than zero and at most one hour",
            "variables": {
              "capabilityBundles": [
                "Viewer"
              ],
              "prefixes": [
                "aliceCo/"
              ],
              "validFor": "PT1H1S"
            }
          },
          {
            "message": "validFor must be greater than zero and at most one hour",
            "variables": {
              "capabilityBundles": [
                "Viewer"
              ],
              "prefixes": [
                "aliceCo/"
              ],
              "validFor": "P1D"
            }
          },
          {
            "message": "validFor must be greater than zero and at most one hour",
            "variables": {
              "capabilityBundles": [
                "Viewer"
              ],
              "prefixes": [
                "aliceCo/"
              ],
              "validFor": "P-1D"
            }
          },
          {
            "message": "validFor must be an ISO 8601 duration (e.g. PT30M)",
            "variables": {
              "capabilityBundles": [
                "Viewer"
              ],
              "prefixes": [
                "aliceCo/"
              ],
              "validFor": "1 hour"
            }
          },
          {
            "message": "validFor must be an ISO 8601 duration (e.g. PT30M)",
            "variables": {
              "capabilityBundles": [
                "Viewer"
              ],
              "prefixes": [
                "aliceCo/"
              ],
              "validFor": "Pgarbage"
            }
          },
          {
            "message": "validFor must be an ISO 8601 duration (e.g. PT30M)",
            "variables": {
              "capabilityBundles": [
                "Viewer"
              ],
              "prefixes": [
                "aliceCo/"
              ],
              "validFor": "P999999999999Y"
            }
          }
        ]
        "#);

        // === The minted token names each bundle once, and lasts an hour by default ===
        let minted = mint(
            &server,
            Some(&alice_token),
            serde_json::json!({
                "capabilityBundles": ["Viewer", "Admin", "TeamAdmin", "Admin"],
                "prefixes": ["aliceCo/in/", "aliceCo/out/"],
            }),
        )
        .await;
        let token = minted["data"]["createRestrictedToken"]["accessToken"]
            .as_str()
            .unwrap_or_else(|| panic!("mint should succeed: {minted}"))
            .to_string();
        let claims = server.verify_access_token(&token);
        assert_eq!(claims.exp - claims.iat, 3600);
        let expires_at: chrono::DateTime<chrono::Utc> =
            serde_json::from_value(minted["data"]["createRestrictedToken"]["expiresAt"].clone())
                .unwrap();
        assert_eq!(expires_at.timestamp(), claims.exp as i64);
        insta::assert_json_snapshot!(minted, {
            ".data.createRestrictedToken.accessToken" => "[token]",
            ".data.createRestrictedToken.expiresAt" => "[expiresAt]",
        }, @r#"
        {
          "data": {
            "createRestrictedToken": {
              "accessToken": "[token]",
              "capabilityBundles": [
                "Viewer",
                "Admin",
                "TeamAdmin"
              ],
              "expiresAt": "[expiresAt]",
              "prefixes": [
                "aliceCo/in/",
                "aliceCo/out/"
              ]
            }
          }
        }
        "#);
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
          ],
          "prefix_mask": [
            "aliceCo/in/",
            "aliceCo/out/"
          ]
        }
        "#);

        // === validFor sets a shorter lifetime ===
        let minted = mint(
            &server,
            Some(&alice_token),
            serde_json::json!({
                "capabilityBundles": ["Viewer"],
                "prefixes": ["aliceCo/"],
                "validFor": "PT30M",
            }),
        )
        .await;
        let claims = server.verify_access_token(
            minted["data"]["createRestrictedToken"]["accessToken"]
                .as_str()
                .unwrap(),
        );
        assert_eq!(claims.exp - claims.iat, 1800);

        let viewer = serde_json::json!({"capabilityBundles": ["Viewer"], "prefixes": ["aliceCo/"]});

        // === A restricted token cannot mint, so a holder cannot widen its masks ===
        // Includes a token from the real mint.
        let mut restricted_bearers = vec![token];
        for (capability_mask, prefix_mask) in [
            (Some(vec!["Viewer".to_string()]), None),
            (None, Some(vec!["aliceCo/".to_string()])),
        ] {
            restricted_bearers.push(server.make_restricted_access_token(
                alice,
                Some("alice@example.test"),
                capability_mask,
                prefix_mask,
            ));
        }
        for bearer in restricted_bearers {
            let message = refusal(&server, Some(&bearer), viewer.clone()).await;
            insta::allow_duplicates! {
                insta::assert_snapshot!(message, @"restricted tokens cannot mint new tokens");
            }
        }

        // === The lifetime is as requested, not capped by the bearer's ===
        // A bearer with ten minutes left still mints a full-hour token. A cap
        // would bound nothing, since an unmasked bearer can already obtain
        // long-lived credentials via createRefreshToken.
        let short_lived_bearer = {
            let now = tokens::now();
            server.sign_claims(&models::authorizations::ControlClaims {
                iat: now.timestamp() as u64,
                exp: (now + chrono::Duration::minutes(10)).timestamp() as u64,
                sub: alice,
                role: "authenticated".to_string(),
                aud: "authenticated".to_string(),
                email: Some("alice@example.test".to_string()),
                app_metadata: None,
                capability_mask: None,
                prefix_mask: None,
            })
        };
        let bearer_exp = server.verify_access_token(&short_lived_bearer).exp;
        let minted = mint(&server, Some(&short_lived_bearer), viewer.clone()).await;
        let claims = server.verify_access_token(
            minted["data"]["createRestrictedToken"]["accessToken"]
                .as_str()
                .unwrap(),
        );
        assert_eq!(claims.exp - claims.iat, 3600);
        assert!(
            claims.exp > bearer_exp,
            "the minted token outlives the bearer that minted it"
        );

        // === Minting requires an authenticated caller ===
        let message = refusal(&server, None, viewer.clone()).await;
        insta::assert_snapshot!(message, @r#"code: 'The request does not have valid authentication credentials', message: "This is an authenticated API but the request is missing a required Authorization: Bearer token""#);

        // === Only the `authenticated` Postgres role may mint ===
        // Scoped CI and dekaf bearers carry other `role` claims. They pass the
        // Envelope's `aud` check, but they are machine credentials rather than
        // a user session with grants to narrow.
        let dekaf_token = {
            let now = tokens::now();
            server.sign_claims(&models::authorizations::ControlClaims {
                iat: now.timestamp() as u64,
                exp: (now + chrono::Duration::hours(1)).timestamp() as u64,
                sub: alice,
                role: "dekaf".to_string(),
                aud: "authenticated".to_string(),
                email: None,
                app_metadata: None,
                capability_mask: None,
                prefix_mask: None,
            })
        };
        let message = refusal(&server, Some(&dekaf_token), viewer.clone()).await;
        insta::assert_snapshot!(message, @"restricted tokens can only be minted from a user session");

        // === Service accounts cannot mint ===
        // Create an account as alice, then fabricate the access token its API
        // key would exchange into.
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
        let message = refusal(&server, Some(&sa_token), viewer).await;
        insta::assert_snapshot!(message, @"service accounts cannot mint restricted tokens");
    }

    /// A restricted token minted from an exchanged access token carries the
    /// user's `email` and `app_metadata`, which the exchange took from the
    /// user's `auth.users` row. Alice signs in through SSO here.
    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(
            path = "../../../fixtures",
            scripts("data_planes", "alice", "jwt_sign_polyfill")
        )
    )]
    async fn test_restricted_token_carries_user_claims(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
        )
        .await;

        let alice = uuid::Uuid::from_bytes([0x11; 16]);
        sqlx::query(
            r#"UPDATE auth.users SET
                phone = '15555550100',
                raw_app_meta_data = '{"provider": "sso:aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "providers": ["sso:aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"]}',
                raw_user_meta_data = '{"full_name": "Alice Example"}'
            WHERE id = $1"#,
        )
        .bind(alice)
        .execute(&pool)
        .await
        .unwrap();

        let (bearer, _) = server.exchange_refresh_token(alice).await;

        let minted = mint(
            &server,
            Some(&bearer),
            serde_json::json!({"capabilityBundles": ["Viewer"], "prefixes": ["aliceCo/"]}),
        )
        .await;
        let token = minted["data"]["createRestrictedToken"]["accessToken"]
            .as_str()
            .unwrap_or_else(|| panic!("mint should succeed: {minted}"));

        let payload = server.verify_access_token_payload(token);
        insta::assert_json_snapshot!(payload, {
            ".iat" => "[iat]",
            ".exp" => "[exp]",
        }, @r#"
        {
          "app_metadata": {
            "provider": "sso:aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            "providers": [
              "sso:aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
            ]
          },
          "aud": "authenticated",
          "capability_mask": [
            "Viewer"
          ],
          "email": "alice@example.com",
          "exp": "[exp]",
          "iat": "[iat]",
          "prefix_mask": [
            "aliceCo/"
          ],
          "role": "postgrest_cant_use_this_token",
          "sub": "11111111-1111-1111-1111-111111111111"
        }
        "#);
    }

    /// A minted token is honored by GraphQL authorization. Alice is admin of
    /// `aliceCo/`, and `updateAlertConfig` requires admin, so the outcome
    /// depends solely on the masks.
    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_restricted_token_enforces_masks(pool: sqlx::PgPool) {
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

        for (prefixes, capability_bundles, allowed) in [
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
            (
                serde_json::json!(["otherCo/"]),
                serde_json::json!(["Admin"]),
                false,
            ),
        ] {
            let minted = mint(
                &server,
                Some(&alice_token),
                serde_json::json!({"capabilityBundles": capability_bundles, "prefixes": prefixes}),
            )
            .await;
            let token = minted["data"]["createRestrictedToken"]["accessToken"]
                .as_str()
                .unwrap_or_else(|| panic!("mint should succeed: {minted}"));
            let claims = server.verify_access_token(token);
            assert_eq!(serde_json::to_value(&claims.prefix_mask).unwrap(), prefixes);
            assert_eq!(
                serde_json::to_value(&claims.capability_mask).unwrap(),
                capability_bundles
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
                    "prefixes {prefixes}, capability_bundles {capability_bundles}, prefix {prefix}: {response}"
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
    }

    /// A presented token whose mask names an unknown bundle or an invalid
    /// prefix fails authentication. It is not honored as a token narrowed to
    /// the mask's valid parts, which alone would be authorized here.
    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "alice"))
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

            outcomes.push(serde_json::json!({
                "capability_mask": capability_mask,
                "prefix_mask": prefix_mask,
                "graphql": [read.status().as_u16(), read.text().await.unwrap()],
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
              "authorization bearer has an invalid mask: Unknown capability bundle \"FutureBundle\": use any of Viewer, Writer, Editor, Admin, Billing, TeamAdmin, ManageServiceAccounts, ManageDataPlane, Delegate, Assume, ViewBilling, EditBilling, EditSecret, ViewDataPlanePrivateNetworking, ModifyDataPlanePrivateNetworking, CatalogRead."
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
            path = "../../../fixtures",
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
        let minted = mint(
            &server,
            Some(&carol_token),
            serde_json::json!({"capabilityBundles": ["Admin"], "prefixes": ["bobCo2/"]}),
        )
        .await;
        let masked_token = minted["data"]["createRestrictedToken"]["accessToken"]
            .as_str()
            .unwrap_or_else(|| {
                panic!("a mask wider than the caller's grants is still minted: {minted}")
            });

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
        // `Admin` includes Viewer, and carol's grant is Viewer, so the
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
}
