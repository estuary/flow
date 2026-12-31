use super::filters;
use async_graphql::{Context, types::connection};

/// A prefix to which the user is authorized.
#[derive(Debug, Clone, async_graphql::SimpleObject)]
#[graphql(complex)]
pub struct PrefixRef {
    /// The prefix to which the user is authorized.
    pub prefix: models::Prefix,
    #[graphql(skip)]
    pub bits: models::authz::CapabilityBits,
}

#[async_graphql::ComplexObject]
impl PrefixRef {
    /// The highest legacy tier whose capability bits the user holds at this
    /// prefix.
    ///
    /// Exists solely so the dashboard's read/write/admin prefix-bucket
    /// store keeps working until it migrates to `capabilityBundles`.
    /// Once that migration lands, this field and its derivation can be
    /// deleted.
    #[graphql(
        name = "userCapability",
        deprecation = "Use `PrefixRef.capabilityBundles` instead."
    )]
    async fn user_legacy_tier(&self) -> models::authz::LegacyTier {
        models::authz::LegacyTier::tier_of(self.bits)
    }

    /// Capability bits the user holds at this prefix.
    #[graphql(deprecation = "Use `PrefixRef.capabilityBundles` instead.")]
    async fn capability_bits(&self) -> Vec<models::authz::CapabilityBit> {
        self.bits.iter().collect()
    }

    /// Capability bundles whose bits the user holds at this prefix.
    async fn capability_bundles(&self) -> Vec<models::authz::CapabilityBundle> {
        models::authz::bundles_covering(self.bits).collect()
    }

    /// Capability bundles whose bits the user holds at this prefix.
    #[graphql(
        name = "capabilities",
        deprecation = "Use `PrefixRef.capabilityBundles` instead."
    )]
    async fn deprecated_capabilities(&self) -> Vec<models::authz::CapabilityBundle> {
        models::authz::bundles_covering(self.bits).collect()
    }
}

#[derive(Debug, Clone, async_graphql::InputObject)]
pub struct PrefixesBy {
    /// Returns only prefixes where the user holds the capability bits of
    /// every listed bundle.
    #[graphql(default)]
    pub capability_bundles: Vec<models::authz::CapabilityBundle>,
    /// Returns only prefixes where the user holds the capability bits of this
    /// legacy tier.
    #[graphql(
        name = "minCapability",
        default_with = "models::authz::LegacyTier::None",
        deprecation = "Use `PrefixesBy.capabilityBundles` instead."
    )]
    pub min_legacy_tier: models::authz::LegacyTier,
}

/// Optional filter for the `prefixes` query. A filter only narrows the
/// prefixes the caller can reach.
#[derive(Debug, Clone, Default, async_graphql::InputObject)]
pub struct PrefixesFilter {
    /// Filter on the returned prefix.
    pub prefix: Option<filters::PrefixFilter>,
}

pub type PaginatedPrefixes = connection::Connection<
    String,
    PrefixRef,
    connection::EmptyFields,
    connection::EmptyFields,
    connection::DefaultConnectionName,
    connection::DefaultEdgeName,
    connection::DisableNodesField,
>;

#[derive(Debug, Default)]
pub struct PrefixesQuery;

#[async_graphql::Object]
impl PrefixesQuery {
    pub async fn prefixes(
        &self,
        ctx: &Context<'_>,
        by: Option<PrefixesBy>,
        filter: Option<PrefixesFilter>,
        after: Option<String>,
        first: Option<i32>,
    ) -> async_graphql::Result<PaginatedPrefixes> {
        let env = ctx.data::<crate::Envelope>()?;

        let (starts_with, r#in) = match filter.and_then(|f| f.prefix) {
            Some(prefix) => prefix.into_parts("filter.prefix")?,
            None => (None, None),
        };

        connection::query(after, None, first, None, |after, _, first, _| async move {
            let snapshot = env.snapshot();
            let subject = env.subject()?;

            let min_bits = by
                .map(|by| {
                    by.capability_bundles
                        .iter()
                        .fold(by.min_legacy_tier.bits(), |bits, bundle| {
                            bits | bundle.bits()
                        })
                })
                .unwrap_or_default();
            let under = starts_with.as_deref().unwrap_or_default();

            let reachable = snapshot.user_reachable_prefixes(subject);
            // Cursor pagination: BTreeMap::range jumps directly to the
            // first key strictly greater than the previous page's last
            // prefix (or to `startsWith`, if later), rather than iterating
            // from the start and filtering past it. Keys under a prefix
            // are contiguous, so iteration ends with the subtree.
            let start = match after.as_deref() {
                Some(after) if after >= under => std::ops::Bound::Excluded(after),
                _ => std::ops::Bound::Included(under),
            };
            let all_roles: Vec<PrefixRef> = reachable
                .range::<str, _>((start, std::ops::Bound::Unbounded))
                .take_while(|(prefix, _)| prefix.starts_with(under))
                .filter(|(prefix, _)| {
                    r#in.as_ref()
                        .is_none_or(|exact| exact.iter().any(|e| e == *prefix))
                })
                .filter(|(_, bits)| bits.is_superset(min_bits))
                .map(|(prefix, bits)| PrefixRef {
                    prefix: models::Prefix::new(*prefix),
                    bits: *bits,
                })
                .collect();

            let take = first.unwrap_or(all_roles.len());
            let has_next = first.is_some_and(|limit| all_roles.len() > limit);

            let edges = all_roles
                .into_iter()
                .take(take)
                .map(|prefix| {
                    let cursor = prefix.prefix.to_string();
                    connection::Edge::new(cursor, prefix)
                })
                .collect();

            let mut conn = connection::Connection::new(false, has_next);
            conn.edges = edges;
            async_graphql::Result::<PaginatedPrefixes>::Ok(conn)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use crate::test_server;

    #[tokio::test]
    async fn test_prefix_capability_bundles() {
        let bits = models::authz::CapabilityBundle::Editor.bits()
            & models::authz::CapabilityBundle::Viewer.bits();
        let schema = async_graphql::Schema::build(
            super::PrefixRef {
                prefix: models::Prefix::new("acmeCo/"),
                bits,
            },
            async_graphql::EmptyMutation,
            async_graphql::EmptySubscription,
        )
        .finish();
        let response = schema
            .execute("{ capabilities capabilityBits userCapability }")
            .await;

        insta::assert_json_snapshot!(response, @r#"
        {
          "data": {
            "capabilities": [
              "CatalogRead"
            ],
            "capabilityBits": [
              "CatalogRead",
              "JournalRead"
            ],
            "userCapability": "none"
          }
        }
        "#);
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_await_snapshot_awaits_a_newer_snapshot(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        // The first Snapshot is empty, as if taken before Alice's grants.
        let snapshot = test_server::snapshot(pool.clone(), true).await;
        let server = test_server::TestServer::start(pool, snapshot).await;
        let token = server.make_access_token(uuid::Uuid::from_bytes([0x11; 16]), None);
        let now = tokens::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);

        let mut outcomes = Vec::new();
        for path in [
            "/api/graphql".to_string(),
            format!("/api/graphql?started={now}"),
            format!("/api/graphql?started={now}&awaitSnapshot=true"),
            // A fast client clock must not outrun every Snapshot.
            "/api/graphql?started=2100-01-01T00:00:00Z&awaitSnapshot=true".to_string(),
        ] {
            let response: serde_json::Value = reqwest::Client::new()
                .post(server.base_url().join(&path).unwrap())
                .bearer_auth(&token)
                .json(&serde_json::json!({
                    "query": r#"{ prefixes(filter: { prefix: { in: ["aliceCo/"] } }) { edges { node { prefix } } } }"#,
                }))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            outcomes.push(response["data"]["prefixes"]["edges"].to_string());
        }

        insta::assert_debug_snapshot!(outcomes, @r#"
        [
            "[]",
            "[]",
            "[{\"node\":{\"prefix\":\"aliceCo/\"}}]",
            "[{\"node\":{\"prefix\":\"aliceCo/\"}}]",
        ]
        "#);
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn test_await_snapshot_accepts_a_snapshot_taken_at_started(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let taken = tokens::now();
        let snapshot = crate::Snapshot::build_fixture(Some(taken));
        let server =
            test_server::TestServer::start(pool, tokens::fixed(Ok(snapshot)).ready_owned().await)
                .await;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();

        let mut outcomes = Vec::new();
        for started in [taken, taken + chrono::TimeDelta::milliseconds(1)] {
            let started = started.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
            let path = format!("/api/graphql?started={started}&awaitSnapshot=true");
            let response = client
                .post(server.base_url().join(&path).unwrap())
                .json(&serde_json::json!({"query": "{ __typename }"}))
                .send()
                .await
                .unwrap();
            outcomes.push(response.status().as_u16());
        }
        insta::assert_compact_debug_snapshot!(outcomes, @"[200, 307]");
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_graphql_prefixes(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let server = test_server::TestServer::start(
            pool.clone(),
            // Use an immediate Snapshot. Prefixes doesn't use Envelope::authorization_outcome
            // and won't trigger an authorization retry.
            test_server::snapshot(pool, false).await,
        )
        .await;

        let token = server.make_access_token(uuid::Uuid::from_bytes([0x11; 16]), None);

        let response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    query {
                        prefixes(by: { capabilityBundles: [Writer] }) {
                            edges {
                                node {
                                    prefix
                                }
                            }
                        }
                    }
                "#
                }),
                Some(&token),
            )
            .await;

        insta::assert_json_snapshot!(response,
          @r#"
        {
          "data": {
            "prefixes": {
              "edges": [
                {
                  "node": {
                    "prefix": "aliceCo/"
                  }
                },
                {
                  "node": {
                    "prefix": "aliceCo/data/"
                  }
                }
              ]
            }
          }
        }
        "#);

        // `exact` returns only the listed prefixes the user can reach.
        // `paged` resumes after a cursor and stops at the end of the
        // `aliceCo/` subtree, before `ops/dp/public/`. `subtree` skips the
        // `aliceCo/` rows that sort before its subtree and includes the
        // prefix itself.
        let response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    query {
                        exact: prefixes(by: { capabilityBundles: [Viewer] }, filter: { prefix: { in: ["aliceCo/data/", "bobCo/"] } }) {
                            edges { node { prefix } }
                        }
                        paged: prefixes(by: { capabilityBundles: [Viewer] }, filter: { prefix: { startsWith: "aliceCo/" } }, after: "aliceCo/") {
                            edges { node { prefix } }
                        }
                        subtree: prefixes(by: { capabilityBundles: [Viewer] }, filter: { prefix: { startsWith: "ops/dp/public/" } }) {
                            edges { node { prefix } }
                        }
                    }
                "#
                }),
                Some(&token),
            )
            .await;

        insta::assert_json_snapshot!(response, @r#"
        {
          "data": {
            "exact": {
              "edges": [
                {
                  "node": {
                    "prefix": "aliceCo/data/"
                  }
                }
              ]
            },
            "paged": {
              "edges": [
                {
                  "node": {
                    "prefix": "aliceCo/data/"
                  }
                }
              ]
            },
            "subtree": {
              "edges": [
                {
                  "node": {
                    "prefix": "ops/dp/public/"
                  }
                }
              ]
            }
          }
        }
        "#);

        // Again, but omit the authorization token with this request.
        let response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    query {
                        prefixes(by: { capabilityBundles: [Viewer] }) {
                            edges {
                                node {
                                    prefix
                                }
                            }
                        }
                    }
                "#
                }),
                None,
            )
            .await;

        insta::assert_json_snapshot!(response,
          @r#"
        {
          "data": null,
          "errors": [
            {
              "locations": [
                {
                  "column": 25,
                  "line": 3
                }
              ],
              "message": "code: 'The request does not have valid authentication credentials', message: \"This is an authenticated API but the request is missing a required Authorization: Bearer token\"",
              "path": [
                "prefixes"
              ]
            }
          ]
        }
        "#);
    }
}
