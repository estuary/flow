//! The `catalogStats` and `liveSpecsByStat` queries. Both read rolled-up catalog
//! stats out of BigTable.

mod by_stat;
mod types;

use anyhow::Context;
use async_graphql::connection;
use base64::Engine as _;

pub use types::CatalogStatsGrain;

/// The query returns a Relay connection so that pagination can be added later
/// without a breaking schema change. It is not paginated today: every call
/// returns one complete page, and `first` / `after` arguments are deliberately
/// absent rather than accepted and ignored.
pub type PaginatedCatalogStats = connection::Connection<
    String,
    types::CatalogStats,
    connection::EmptyFields,
    connection::EmptyFields,
    connection::DefaultConnectionName,
    connection::DefaultEdgeName,
    connection::DisableNodesField,
>;

/// Upper bound on buckets returned by one query. Exceeding it is an error
/// rather than a truncation, because a silently short result makes a usage
/// total quietly wrong with nothing in the response to say so.
const MAX_BUCKETS: usize = 10_000;
/// Consecutive transient read failures tolerated before giving up. The client
/// already applies its own backoff, so a few attempts add little latency to a
/// request someone is waiting on; past that, retrying the whole query is the
/// better trade.
const MAX_ATTEMPTS: usize = 3;
/// The maximum duration a request can remain inflight before it is timed out
/// by the resolver.
const REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

#[derive(Debug, Default)]
pub struct CatalogStatsQuery;

#[derive(Debug, Clone, async_graphql::InputObject)]
pub struct CatalogStatsBy {
    /// Exact catalog names. A prefix rollup is addressed by its own
    /// trailing-slash name, such as `acmeCo/`. A minimum of 1 name is
    /// required. A maximum of 100 names are supported.
    #[graphql(validator(min_items = 1, max_items = 100))]
    pub names: Vec<String>,
    /// Time grain to retrieve aggregates stats for.
    pub grain: CatalogStatsGrain,
    /// Inclusive lower bound, which must fall on a `grain` boundary.
    pub start: chrono::DateTime<chrono::Utc>,
    /// Exclusive upper bound, which must fall on a `grain` boundary.
    pub end: chrono::DateTime<chrono::Utc>,
}

#[async_graphql::Object]
impl CatalogStatsQuery {
    /// Returns stored reporting buckets for the given catalog names, at the
    /// given grain, over the half-open window `[start, end)`.
    async fn catalog_stats(
        &self,
        ctx: &async_graphql::Context<'_>,
        by: CatalogStatsBy,
    ) -> async_graphql::Result<PaginatedCatalogStats> {
        let env = ctx.data::<crate::Envelope>()?;
        let CatalogStatsBy {
            mut names,
            grain,
            start,
            end,
        } = by;

        // Duplicates would build overlapping row ranges and count twice
        // against the bucket cap.
        names.sort();
        names.dedup();

        // Authorize before validating anything else, so that error messages
        // cannot be used to probe for names the caller cannot see.
        super::verify_authorization(
            env,
            names.iter().map(String::as_str),
            models::authz::CapabilityBit::CatalogRead,
        )
        .await?;

        () = types::validate_range(grain, start, end)?;

        let client = client(ctx)?;
        let names: Vec<&str> = names.iter().map(String::as_str).collect();

        // Fetch the stats as a stream, collecting them into a vector of buckets.
        // An error is raised (closing the stream) if the number of buckets exceeds the maximum,
        // in order to limit response sizes.
        let stream = client.fetch_range_for_names(&names, grain.into(), start..end);
        let fut = types::collect_buckets(stream, grain, MAX_BUCKETS, MAX_ATTEMPTS);
        let buckets = tokio::time::timeout(REQUEST_TIMEOUT, fut)
            .await
            .context("timed out fetching catalog stats")??;

        // For now, only a single page of stats is ever returned. Cursor-based pagination
        // can be added if required in the future.
        let mut conn = PaginatedCatalogStats::new(false, false);
        conn.edges = buckets
            .into_iter()
            .map(|bucket| connection::Edge::new(cursor_of(&bucket), bucket))
            .collect();

        Ok(conn)
    }

    /// Returns the names of live specs that the caller can read, ordered by
    /// `stat` summed over the half-open window `[start, end)`.
    ///
    /// A live spec without stats in the window sorts as zero, and equal totals
    /// sort by name. Every match is returned, so that a client can page through
    /// one consistent order. The query fails if more than 5,000 live specs match.
    async fn live_specs_by_stat(
        &self,
        ctx: &async_graphql::Context<'_>,
        catalog_type: models::CatalogType,
        #[graphql(
            desc = "Case-insensitive text to find in the catalog name, or in the connector \
                    title of a capture or materialization. `%` and `_` are wildcards."
        )]
        search: Option<String>,
        stat: types::CatalogStat,
        #[graphql(default = true)] descending: bool,
        #[graphql(desc = "Time grain of the stats to sum.")] grain: CatalogStatsGrain,
        #[graphql(desc = "Inclusive lower bound, which must fall on a `grain` boundary.")]
        start: chrono::DateTime<chrono::Utc>,
        #[graphql(desc = "Exclusive upper bound, which must fall on a `grain` boundary.")]
        end: chrono::DateTime<chrono::Utc>,
    ) -> async_graphql::Result<Vec<models::Name>> {
        let env = ctx.data::<crate::Envelope>()?;
        () = types::validate_range(grain, start, end)?;
        let client = client(ctx)?;

        let prefixes = super::authorized_prefixes::authorized_prefixes(
            env.snapshot(),
            env.subject()?,
            models::authz::CapabilityBit::CatalogRead,
            None,
        );
        let names = by_stat::fetch_names(
            &env.pg_pool,
            &prefixes,
            catalog_type,
            search.as_deref(),
            by_stat::MAX_LIVE_SPECS + 1,
        )
        .await?;

        if names.len() > by_stat::MAX_LIVE_SPECS {
            return Err(async_graphql::Error::new(format!(
                "more than {} match; narrow the search",
                by_stat::MAX_LIVE_SPECS
            )));
        }

        let totals = by_stat::read_totals(&client, &names, grain.into(), start..end, stat);
        let totals = tokio::time::timeout(REQUEST_TIMEOUT, totals)
            .await
            .context("timed out fetching catalog stats")??;

        Ok(by_stat::order_names(names, &totals, descending)
            .into_iter()
            .map(models::Name::new)
            .collect())
    }
}

/// Encodes the `(name, ts)` pair that BigTable sorts rows by.
///
/// Clients treat a cursor as opaque, so this is base64 rather than something
/// readable. Encoding the sort key means a future paginated implementation can
/// decode a cursor straight into a row key and resume from it, instead of
/// having to change the cursor format and break in-flight clients. `\0`
/// separates the two parts because a catalog name cannot contain one.
fn cursor_of(bucket: &types::CatalogStats) -> String {
    let key = format!("{}\0{}", bucket.catalog_name, bucket.timestamp.to_rfc3339());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key)
}

/// The client is absent when the deployment has no BigTable configured.
fn client(
    ctx: &async_graphql::Context<'_>,
) -> async_graphql::Result<std::sync::Arc<catalog_stats::Client>> {
    ctx.data::<std::sync::Arc<catalog_stats::Client>>()
        .cloned()
        .map_err(|_| async_graphql::Error::new("catalog stats are not configured"))
}

#[cfg(test)]
mod tests {
    use crate::test_server;
    use chrono::TimeZone as _;

    fn ts(hour: u32) -> chrono::DateTime<chrono::Utc> {
        chrono::Utc
            .with_ymd_and_hms(2026, 5, 5, hour, 0, 0)
            .unwrap()
    }

    fn docs_and_bytes(docs: u64, bytes: u64) -> ops::stats::DocsAndBytes {
        ops::stats::DocsAndBytes {
            docs_total: docs,
            bytes_total: bytes,
        }
    }

    fn stats(
        name: String,
        at: chrono::DateTime<chrono::Utc>,
        task_stats: ops::catalog_stats::TaskStats,
    ) -> ops::catalog_stats::CatalogStats {
        ops::catalog_stats::CatalogStats {
            meta: ops::Meta {
                uuid: "00000000-0000-0000-0000-000000000000".to_string(),
            },
            catalog_name: name,
            ts: at,
            stats_summary: ops::catalog_stats::StatsSummary {
                written_by_me: docs_and_bytes(2, 200),
                usage_seconds: 60,
                ..Default::default()
            },
            task_stats,
        }
    }

    /// Seeds a rollup row and a task row, under a prefix that is both unique to
    /// this test and covered by Alice's `aliceCo/` grant. The emulator is
    /// shared and never truncated, so the prefix is cleared first.
    async fn seed(client: &catalog_stats::Client, prefix: &str) {
        catalog_stats::test_util::delete_rows_with_prefix(client, prefix)
            .await
            .unwrap();

        let mut capture = std::collections::BTreeMap::new();
        capture.insert(
            format!("{prefix}data/events"),
            ops::stats::CaptureBinding {
                right: Some(docs_and_bytes(2, 200)),
                out: Some(docs_and_bytes(2, 180)),
                last_published_at: None,
            },
        );

        let rows = vec![
            (
                catalog_stats::Grain::Hourly,
                stats(prefix.to_string(), ts(18), Default::default()),
            ),
            (
                catalog_stats::Grain::Hourly,
                stats(
                    format!("{prefix}in/capture-events"),
                    ts(18),
                    ops::catalog_stats::TaskStats {
                        capture,
                        ..Default::default()
                    },
                ),
            ),
            // A later bucket, to show the window bounds are applied.
            (
                catalog_stats::Grain::Hourly,
                stats(prefix.to_string(), ts(20), Default::default()),
            ),
        ];
        catalog_stats::test_util::seed_rows(client, &rows)
            .await
            .unwrap();
    }

    const QUERY: &str = r#"
        query ($names: [String!]!, $start: DateTime!, $end: DateTime!) {
            catalogStats(by: { names: $names, grain: HOURLY, start: $start, end: $end }) {
                pageInfo { hasNextPage hasPreviousPage }
                edges {
                    cursor
                    node {
                        catalogName
                        grain
                        timestamp
                        statsSummary { writtenByMe { docsTotal bytesTotal } usageSeconds }
                        taskStats {
                            capture { collection right { docsTotal } out { docsTotal } }
                            materialize { collection }
                            derive { transforms { transform } }
                        }
                    }
                }
            }
        }
    "#;

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_graphql_catalog_stats(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let client =
            std::sync::Arc::new(catalog_stats::test_util::connect_emulator("estuary-local").await);
        let prefix = "aliceCo/ctest-catalog-stats/";
        seed(&client, prefix).await;

        let server = test_server::TestServer::start_with(
            pool.clone(),
            // The resolver goes through Envelope::authorization_outcome, so
            // gate the Snapshot to exercise the refresh-and-retry path.
            test_server::snapshot(pool, true).await,
            test_server::Options {
                catalog_stats: Some(client),
                ..Default::default()
            },
        )
        .await;
        let token = server.make_access_token(uuid::Uuid::from_bytes([0x11; 16]), None);

        // The rollup row and the task row, bounded to exclude the 20:00 bucket.
        let response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": QUERY,
                    "variables": {
                        "names": [prefix, format!("{prefix}in/capture-events")],
                        "start": "2026-05-05T18:00:00Z",
                        "end": "2026-05-05T19:00:00Z",
                    },
                }),
                Some(&token),
            )
            .await;
        insta::assert_json_snapshot!("buckets", response);

        // A name Alice holds no grant on fails the whole query.
        let response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": QUERY,
                    "variables": {
                        "names": ["bobCo/nope"],
                        "start": "2026-05-05T18:00:00Z",
                        "end": "2026-05-05T19:00:00Z",
                    },
                }),
                Some(&token),
            )
            .await;
        insta::assert_json_snapshot!("unauthorized", response);

        // A start that is not on an hourly boundary would silently drop the
        // bucket it falls inside.
        let response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": QUERY,
                    "variables": {
                        "names": [prefix],
                        "start": "2026-05-05T18:30:00Z",
                        "end": "2026-05-05T19:00:00Z",
                    },
                }),
                Some(&token),
            )
            .await;
        insta::assert_json_snapshot!("misaligned", response);
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_graphql_catalog_stats_unconfigured(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        // A server with no BigTable client, as in a deployment that has none.
        let server =
            test_server::TestServer::start(pool.clone(), test_server::snapshot(pool, true).await)
                .await;
        let token = server.make_access_token(uuid::Uuid::from_bytes([0x11; 16]), None);

        let response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": QUERY,
                    "variables": {
                        "names": ["aliceCo/anything"],
                        "start": "2026-05-05T18:00:00Z",
                        "end": "2026-05-05T19:00:00Z",
                    },
                }),
                Some(&token),
            )
            .await;
        insta::assert_json_snapshot!("unconfigured", response);
    }

    /// Inserts live specs given as `(name, type, connector image)`.
    async fn insert_live_specs(pool: &sqlx::PgPool, specs: &[(&str, &str, &str)]) {
        sqlx::query(
            r#"
            insert into live_specs
                (id, controller_task_id, catalog_name, spec_type, connector_image_name,
                 spec, last_pub_id, last_build_id)
            select id, id, name, type::catalog_spec_type, image,
                '{}', '00:00:00:00:00:00:00:00', '00:00:00:00:00:00:00:00'
            from (
                select *, internal.create_task(id, 1::smallint, '00:00:00:00:00:00:00:00'::flowid)
                from (
                    select internal.id_generator() as id, name, type, image
                    from unnest($1::text[], $2::text[], $3::text[]) as t(name, type, image)
                ) as specs
            ) as tasks
            "#,
        )
        .bind(specs.iter().map(|s| s.0).collect::<Vec<_>>())
        .bind(specs.iter().map(|s| s.1).collect::<Vec<_>>())
        .bind(specs.iter().map(|s| s.2).collect::<Vec<_>>())
        .execute(pool)
        .await
        .unwrap();
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(
            path = "../../../../fixtures",
            scripts("data_planes", "alice", "connectors")
        )
    )]
    async fn test_graphql_live_specs_by_stat(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let client =
            std::sync::Arc::new(catalog_stats::test_util::connect_emulator("estuary-local").await);
        let prefix = "aliceCo/by-stat/";
        catalog_stats::test_util::delete_rows_with_prefix(&client, prefix)
            .await
            .unwrap();

        insert_live_specs(
            &pool,
            &[
                ("aliceCo/by-stat/burst", "capture", "source/test"),
                ("aliceCo/by-stat/steady", "capture", ""),
                ("aliceCo/by-stat/idle-b", "capture", ""),
                ("aliceCo/by-stat/idle-a", "capture", ""),
                ("aliceCo/by-stat/events", "collection", "source/test"),
                ("aliceCo/by-stat/deleted", "capture", ""),
                ("bobCo/by-stat/private", "capture", ""),
            ],
        )
        .await;
        sqlx::query(
            "update live_specs set spec = null where catalog_name = 'aliceCo/by-stat/deleted'",
        )
        .execute(&pool)
        .await
        .unwrap();

        // `steady` writes the most bytes over the window. `burst` writes the most
        // in one hour of it, and more again after it ends.
        let written = |name: &str, hour: u32, docs: u64, bytes: u64| {
            let mut row = stats(format!("{prefix}{name}"), ts(hour), Default::default());
            row.stats_summary.written_by_me = docs_and_bytes(docs, bytes);
            (catalog_stats::Grain::Hourly, row)
        };
        catalog_stats::test_util::seed_rows(
            &client,
            &[
                written("burst", 18, 9, 500),
                written("burst", 20, 9, 5_000),
                written("steady", 18, 1, 300),
                written("steady", 19, 1, 300),
            ],
        )
        .await
        .unwrap();

        let server = test_server::TestServer::start_with(
            pool.clone(),
            test_server::snapshot(pool.clone(), false).await,
            test_server::Options {
                catalog_stats: Some(client),
                ..Default::default()
            },
        )
        .await;
        let token = server.make_access_token(uuid::Uuid::from_bytes([0x11; 16]), None);

        let query = async |catalog_type: &str, search: &str, stat: &str, descending: bool| {
            let response: serde_json::Value = server
                .graphql(
                    &serde_json::json!({
                        "query": r#"
                            query ($type: CatalogType!, $search: String, $stat: CatalogStat!, $descending: Boolean!) {
                                liveSpecsByStat(
                                    catalogType: $type, search: $search, stat: $stat, descending: $descending,
                                    grain: HOURLY, start: "2026-05-05T18:00:00Z", end: "2026-05-05T20:00:00Z"
                                )
                            }
                        "#,
                        "variables": {
                            "type": catalog_type,
                            "search": search,
                            "stat": stat,
                            "descending": descending,
                        },
                    }),
                    Some(&token),
                )
                .await;
            response
        };

        insta::assert_json_snapshot!(
            "by_stat",
            serde_json::json!({
                "bytes, largest first": query("capture", "by-stat", "BYTES_WRITTEN_BY_ME", true).await,
                "bytes, smallest first": query("capture", "by-stat", "BYTES_WRITTEN_BY_ME", false).await,
                "docs, largest first": query("capture", "by-stat", "DOCS_WRITTEN_BY_ME", true).await,
                "another tenant's": query("capture", "private", "BYTES_WRITTEN_BY_ME", true).await,
                "connector title, of a capture": query("capture", "TEST", "BYTES_WRITTEN_BY_ME", true).await,
                "connector title, of a collection": query("collection", "TEST", "BYTES_WRITTEN_TO_ME", true).await,
            })
        );

        let many: Vec<_> = (0..=super::by_stat::MAX_LIVE_SPECS)
            .map(|i| format!("aliceCo/many/{i}"))
            .collect();
        let many: Vec<_> = many
            .iter()
            .map(|name| (name.as_str(), "materialization", ""))
            .collect();
        insert_live_specs(&pool, &many).await;

        insta::assert_json_snapshot!(
            "by_stat_too_many",
            query("materialization", "many", "BYTES_READ_BY_ME", true).await
        );
    }
}
