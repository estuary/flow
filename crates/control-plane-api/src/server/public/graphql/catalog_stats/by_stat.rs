//! Orders live specs, which are in Postgres, by their stats, which are in
//! BigTable.

use super::types;
use futures::{StreamExt, TryStreamExt};
use std::collections::HashMap;

/// Upper bound on the live specs ordered by one query. BigTable can't sort by
/// value, so the stats of every match must be read. This many takes a few
/// seconds on one busy BigTable node.
pub const MAX_LIVE_SPECS: usize = 5_000;
/// Names in one BigTable read. `catalog_stats::collect_stats` gives each read a
/// fixed timeout, which one read of every match could exceed.
const READ_NAMES: usize = 500;
/// BigTable reads in flight at once, for one query.
const CONCURRENT_READS: usize = 4;

/// Fetches the names of live specs of `catalog_type` under `prefixes` that match
/// `search`, up to `limit`. `prefixes` must not overlap.
pub async fn fetch_names(
    db: &sqlx::PgPool,
    prefixes: &[String],
    catalog_type: models::CatalogType,
    search: Option<&str>,
    limit: usize,
) -> sqlx::Result<Vec<String>> {
    // `offset 0` keeps `live_specs` a lookup by prefix. As a plain join, the
    // generic plan that Postgres adopts for a repeated statement scans the
    // specs of every tenant.
    sqlx::query_scalar!(
        r#"
        select ls.catalog_name as "name!: String"
        from unnest($1::text[]) as p(prefix)
        cross join lateral (
            select catalog_name, spec_type, connector_image_name
            from live_specs
            where catalog_name::text ^@ p.prefix and spec is not null
            offset 0
        ) ls
        left join connectors c on c.image_name = ls.connector_image_name
        where ls.spec_type = $2::catalog_spec_type
        and (
            $3::text is null
            or ls.catalog_name::text ilike '%' || $3 || '%'
            or (ls.spec_type != 'collection' and c.title->>'en-US' ilike '%' || $3 || '%')
        )
        limit $4
        "#,
        prefixes,
        catalog_type as models::CatalogType,
        search,
        limit as i64,
    )
    .fetch_all(db)
    .await
}

/// Reads `stat` of each name, summed over `range`. Names without stats in
/// `range` are absent.
pub async fn read_totals(
    client: &catalog_stats::Client,
    names: &[String],
    grain: catalog_stats::Grain,
    range: std::ops::Range<chrono::DateTime<chrono::Utc>>,
    stat: types::CatalogStat,
) -> anyhow::Result<HashMap<String, u64>> {
    let reads = names.chunks(READ_NAMES).map(|names| {
        let range = range.clone();
        async move {
            let names: Vec<&str> = names.iter().map(String::as_str).collect();
            // `collect_stats` holds every row. Per-binding detail is most of a
            // large task's row, and isn't needed here.
            let rows = client
                .fetch_range_for_names(&names, grain, range)
                .map(|row| {
                    row.map(|row| catalog_stats::CatalogStats {
                        task_stats: Default::default(),
                        ..row
                    })
                });
            let rows = catalog_stats::collect_stats(rows).await?;

            let mut totals = HashMap::new();
            for row in rows {
                *totals.entry(row.catalog_name).or_default() += stat.of(&row.stats_summary);
            }
            anyhow::Ok(totals)
        }
    });
    // Collected because a resolver's future can't hold the borrowing closure.
    let reads: Vec<_> = reads.collect();

    futures::stream::iter(reads)
        .buffer_unordered(CONCURRENT_READS)
        .try_concat()
        .await
}

/// Orders `names` by their `totals`, and then by name. A name without a total
/// sorts as zero.
pub fn order_names(
    mut names: Vec<String>,
    totals: &HashMap<String, u64>,
    descending: bool,
) -> Vec<String> {
    let total = |name: &String| totals.get(name).copied().unwrap_or_default();

    names.sort_by(|a, b| {
        let order = total(a).cmp(&total(b));
        let order = if descending { order.reverse() } else { order };
        order.then_with(|| a.cmp(b))
    });
    names
}
