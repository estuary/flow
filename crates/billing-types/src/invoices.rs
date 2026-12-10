mod preview;
pub use preview::{InvoiceDay, InvoiceProjection, Preview};

use anyhow::Context;
use futures::{StreamExt, TryStreamExt};
use std::collections::{BTreeMap, BTreeSet};

// `catalog_stats::collect_stats` gives each read a fixed timeout, which one
// read of every tenant can exceed.
const STATS_READ_TENANTS: usize = 500;

/// Invoices written by `freeze`.
#[derive(Debug, Default, PartialEq)]
pub struct Frozen {
    /// Number of tenants that had no frozen invoice for the month.
    pub inserted: u64,
    /// Tenant, prior subtotal, and new subtotal of each replaced invoice.
    pub replaced: Vec<(String, i64, i64)>,
}

/// Recalculate and freeze one month's invoices in batches.
/// The month must have ended.
/// Without `tenants`, every tenant is frozen, and existing frozen invoices
/// and their Stripe invoice IDs are retained.
/// With `tenants`, only those tenants are frozen. Their existing frozen invoices
/// are replaced, and their Stripe invoice IDs are retained.
/// All writes commit together; a failed read, calculation, or write rolls back
/// earlier batches.
pub async fn freeze(
    pool: &sqlx::PgPool,
    stats: &catalog_stats::Client,
    year: i32,
    month: chrono::Month,
    tenants: Option<&[String]>,
) -> anyhow::Result<Frozen> {
    let period = crate::calculate::month_range(year, month)?;
    // Later runs retain frozen invoices, so a month frozen early would keep
    // its partial usage.
    anyhow::ensure!(
        period.end <= chrono::Utc::now().date_naive(),
        "{year}-{:02} can't be frozen before it ends",
        month.number_from_month()
    );
    let billed_month = period.start.and_hms_opt(0, 0, 0).unwrap().and_utc();
    let inputs = load_inputs(pool, billed_month, tenants).await?;
    let batches = invoice_batches(stats, &inputs, year, month, period);
    futures::pin_mut!(batches);

    let mut frozen = Frozen::default();
    let Some(first) = batches.try_next().await? else {
        return Ok(frozen);
    };
    let mut tx = pool.begin().await.context("starting invoice freeze")?;
    let mut next = Some(first);
    while let Some(invoices) = next {
        if tenants.is_some() {
            replace_batch(&mut tx, billed_month, invoices, &mut frozen).await?;
        } else {
            frozen.inserted += insert_batch(&mut tx, billed_month, invoices).await?;
        }
        next = batches.try_next().await?;
    }
    tx.commit().await.context("committing invoice freeze")?;
    Ok(frozen)
}

/// Calculate invoices for the given tenants, or every tenant when
/// `tenants` is `None`. A tenant is invoiced from the month it was created,
/// and naming a tenant created after the month is an error.
/// An empty selection returns no invoices.
/// Results are ordered by tenant.
/// Billing terms and adjustments share a PostgreSQL snapshot, taken before fetching usage.
pub async fn generate(
    pool: &sqlx::PgPool,
    stats: &catalog_stats::Client,
    year: i32,
    month: chrono::Month,
    tenants: Option<&[String]>,
) -> anyhow::Result<Vec<crate::Invoice>> {
    let period = crate::calculate::month_range(year, month)?;
    let billed_month = period.start.and_hms_opt(0, 0, 0).unwrap().and_utc();
    let inputs = load_inputs(pool, billed_month, tenants).await?;
    invoice_batches(stats, &inputs, year, month, period)
        .try_concat()
        .await
}

async fn insert_batch(
    txn: &mut sqlx::PgConnection,
    billed_month: chrono::DateTime<chrono::Utc>,
    invoices: Vec<crate::Invoice>,
) -> anyhow::Result<u64> {
    let (tenants, reports): (Vec<_>, Vec<_>) = invoices
        .iter()
        .map(|invoice| (invoice.billed_prefix.as_str(), sqlx::types::Json(invoice)))
        .unzip();
    Ok(sqlx::query!(
        "INSERT INTO internal.billing_historicals (tenant, billed_month, report) \
         SELECT tenant::public.catalog_tenant, $3, report \
         FROM unnest($1::text[], $2::jsonb[]) AS invoices(tenant, report) \
         ON CONFLICT (tenant, billed_month) DO NOTHING",
        &tenants as &[&str],
        &reports as &[sqlx::types::Json<&crate::Invoice>],
        billed_month,
    )
    .execute(txn)
    .await
    .context("freezing invoice batch")?
    .rows_affected())
}

async fn replace_batch(
    txn: &mut sqlx::PgConnection,
    billed_month: chrono::DateTime<chrono::Utc>,
    invoices: Vec<crate::Invoice>,
    frozen: &mut Frozen,
) -> anyhow::Result<()> {
    let (tenants, reports): (Vec<_>, Vec<_>) = invoices
        .iter()
        .map(|invoice| (invoice.billed_prefix.as_str(), sqlx::types::Json(invoice)))
        .unzip();
    // Sub-statements of a `WITH` share one snapshot, so `prior` reads reports
    // from before the upsert. SQL-frozen months can have a null subtotal,
    // which `internal.invoices_ext` bills as 0.
    let rows = sqlx::query!(
        r#"WITH prior AS (
             SELECT tenant, COALESCE((report->>'subtotal')::bigint, 0) AS subtotal
             FROM internal.billing_historicals
             WHERE billed_month = $3 AND tenant::text = ANY($1)
           ), upserted AS (
             INSERT INTO internal.billing_historicals (tenant, billed_month, report)
             SELECT tenant::public.catalog_tenant, $3, report
             FROM unnest($1::text[], $2::jsonb[]) AS invoices(tenant, report)
             ON CONFLICT (tenant, billed_month) DO UPDATE SET report = excluded.report
             RETURNING tenant, (report->>'subtotal')::bigint AS subtotal
           )
           SELECT upserted.tenant::text AS "tenant!", prior.subtotal AS "prior_subtotal?", upserted.subtotal AS "subtotal!"
           FROM upserted LEFT JOIN prior ON prior.tenant = upserted.tenant
           ORDER BY upserted.tenant"#,
        &tenants as &[&str],
        &reports as &[sqlx::types::Json<&crate::Invoice>],
        billed_month,
    )
    .fetch_all(txn)
    .await
    .context("replacing frozen invoice batch")?;
    for row in rows {
        match row.prior_subtotal {
            Some(prior) => frozen.replaced.push((row.tenant, prior, row.subtotal)),
            None => frozen.inserted += 1,
        }
    }
    Ok(())
}

struct BillingInputs {
    terms: Vec<crate::BillingTerms>,
    adjustments: BTreeMap<String, Vec<crate::Adjustment>>,
}

async fn load_inputs(
    pool: &sqlx::PgPool,
    billed_month: chrono::DateTime<chrono::Utc>,
    tenants: Option<&[String]>,
) -> anyhow::Result<BillingInputs> {
    let mut tx = pool
        .begin()
        .await
        .context("starting billing input transaction")?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    let terms = sqlx::query_as!(
        crate::BillingTerms,
        r#"SELECT tenant::text AS "tenant!", plan_kind AS "plan_kind: crate::PlanKind", data_tiers, usage_tiers, recurring_usd_cents, trial_start
           FROM public.tenants
           WHERE created_at < $2::timestamptz + interval '1 month' AND ($1::text[] IS NULL OR tenant::text = ANY($1))
           ORDER BY tenant::text"#,
        tenants,
        billed_month,
    )
    .fetch_all(&mut *tx)
    .await
    .context("reading tenant billing terms")?;
    if let Some(names) = tenants {
        let found: BTreeSet<&str> = terms.iter().map(|t| t.tenant.as_str()).collect();
        let missing: BTreeSet<&str> = names
            .iter()
            .map(String::as_str)
            .filter(|n| !found.contains(n))
            .collect();
        anyhow::ensure!(
            missing.is_empty(),
            "unknown tenants, or tenants created after the billed month: {}",
            missing.into_iter().collect::<Vec<_>>().join(", ")
        );
    }
    let adjustment_rows = sqlx::query!(
        r#"SELECT tenant::text AS "tenant!", detail, usd_cents FROM internal.billing_adjustments
           WHERE billed_month = $1 AND ($2::text[] IS NULL OR tenant::text = ANY($2))
           ORDER BY tenant::text, id"#,
        billed_month,
        tenants,
    )
    .fetch_all(&mut *tx)
    .await
    .context("reading billing adjustments")?;
    let adjustments = adjustment_rows.into_iter().fold(
        BTreeMap::<String, Vec<crate::Adjustment>>::new(),
        |mut adjustments, row| {
            adjustments
                .entry(row.tenant)
                .or_default()
                .push(crate::Adjustment {
                    detail: row.detail,
                    usd_cents: row.usd_cents,
                });
            adjustments
        },
    );
    tx.rollback()
        .await
        .context("finishing billing input transaction")?;

    Ok(BillingInputs { terms, adjustments })
}

fn invoice_batches<'a>(
    stats: &'a catalog_stats::Client,
    inputs: &'a BillingInputs,
    year: i32,
    month: chrono::Month,
    period: std::ops::Range<chrono::NaiveDate>,
) -> impl futures::Stream<Item = anyhow::Result<Vec<crate::Invoice>>> + 'a {
    let start_ts = period.start.and_hms_opt(0, 0, 0).unwrap().and_utc();
    let end_ts = period.end.and_hms_opt(0, 0, 0).unwrap().and_utc();
    futures::stream::iter(inputs.terms.chunks(STATS_READ_TENANTS)).then(move |terms| async move {
        let names: Vec<_> = terms.iter().map(|t| t.tenant.as_str()).collect();
        let daily = read_daily_usage(stats, &names, start_ts..end_ts).await?;
        terms
            .iter()
            .map(|tenant| {
                crate::calculate(
                    year,
                    month,
                    tenant,
                    daily
                        .get(&tenant.tenant)
                        .map(Vec::as_slice)
                        .unwrap_or_default(),
                    inputs
                        .adjustments
                        .get(&tenant.tenant)
                        .map(Vec::as_slice)
                        .unwrap_or_default(),
                )
                .with_context(|| format!("calculating invoice for {}", tenant.tenant))
            })
            .collect()
    })
}

async fn read_daily_usage(
    stats: &catalog_stats::Client,
    names: &[&str],
    range: std::ops::Range<chrono::DateTime<chrono::Utc>>,
) -> anyhow::Result<BTreeMap<String, Vec<crate::DailyUsage>>> {
    Ok(catalog_stats::collect_stats(stats.fetch_range_for_names(
        names,
        catalog_stats::Grain::Daily,
        range,
    ))
    .await
    .context("reading daily billing statistics")?
    .into_iter()
    .fold(BTreeMap::new(), |mut daily, row| {
        daily
            .entry(row.catalog_name)
            .or_default()
            .push(crate::DailyUsage {
                date: row.ts.date_naive(),
                bytes_read: row.stats_summary.read_by_me.bytes_total,
                bytes_written: row.stats_summary.written_by_me.bytes_total,
                usage_seconds: row.stats_summary.usage_seconds,
            });
        daily
    }))
}
