use crate::billing::InvoiceType;
use anyhow::Context as _;
use billing_types::LineItem;
use chrono::{DateTime, Datelike as _, NaiveDate, Utc};
use serde::Deserialize as _;
use std::cmp::Reverse;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvoiceCursor {
    pub date_start: NaiveDate,
    pub date_end: NaiveDate,
    pub invoice_type: InvoiceType,
}

impl InvoiceCursor {
    pub fn from_row(row: &DbInvoiceRow) -> Self {
        Self {
            date_start: row.date_start,
            date_end: row.date_end,
            invoice_type: row.invoice_type,
        }
    }

    // Newest `date_end` first, then newest `date_start`, then final, manual,
    // and preview invoices.
    fn rank(&self) -> (Reverse<NaiveDate>, Reverse<NaiveDate>, u8) {
        let type_rank = match self.invoice_type {
            InvoiceType::Final => 0,
            InvoiceType::Manual => 1,
            InvoiceType::Preview => 2,
        };
        (Reverse(self.date_end), Reverse(self.date_start), type_rank)
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct InvoiceQuery {
    pub date_start_gt: Option<NaiveDate>,
    pub date_start_lt: Option<NaiveDate>,
    pub date_end_gt: Option<NaiveDate>,
    pub date_end_lt: Option<NaiveDate>,
    pub invoice_type_eq: Option<InvoiceType>,
}

impl InvoiceQuery {
    fn matches(&self, invoice: &InvoiceCursor) -> bool {
        self.date_start_gt
            .is_none_or(|date| invoice.date_start > date)
            && self
                .date_start_lt
                .is_none_or(|date| invoice.date_start < date)
            && self.date_end_gt.is_none_or(|date| invoice.date_end > date)
            && self.date_end_lt.is_none_or(|date| invoice.date_end < date)
            && self
                .invoice_type_eq
                .is_none_or(|invoice_type| invoice.invoice_type == invoice_type)
    }
}

#[derive(Debug, Clone)]
pub struct DbInvoiceRow {
    pub date_start: NaiveDate,
    pub date_end: NaiveDate,
    pub line_items: serde_json::Value,
    pub subtotal: i32,
    pub extra: serde_json::Value,
    pub invoice_type: InvoiceType,
    pub stripe_invoice_id: Option<String>,
    pub preview: Option<billing_types::invoices::Preview>,
}

/// Fetch a page of the tenant's invoices, newest first, and whether invoices
/// precede and follow it. `after` and `before` bound the page, then `first`
/// and `last` trim it.
/// Reports and usage are read only for invoices on the page. Previews read
/// usage through `stats`, so this returns an error if the page includes a
/// preview and `stats` is `None`.
pub async fn fetch_invoice_page(
    pool: &sqlx::PgPool,
    stats: Option<&catalog_stats::Client>,
    tenant: &str,
    query: &InvoiceQuery,
    after: Option<InvoiceCursor>,
    before: Option<InvoiceCursor>,
    first: Option<usize>,
    last: Option<usize>,
) -> anyhow::Result<(Vec<DbInvoiceRow>, bool, bool)> {
    // Read reports after paging the merged list of invoice dates and types.
    let frozen: BTreeMap<NaiveDate, DateTime<Utc>> = sqlx::query_scalar!(
        "SELECT billed_month FROM internal.billing_historicals WHERE tenant = $1",
        tenant,
    )
    .fetch_all(pool)
    .await
    .context("listing frozen invoices")?
    .into_iter()
    .map(|billed_month| (billed_month.date_naive(), billed_month))
    .collect();
    let mut manual: BTreeMap<(NaiveDate, NaiveDate), DbInvoiceRow> = sqlx::query!(
        "SELECT date_start, date_end, usd_cents, description, stripe_invoice_id
         FROM internal.manual_bills WHERE tenant = $1",
        tenant,
    )
    .fetch_all(pool)
    .await
    .context("reading manual bills")?
    .into_iter()
    .map(|bill| {
        let row = DbInvoiceRow {
            date_start: bill.date_start,
            date_end: bill.date_end,
            line_items: serde_json::json!([LineItem {
                description: Some(bill.description),
                count: 1,
                rate: bill.usd_cents.into(),
                subtotal: bill.usd_cents.into(),
            }]),
            subtotal: bill.usd_cents,
            extra: serde_json::Value::Null,
            invoice_type: InvoiceType::Manual,
            stripe_invoice_id: bill.stripe_invoice_id,
            preview: None,
        };
        ((bill.date_start, bill.date_end), row)
    })
    .collect();
    let created_at = sqlx::query_scalar!(
        "SELECT created_at FROM public.tenants WHERE tenant = $1",
        tenant,
    )
    .fetch_one(pool)
    .await
    .context("reading tenant creation date")?
    .date_naive();

    let monthly = |month: NaiveDate, invoice_type: InvoiceType| InvoiceCursor {
        date_start: month,
        date_end: month_end(month),
        invoice_type,
    };
    let now = Utc::now();
    let previews = preview_months(created_at, now.date_naive())
        .filter(|month| !frozen.contains_key(month))
        .map(|month| monthly(month, InvoiceType::Preview));

    let mut invoices: Vec<InvoiceCursor> = frozen
        .keys()
        .map(|month| monthly(*month, InvoiceType::Final))
        .chain(manual.values().map(InvoiceCursor::from_row))
        .chain(previews)
        .filter(|invoice| query.matches(invoice))
        .collect();
    invoices.sort_by_key(InvoiceCursor::rank);
    let (page, has_previous, has_next) = crate::paginate(
        invoices,
        InvoiceCursor::rank,
        after.as_ref().map(InvoiceCursor::rank),
        before.as_ref().map(InvoiceCursor::rank),
        first,
        last,
    );

    let frozen_on_page: Vec<DateTime<Utc>> = page
        .iter()
        .filter(|invoice| invoice.invoice_type == InvoiceType::Final)
        .map(|invoice| frozen[&invoice.date_start])
        .collect();
    let mut frozen_rows: BTreeMap<NaiveDate, DbInvoiceRow> = sqlx::query!(
        "SELECT billed_month, report, stripe_invoice_id
         FROM internal.billing_historicals
         WHERE tenant = $1 AND billed_month = ANY($2)",
        tenant,
        &frozen_on_page,
    )
    .fetch_all(pool)
    .await
    .context("reading frozen invoices")?
    .into_iter()
    .map(|frozen| -> anyhow::Result<(NaiveDate, DbInvoiceRow)> {
        let month = frozen.billed_month.date_naive();
        // Older frozen reports can have fractional counts. Reports for months
        // without usage can have null line items and subtotal.
        let line_items = match &frozen.report["line_items"] {
            serde_json::Value::Null => serde_json::json!([]),
            items => items.clone(),
        };
        let subtotal = Option::<i32>::deserialize(&frozen.report["subtotal"])
            .with_context(|| format!("reading the subtotal of the {month} invoice"))?
            .unwrap_or_default();
        let row = DbInvoiceRow {
            date_start: month,
            date_end: month_end(month),
            line_items,
            subtotal,
            extra: frozen.report,
            invoice_type: InvoiceType::Final,
            stripe_invoice_id: frozen.stripe_invoice_id,
            preview: None,
        };
        Ok((month, row))
    })
    .collect::<anyhow::Result<_>>()?;

    let mut rows = Vec::with_capacity(page.len());
    for invoice in page {
        let row = match invoice.invoice_type {
            InvoiceType::Final => frozen_rows.remove(&invoice.date_start),
            InvoiceType::Manual => manual.remove(&(invoice.date_start, invoice.date_end)),
            InvoiceType::Preview => {
                Some(preview(pool, stats, tenant, invoice.date_start, now).await?)
            }
        };
        rows.push(row.context("a frozen invoice was removed while reading the page")?);
    }

    Ok((rows, has_previous, has_next))
}

fn preview_months(created_at: NaiveDate, today: NaiveDate) -> impl Iterator<Item = NaiveDate> {
    // Preserve the start of preview history because estimates use current billing terms.
    let cutoff = NaiveDate::from_ymd_opt(2023, 8, 1).unwrap();
    std::iter::successors(created_at.max(cutoff).with_day(1), |month| {
        month.checked_add_months(chrono::Months::new(1))
    })
    .take_while(move |month| *month <= today)
}

fn month_end(month: NaiveDate) -> NaiveDate {
    month
        .checked_add_months(chrono::Months::new(1))
        .unwrap()
        .pred_opt()
        .unwrap()
}

/// Calculate the tenant's invoice for an unfrozen `month` from its usage so far.
async fn preview(
    pool: &sqlx::PgPool,
    stats: Option<&catalog_stats::Client>,
    tenant: &str,
    month: NaiveDate,
    now: DateTime<Utc>,
) -> anyhow::Result<DbInvoiceRow> {
    let preview = billing_types::invoices::Preview::load(
        pool,
        stats.context("catalog stats are not configured")?,
        tenant,
        month.year(),
        chrono::Month::try_from(month.month() as u8)?,
        now,
    )
    .await?;
    let invoice = preview.invoice()?;

    let extra = serde_json::to_value(&invoice)?;
    Ok(DbInvoiceRow {
        date_start: month,
        date_end: month_end(month),
        subtotal: i32::try_from(invoice.subtotal)
            .with_context(|| format!("reading the subtotal of the {month} invoice"))?,
        line_items: extra["line_items"].clone(),
        extra,
        invoice_type: InvoiceType::Preview,
        stripe_invoice_id: None,
        preview: Some(preview),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preview_months_respect_date_bounds() {
        let months = |created_at: &str, today: &str| -> Vec<String> {
            preview_months(created_at.parse().unwrap(), today.parse().unwrap())
                .map(|month| month.to_string())
                .collect()
        };
        assert_eq!(months("2023-07-15", "2023-08-10"), ["2023-08-01"]);
        assert_eq!(
            months("2024-02-15", "2024-03-01"),
            ["2024-02-01", "2024-03-01"]
        );
        assert_eq!(
            months("2023-12-31", "2024-01-01"),
            ["2023-12-01", "2024-01-01"]
        );
        assert!(months("2024-02-01", "2024-01-31").is_empty());

        assert_eq!(
            month_end("2024-02-01".parse().unwrap()).to_string(),
            "2024-02-29"
        );
    }
}
