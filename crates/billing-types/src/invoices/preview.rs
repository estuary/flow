use anyhow::Context as _;

const DAYS_PER_WEEK: u64 = 7;

/// Billing inputs shared by a tenant's preview invoice and its projection.
#[derive(Debug, Clone)]
pub struct Preview {
    year: i32,
    month: chrono::Month,
    now: chrono::DateTime<chrono::Utc>,
    terms: crate::BillingTerms,
    usage: Vec<crate::DailyUsage>,
    adjustments: Vec<crate::Adjustment>,
}

/// Cumulative end-of-day subtotals for the UTC month. The estimate uses the
/// last seven completed UTC days, including days with no usage.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "async-graphql", derive(async_graphql::SimpleObject))]
pub struct InvoiceProjection {
    /// Invoice subtotal in US cents on the last day of the month.
    pub subtotal: i32,
    /// One entry per calendar day in the invoice month, in date order.
    pub days: Vec<InvoiceDay>,
}

#[derive(Debug, Clone)]
#[cfg_attr(feature = "async-graphql", derive(async_graphql::SimpleObject))]
pub struct InvoiceDay {
    pub date: chrono::NaiveDate,
    /// Cumulative invoice subtotal in US cents through this day.
    pub subtotal: i32,
    /// True for today and later UTC dates. Today's subtotal includes estimated
    /// usage for the rest of the day.
    pub projected: bool,
}

impl Preview {
    /// Read the month's billing terms, adjustments, and daily usage through today.
    pub async fn load(
        pool: &sqlx::PgPool,
        stats: &catalog_stats::Client,
        tenant: &str,
        year: i32,
        month: chrono::Month,
        now: chrono::DateTime<chrono::Utc>,
    ) -> anyhow::Result<Self> {
        let period = crate::calculate::month_range(year, month)?;
        anyhow::ensure!(
            period.start <= now.date_naive(),
            "cannot preview a future month"
        );
        let start = period.start.and_hms_opt(0, 0, 0).unwrap().and_utc();
        let mut inputs = super::load_inputs(pool, start, Some(&[tenant.to_string()])).await?;
        // Daily buckets are timestamped at midnight UTC. Include today's partial bucket.
        let end = now
            .date_naive()
            .succ_opt()
            .unwrap_or(period.end)
            .min(period.end)
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        let mut daily = super::read_daily_usage(stats, &[tenant], start..end).await?;
        Ok(Self {
            year,
            month,
            now,
            terms: inputs
                .terms
                .pop()
                .expect("load_inputs found the named tenant"),
            usage: daily.remove(tenant).unwrap_or_default(),
            adjustments: inputs.adjustments.remove(tenant).unwrap_or_default(),
        })
    }

    /// Price the recorded usage for the preview invoice.
    pub fn invoice(&self) -> anyhow::Result<crate::Invoice> {
        crate::calculate(
            self.year,
            self.month,
            &self.terms,
            &self.usage,
            &self.adjustments,
        )
        .with_context(|| format!("calculating invoice for {}", self.terms.tenant))
    }

    /// Price each day through month end. Only the projection needs usage
    /// from before the invoice month.
    pub async fn projection(
        &self,
        stats: &catalog_stats::Client,
    ) -> anyhow::Result<Option<InvoiceProjection>> {
        let period = crate::calculate::month_range(self.year, self.month)?;
        let today = self.now.date_naive();
        if today >= period.end {
            return self.price_days(period, &self.usage).map(Some);
        }

        let week_start = today - chrono::Days::new(DAYS_PER_WEEK);
        let history_start = week_start - chrono::Days::new(DAYS_PER_WEEK);
        let tenant = self.terms.tenant.as_str();
        let prior = if history_start < period.start {
            let midnight = |date: chrono::NaiveDate| date.and_hms_opt(0, 0, 0).unwrap().and_utc();
            super::read_daily_usage(
                stats,
                &[tenant],
                midnight(history_start)..midnight(period.start),
            )
            .await?
            .remove(tenant)
            .unwrap_or_default()
        } else {
            Vec::new()
        };

        // Require activity 7–14 days ago so an old run cannot qualify a
        // tenant that just resumed after a long pause.
        if !prior.iter().chain(&self.usage).any(|day| {
            (history_start..=week_start).contains(&day.date)
                && (day.bytes_read != 0 || day.bytes_written != 0 || day.usage_seconds != 0)
        }) {
            return Ok(None);
        }
        self.project(period, &prior).map(Some)
    }

    fn project(
        &self,
        period: std::ops::Range<chrono::NaiveDate>,
        prior: &[crate::DailyUsage],
    ) -> anyhow::Result<InvoiceProjection> {
        let today = self.now.date_naive();
        let week = today - chrono::Days::new(DAYS_PER_WEEK)..today;
        let completed = prior
            .iter()
            .chain(&self.usage)
            .filter(|day| week.contains(&day.date));

        // Keep the invoice's recorded usage intact. Only the projection
        // combines today's actuals and the remaining fraction of a day.
        let mut usage = self.usage.clone();
        let actual = usage.pop_if(|day| day.date == today);
        let day = chrono::TimeDelta::days(1);
        let remaining = day - (self.now.time() - chrono::NaiveTime::MIN);
        let estimate = |metric: fn(&crate::DailyUsage) -> u64| -> anyhow::Result<(u64, u64)> {
            let total: u128 = completed.clone().map(|day| u128::from(metric(day))).sum();
            let daily = total / u128::from(DAYS_PER_WEEK);
            let rest = daily * remaining.num_nanoseconds().unwrap() as u128
                / day.num_nanoseconds().unwrap() as u128;
            let recorded = actual.as_ref().map_or(0, metric);
            Ok((
                u64::try_from(u128::from(recorded) + rest).context("projecting today's usage")?,
                u64::try_from(daily).expect("at most one usage row per day"),
            ))
        };
        let (today_read, bytes_read) = estimate(|day| day.bytes_read)?;
        let (today_written, bytes_written) = estimate(|day| day.bytes_written)?;
        let (today_seconds, usage_seconds) = estimate(|day| day.usage_seconds)?;

        usage.push(crate::DailyUsage {
            date: today,
            bytes_read: today_read,
            bytes_written: today_written,
            usage_seconds: today_seconds,
        });
        usage.extend(
            today
                .iter_days()
                .skip(1)
                .take_while(|date| *date < period.end)
                .map(|date| crate::DailyUsage {
                    date,
                    bytes_read,
                    bytes_written,
                    usage_seconds,
                }),
        );
        self.price_days(period, &usage)
    }

    fn price_days(
        &self,
        period: std::ops::Range<chrono::NaiveDate>,
        usage: &[crate::DailyUsage],
    ) -> anyhow::Result<InvoiceProjection> {
        let mut days = Vec::new();
        for date in period
            .start
            .iter_days()
            .take_while(|date| *date < period.end)
        {
            let through = usage.partition_point(|day| day.date <= date);
            let invoice = crate::calculate(
                self.year,
                self.month,
                &self.terms,
                &usage[..through],
                &self.adjustments,
            )?;
            days.push(InvoiceDay {
                date,
                subtotal: invoice.subtotal.try_into()?,
                projected: date >= self.now.date_naive(),
            });
        }
        Ok(InvoiceProjection {
            subtotal: days.last().expect("a month has at least one day").subtotal,
            days,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Adjustment, BillingTerms, DailyUsage};
    use chrono::Datelike as _;

    fn preview(
        terms: &BillingTerms,
        usage: &[DailyUsage],
        adjustments: &[Adjustment],
        now: chrono::DateTime<chrono::Utc>,
    ) -> Preview {
        Preview {
            year: 2026,
            month: chrono::Month::November,
            now,
            terms: terms.clone(),
            usage: usage.to_vec(),
            adjustments: adjustments.to_vec(),
        }
    }

    fn date(day: u32) -> chrono::NaiveDate {
        chrono::NaiveDate::from_ymd_opt(2026, 11, day).unwrap()
    }

    fn noon(day: u32) -> chrono::DateTime<chrono::Utc> {
        date(day).and_hms_opt(12, 0, 0).unwrap().and_utc()
    }

    fn usage(day: u32, gb: u64, hours: u64) -> DailyUsage {
        DailyUsage {
            date: date(day),
            bytes_read: gb * 1_000_000_000,
            bytes_written: 0,
            usage_seconds: hours * 3600,
        }
    }

    // A self-serve tenant whose trial ended long ago pays for all usage.
    fn terms(trial_start: Option<chrono::NaiveDate>) -> BillingTerms {
        BillingTerms {
            tenant: "acmeCo/".to_string(),
            plan_kind: crate::PlanKind::SelfServe,
            data_tiers: vec![50],
            usage_tiers: vec![14, 100, 7],
            recurring_usd_cents: 0,
            trial_start,
        }
    }

    fn paid() -> BillingTerms {
        terms(Some(date(1).with_year(2025).unwrap()))
    }

    fn charges(month: &InvoiceProjection) -> Vec<(u32, i32, bool)> {
        month
            .days
            .iter()
            .map(|day| (day.date.day(), day.subtotal, day.projected))
            .collect()
    }

    fn project_with_prior(preview: &Preview, gb: u64, hours: u64) -> InvoiceProjection {
        let prior = DailyUsage {
            date: preview.now.date_naive() - chrono::Days::new(7),
            ..usage(1, gb, hours)
        };
        let period = crate::calculate::month_range(preview.year, preview.month).unwrap();
        preview.project(period, &[prior]).unwrap()
    }

    #[test]
    fn projects_remaining_days_at_the_average_through_tiers() {
        // October contributes 50 GB and 100 hours to the weekly average,
        // but only November's usage counts toward the 100-hour tier.
        let preview = preview(
            &paid(),
            &[usage(1, 10, 20), usage(2, 10, 20), usage(3, 5, 10)],
            &[Adjustment {
                detail: Some("Credit".to_string()),
                usd_cents: -100,
            }],
            noon(3),
        );
        let month = project_with_prior(&preview, 50, 100);

        assert_eq!(preview.invoice().unwrap().subtotal, 1250 + 700 - 100);
        assert_eq!(
            charges(&month)[..7],
            [
                (1, 500 + 280 - 100, false),
                (2, 1000 + 560 - 100, false),
                (3, 1500 + 840 - 100, true),
                (4, 2000 + 1120 - 100, true),
                (5, 2500 + 1400 - 100, true),
                (6, 3000 + 1540 - 100, true),
                (7, 3500 + 1680 - 100, true),
            ]
        );
        assert_eq!(month.days.len(), 30);
        // The remaining half of November 3 adds 5 GB and 10 hours.
        assert_eq!(month.subtotal, 15000 + 1400 + 3500 - 100);
        assert_eq!(month.days[29].subtotal, month.subtotal);
    }

    #[tokio::test]
    async fn waits_seven_completed_days_after_usage_resumes() {
        let client = catalog_stats::test_util::connect_emulator("estuary-local").await;
        let mut terms = paid();
        terms.tenant = "previewweek/".to_string();
        catalog_stats::test_util::delete_rows_with_prefix(&client, &terms.tenant)
            .await
            .unwrap();
        // On November 16 the first run is already 15 days old. A zero row
        // on November 2 cannot establish activity in the qualifying interval.
        let days = [
            usage(1, 7, 0),
            usage(2, 0, 0),
            usage(10, 70, 0),
            usage(16, 7, 0),
        ];
        let mut preview = preview(&terms, &days, &[], noon(16));
        assert!(preview.projection(&client).await.unwrap().is_none());
        assert_eq!(preview.invoice().unwrap().subtotal, 84 * 50);

        // The trailing week includes five days without a row. Today's partial
        // usage is billed, but contributes nothing to the rate until tomorrow.
        preview.now = noon(17);
        preview.usage.push(usage(17, 700, 0));
        let month = preview.projection(&client).await.unwrap().unwrap();
        assert_eq!(preview.invoice().unwrap().subtotal, 784 * 50);
        // Half of 11 GB rounds up to 6 GB at invoice pricing.
        assert_eq!(month.subtotal, (784 + 6 + 13 * 11) * 50);

        preview.now = noon(18);
        let month = preview.projection(&client).await.unwrap().unwrap();
        assert_eq!(month.subtotal, (784 + 51 + 12 * 101) * 50);
    }

    #[tokio::test]
    async fn uses_prior_month_history_without_billing_it() {
        let client = catalog_stats::test_util::connect_emulator("estuary-local").await;
        let mut terms = paid();
        terms.tenant = "previewrollover/".to_string();
        catalog_stats::test_util::delete_rows_with_prefix(&client, &terms.tenant)
            .await
            .unwrap();
        let seed = |ts: &str, bytes: u64| {
            let row = serde_json::from_value(serde_json::json!({
                "_meta": {"uuid": "00000000-0000-0000-0000-000000000000"},
                "catalogName": terms.tenant, "ts": ts,
                "statsSummary": {"writtenByMe": {"bytesTotal": bytes, "docsTotal": 0}}
            }))
            .unwrap();
            (catalog_stats::Grain::Daily, row)
        };
        let mut preview = preview(&terms, &[usage(1, 3, 0)], &[], noon(1));
        catalog_stats::test_util::seed_rows(
            &client,
            &[
                seed("2026-10-17T00:00:00Z", 98_000_000_000),
                seed("2026-10-19T00:00:00Z", 0),
                seed("2026-10-26T00:00:00Z", 14_000_000_000),
            ],
        )
        .await
        .unwrap();
        assert!(preview.projection(&client).await.unwrap().is_none());

        // October 18 qualifies at exactly 14 days but falls outside October 25–31.
        catalog_stats::test_util::seed_rows(
            &client,
            &[seed("2026-10-18T00:00:00Z", 98_000_000_000)],
        )
        .await
        .unwrap();
        let month = preview.projection(&client).await.unwrap().unwrap();
        assert_eq!(preview.invoice().unwrap().subtotal, 150);
        assert_eq!(charges(&month)[..2], [(1, 200, true), (2, 300, true)]);
        assert_eq!(month.subtotal, (3 + 1 + 29 * 2) * 50);

        // A full quiet week still has a known rate of zero.
        preview.now = noon(9);
        let month = preview.projection(&client).await.unwrap().unwrap();
        assert_eq!(month.subtotal, 150);
    }

    #[tokio::test]
    async fn projects_the_remaining_hours_on_the_last_day_of_the_month() {
        let client = catalog_stats::test_util::connect_emulator("estuary-local").await;
        // At 24 GB/day the full day remains at midnight, even without a row for today.
        let midnight = date(30).and_hms_opt(0, 0, 0).unwrap().and_utc();
        let mut preview = preview(&paid(), &[usage(23, 168, 0)], &[], midnight);
        let month = preview.projection(&client).await.unwrap().unwrap();
        assert_eq!(month.subtotal, (168 + 24) * 50);
        assert_eq!(charges(&month)[28], (29, 168 * 50, false));

        // The estimate adds the remaining six hours to the 30 GB already recorded.
        preview.now = midnight + chrono::TimeDelta::hours(18);
        preview.usage.push(usage(30, 30, 0));
        let month = preview.projection(&client).await.unwrap().unwrap();
        assert_eq!(preview.invoice().unwrap().subtotal, (168 + 30) * 50);
        assert_eq!(month.subtotal, (168 + 30 + 6) * 50);
        assert_eq!(charges(&month)[29], (30, month.subtotal, true));
    }

    #[test]
    fn projects_overage_after_a_contract_exhausts_its_included_usage() {
        let preview = preview(
            &BillingTerms {
                plan_kind: crate::PlanKind::Contract,
                data_tiers: vec![0, 10, 50],
                recurring_usd_cents: 1000,
                ..terms(None)
            },
            &[usage(1, 1, 0)],
            &[],
            noon(1),
        );
        let month = project_with_prior(&preview, 14, 0);
        // Day five exhausts the 10 GB included in the contract.
        assert_eq!(charges(&month)[4..6], [(5, 1000, true), (6, 1100, true)]);
        assert_eq!(month.subtotal, 1000 + (60 - 10) * 50);
    }

    #[test]
    fn credits_projected_days_of_a_trial() {
        // The trial ends after November 10, so only the projected days after
        // it are charged, at 2 GB a day.
        let preview = preview(
            &terms(Some(date(11).with_month(10).unwrap())),
            &[usage(1, 2, 0), usage(2, 1, 0)],
            &[],
            noon(2),
        );
        let month = project_with_prior(&preview, 12, 0);

        assert_eq!(preview.invoice().unwrap().subtotal, 0);
        assert_eq!(
            charges(&month)[9..12],
            [(10, 0, true), (11, 100, true), (12, 200, true)]
        );
        assert_eq!(month.subtotal, 20 * 100);
    }

    #[tokio::test]
    async fn an_ended_month_has_only_actual_days() {
        let client = catalog_stats::test_util::connect_emulator("estuary-local").await;
        let preview = preview(
            &paid(),
            &[usage(1, 1, 0), usage(3, 1, 0)],
            &[],
            noon(1).with_month(12).unwrap(),
        );
        let projection = preview.projection(&client).await.unwrap().unwrap();
        assert_eq!(
            charges(&projection)[..3],
            [(1, 50, false), (2, 50, false), (3, 100, false)]
        );
        assert!(projection.days.iter().all(|day| !day.projected));
        assert_eq!(
            i64::from(projection.subtotal),
            preview.invoice().unwrap().subtotal
        );
    }

    #[tokio::test]
    async fn fixed_charges_do_not_require_usage_history() {
        let client = catalog_stats::test_util::connect_emulator("estuary-local").await;
        catalog_stats::test_util::delete_rows_with_prefix(&client, "previewfixed/")
            .await
            .unwrap();
        let preview = preview(
            &BillingTerms {
                plan_kind: crate::PlanKind::Contract,
                tenant: "previewfixed/".to_string(),
                recurring_usd_cents: 250_000,
                ..terms(None)
            },
            &[],
            &[],
            noon(29),
        );
        assert_eq!(preview.invoice().unwrap().subtotal, 250_000);
        assert!(preview.projection(&client).await.unwrap().is_none());
    }
}
