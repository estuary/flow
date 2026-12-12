use anyhow::Context as _;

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

/// Daily invoice subtotals for the UTC month. Days after today are priced at
/// the average daily usage since the first day with usage in the month.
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
    /// True for days after the current UTC date.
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

    /// Price each day through month end. Future days use the average daily usage
    /// since the first day with usage, including the elapsed part of today.
    pub fn projection(&self) -> anyhow::Result<InvoiceProjection> {
        let period = crate::calculate::month_range(self.year, self.month)?;
        let today = self.now.date_naive();
        let mut usage = self.usage.clone();
        if let Some(first) = self
            .usage
            .iter()
            .find(|d| d.bytes_read != 0 || d.bytes_written != 0 || d.usage_seconds != 0)
            && today < period.end.pred_opt().unwrap()
        {
            let start = first.date.and_hms_opt(0, 0, 0).unwrap().and_utc();
            let elapsed = (self.now - start).num_milliseconds() as u128;
            let average = |total: u128| -> anyhow::Result<u64> {
                let daily = (total * 86_400_000)
                    .checked_div(elapsed)
                    .unwrap_or_default();
                u64::try_from(daily).context("projected daily usage exceeds u64")
            };
            let bytes_read = average(self.usage.iter().map(|d| u128::from(d.bytes_read)).sum())?;
            let bytes_written =
                average(self.usage.iter().map(|d| u128::from(d.bytes_written)).sum())?;
            let usage_seconds =
                average(self.usage.iter().map(|d| u128::from(d.usage_seconds)).sum())?;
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
        }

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
                projected: date > today,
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

    #[test]
    fn projects_remaining_days_at_the_average_through_tiers() {
        // 25 GB and 50 hours by noon on the 3rd average 10 GB and 20 hours a
        // day. Day 6 crosses the 100-hour tier, so later days add $5.00 of
        // data and $1.40 of task usage each.
        let preview = preview(
            &paid(),
            &[usage(1, 10, 20), usage(2, 10, 20), usage(3, 5, 10)],
            &[Adjustment {
                detail: Some("Credit".to_string()),
                usd_cents: -100,
            }],
            noon(3),
        );
        let month = preview.projection().unwrap();

        assert_eq!(preview.invoice().unwrap().subtotal, 1250 + 700 - 100);
        assert_eq!(
            charges(&month)[..7],
            [
                (1, 500 + 280 - 100, false),
                (2, 1000 + 560 - 100, false),
                (3, 1250 + 700 - 100, false),
                (4, 1750 + 980 - 100, true),
                (5, 2250 + 1260 - 100, true),
                (6, 2750 + 1470 - 100, true),
                (7, 3250 + 1610 - 100, true),
            ]
        );
        assert_eq!(month.days.len(), 30);
        // 295 GB and 590 hours: $147.50 of data, then $14.00 for the first
        // 100 hours and $34.30 for the other 490.
        assert_eq!(month.subtotal, 14750 + 1400 + 3430 - 100);
        assert_eq!(month.days[29].subtotal, month.subtotal);
    }

    #[test]
    fn averages_from_the_first_day_with_usage() {
        // A tenant that started on the 20th has moved 150 GB by noon on the
        // 21st, or 100 GB a day, so the other 9 days add 900 GB.
        let preview = preview(
            &paid(),
            &[usage(1, 0, 0), usage(20, 100, 0), usage(21, 50, 0)],
            &[],
            noon(21),
        );
        let month = preview.projection().unwrap();

        assert_eq!(preview.invoice().unwrap().subtotal, 150 * 50);
        assert_eq!(month.subtotal, 1050 * 50);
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
        let month = preview.projection().unwrap();
        // One GB at noon projects two GB per remaining day. The sixth day
        // reaches 11 GB, the first GB above the included ten.
        assert_eq!(charges(&month)[4..6], [(5, 1000, true), (6, 1050, true)]);
        assert_eq!(month.subtotal, 1000 + (59 - 10) * 50);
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
        let month = preview.projection().unwrap();

        assert_eq!(preview.invoice().unwrap().subtotal, 0);
        assert_eq!(
            charges(&month)[9..12],
            [(10, 0, true), (11, 100, true), (12, 200, true)]
        );
        assert_eq!(month.subtotal, 20 * 100);
    }

    #[test]
    fn an_ended_month_has_only_actual_days() {
        let preview = preview(
            &paid(),
            &[usage(1, 1, 0), usage(3, 1, 0)],
            &[],
            noon(1).with_month(12).unwrap(),
        );
        let projection = preview.projection().unwrap();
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

    #[test]
    fn a_month_without_usage_keeps_its_fixed_charges() {
        let preview = preview(
            &BillingTerms {
                plan_kind: crate::PlanKind::Contract,
                recurring_usd_cents: 250_000,
                ..terms(None)
            },
            &[],
            &[],
            noon(29),
        );
        let month = preview.projection().unwrap();

        assert_eq!(preview.invoice().unwrap().subtotal, 250_000);
        assert_eq!(month.subtotal, 250_000);
        assert!(month.days[29].projected);
    }
}
