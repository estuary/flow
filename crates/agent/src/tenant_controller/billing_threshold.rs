use super::alerts;
use super::{CheckStatus, Outcome, Tenant};
use crate::alerts::Observation;
use anyhow::Context;
use chrono::Datelike as _;
use models::status::AlertType;
use models::status::alerts::{BillingThresholdExceededArguments, to_arguments};
use std::collections::BTreeMap;

/// How often a tenant with an enabled amount is checked.
const CHECK_INTERVAL: chrono::TimeDelta = chrono::TimeDelta::hours(1);

/// Fires `billing_threshold_exceeded` while the tenant's month-to-date invoice
/// subtotal is at or above the amount configured on its prefix. The open alert
/// keeps later checks in the month from firing it again. It resolves when its
/// month ends, when the subtotal falls below the amount, or when the amount is
/// disabled or removed. Its resolution sends no email, since the alert type has
/// no resolved template.
///
/// Unlike the alerts in `trial_alerts`, this one applies to every plan.
pub async fn evaluate(
    status: &mut CheckStatus,
    pool: &sqlx::PgPool,
    tenant: &Tenant,
    stats: &catalog_stats::Client,
    now: chrono::DateTime<chrono::Utc>,
) -> anyhow::Result<Outcome> {
    match do_evaluate(pool, tenant, stats, now).await {
        Ok(configured) => Ok(status.succeeded(configured.then(|| now + CHECK_INTERVAL), now)),
        Err(err) => {
            let backoff = status.task_status.failed(&err, now);
            tracing::warn!(
                tenant = %tenant.tenant,
                failures = status.task_status.failures,
                ?backoff,
                "billing threshold evaluation failed: {err:#}",
            );
            Ok(Outcome::Sleep(backoff))
        }
    }
}

/// Returns whether the tenant has an enabled amount.
async fn do_evaluate(
    pool: &sqlx::PgPool,
    tenant: &Tenant,
    stats: &catalog_stats::Client,
    now: chrono::DateTime<chrono::Utc>,
) -> anyhow::Result<bool> {
    let config = control_plane_api::controllers::fetch_alert_config(
        &tenant.tenant,
        pool,
        &Default::default(),
    )
    .await
    .context("fetching alert config")?;
    let usd_cents = config
        .billing_threshold_exceeded
        .filter(|config| config.enabled != Some(false))
        .and_then(|config| config.condition)
        .map(|condition| condition.usd_cents.get());

    let mut observation = Observation::Resolved { arguments: None };
    if let Some(usd_cents) = usd_cents {
        let month = chrono::Month::try_from(now.month() as u8).expect("month is in 1..=12");
        let invoice = billing_types::invoices::generate(
            pool,
            stats,
            now.year(),
            month,
            Some(&[tenant.tenant.clone()]),
        )
        .await
        .context("calculating month-to-date invoice")?
        .pop()
        .expect("generate returns an invoice for each named tenant");

        if invoice.subtotal >= i64::from(usd_cents) {
            let arguments = to_arguments(&BillingThresholdExceededArguments {
                tenant: tenant.tenant.clone(),
                month: now.format("%B %Y").to_string(),
                threshold_usd_cents: usd_cents,
                subtotal_usd_cents: u64::try_from(invoice.subtotal)
                    .expect("the subtotal is at least the positive amount"),
            });
            let month_start = now
                .date_naive()
                .with_day(1)
                .expect("every month has a first day")
                .and_time(chrono::NaiveTime::MIN)
                .and_utc();
            observation = Observation::Firing {
                arguments,
                period_start: Some(month_start),
            };
        }
    }

    let observed = BTreeMap::from([(AlertType::BillingThresholdExceeded, observation)]);
    alerts::apply(pool, &tenant.tenant, observed, now).await?;
    Ok(usd_cents.is_some())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone as _;

    const TENANT: &str = "billingThreshold/";

    async fn set_config(pool: &sqlx::PgPool, config: serde_json::Value) {
        sqlx::query(
            "insert into alert_configs (catalog_prefix_or_name, config) values ($1, $2) \
             on conflict (catalog_prefix_or_name) do update set config = excluded.config",
        )
        .bind(TENANT)
        .bind(sqlx::types::Json(config))
        .execute(pool)
        .await
        .unwrap();
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn fires_once_per_crossing(pool: sqlx::PgPool) {
        // The emulator is shared and never truncated, so this test's rows are
        // cleared first.
        let stats = catalog_stats::test_util::connect_emulator("estuary-local").await;
        catalog_stats::test_util::delete_rows_with_prefix(&stats, TENANT)
            .await
            .unwrap();
        // 20 GB at the default $0.50 per GB is $10.00 of May usage.
        let may = chrono::Utc.with_ymd_and_hms(2026, 5, 10, 0, 0, 0).unwrap();
        let usage = super::super::free_trial::tests::stats(TENANT, may, 0, 20_000_000_000);
        catalog_stats::test_util::seed_rows(&stats, &[(catalog_stats::Grain::Daily, usage)])
            .await
            .unwrap();
        // A contract needs no payment method. With its $10.00 recurring fee,
        // May's subtotal is $20.00, and June's is $10.00 from the start.
        sqlx::query(
            "insert into tenants (tenant, plan_kind, collection_method, recurring_usd_cents, created_at) \
             values ($1, 'contract', 'send_invoice', 1000, '2026-01-01')",
        )
        .bind(TENANT)
        .execute(&pool)
        .await
        .unwrap();
        let tenant = Tenant {
            tenant: TENANT.to_string(),
            billing_emails: Vec::new(),
            billing_name: None,
            billing_address: None,
            plan_kind: billing_types::PlanKind::Contract,
            collection_method: billing_types::CollectionMethod::SendInvoice,
            trial_start: None,
        };

        // An open alert of another type that shares the billing alert's name,
        // which these evaluations leave open.
        let name = alerts::catalog_name(TENANT, AlertType::BillingThresholdExceeded);
        let fire_other =
            control_plane_api::alerts::AlertAction::Fire(control_plane_api::alerts::FireAlert {
                id: models::IdGenerator::new(1).next(),
                catalog_name: name.clone(),
                alert_type: AlertType::ShardFailed,
                fired_at: chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
                base_arguments: Default::default(),
            });
        let mut conn = pool.acquire().await.unwrap();
        control_plane_api::alerts::apply_alert_actions(vec![fire_other], &mut conn)
            .await
            .unwrap();
        drop(conn);
        let unavailable = catalog_stats::test_util::connect_emulator("missing-instance").await;

        // Each evaluation is at a distinct time, since an alert's `fired_at`
        // is part of the `alert_history` primary key.
        let at = |month, day, hour| {
            chrono::Utc
                .with_ymd_and_hms(2026, month, day, hour, 0, 0)
                .unwrap()
        };
        let threshold = |config: serde_json::Value| {
            Some(serde_json::json!({"billingThresholdExceeded": config}))
        };
        let amount =
            |usd_cents: u32| threshold(serde_json::json!({"condition": {"usdCents": usd_cents}}));
        let cases = [
            ("no amount", None, &stats, at(5, 20, 1)),
            ("below the amount", amount(2_001), &stats, at(5, 20, 2)),
            ("reaches the amount", amount(2_000), &stats, at(5, 20, 3)),
            ("still over the amount", None, &stats, at(5, 20, 4)),
            ("stats unavailable", None, &unavailable, at(5, 20, 5)),
            ("stats recover", None, &stats, at(5, 20, 6)),
            ("amount raised", amount(2_001), &stats, at(5, 20, 7)),
            ("amount lowered", amount(999), &stats, at(5, 20, 8)),
            ("over in a new month", None, &stats, at(6, 1, 0)),
            ("still over in the new month", None, &stats, at(6, 1, 1)),
            (
                "disabled",
                threshold(serde_json::json!({"enabled": false, "condition": {"usdCents": 1_000}})),
                &stats,
                at(6, 1, 2),
            ),
            (
                "enabled again",
                threshold(serde_json::json!({"enabled": true, "condition": {"usdCents": 1_000}})),
                &stats,
                at(6, 1, 3),
            ),
            ("removed", Some(serde_json::json!({})), &stats, at(6, 1, 4)),
            (
                "enabled without an amount",
                threshold(serde_json::json!({"enabled": true})),
                &stats,
                at(6, 1, 5),
            ),
        ];

        let mut status = CheckStatus::default();
        let mut results = Vec::new();
        for (case, config, stats, now) in cases {
            if let Some(config) = config {
                set_config(&pool, config).await;
            }
            let outcome = evaluate(&mut status, &pool, &tenant, stats, now)
                .await
                .unwrap();

            let alerts: Vec<String> = sqlx::query_scalar(
                "select concat(arguments->>'month', case when resolved_at is null then ' open' else ' resolved' end) \
                 from alert_history where catalog_name = $1 and alert_type = 'billing_threshold_exceeded' order by fired_at",
            )
            .bind(&name)
            .fetch_all(&pool)
            .await
            .unwrap();
            results.push(format!(
                "{case}: wait={:?} failures={} | [{}]",
                outcome.wait().map(|duration| duration.as_secs()),
                status.task_status.failures,
                alerts.join(", "),
            ));
        }
        let arguments: serde_json::Value = sqlx::query_scalar(
            "select arguments - 'recipients' from alert_history \
             where alert_type = 'billing_threshold_exceeded' order by fired_at desc limit 1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        results.push(format!("last arguments: {arguments}"));

        let other_alert_open: bool = sqlx::query_scalar(
            "select resolved_at is null from alert_history where catalog_name = $1 and alert_type = 'shard_failed'",
        )
        .bind(&name)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(other_alert_open);

        insta::assert_snapshot!(results.join("\n"));
    }
}
