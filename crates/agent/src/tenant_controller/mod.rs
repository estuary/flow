//! Reconciles tenant state through the automations framework.

mod alerts;
mod billing_contact;
mod billing_threshold;
mod free_trial;
mod outcome;
mod quotas;
mod trial_alerts;

use crate::tenant_controller::outcome::Outcome;
use anyhow::Context;
use automations::{Action, Executor, task_types};
use billing_types::{CollectionMethod, PlanKind};
use control_plane_api::billing::{self, BillingProvider};
use std::sync::Arc;

#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TaskStatus {
    #[serde(default, skip_serializing_if = "is_zero")]
    pub failures: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_retry: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

fn is_zero(i: &u32) -> bool {
    *i == 0
}

impl TaskStatus {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }

    /// Records a failed attempt, and returns the backoff before its retry.
    pub fn failed(
        &mut self,
        err: &anyhow::Error,
        now: chrono::DateTime<chrono::Utc>,
    ) -> std::time::Duration {
        self.failures += 1;
        let backoff = retry_backoff(self.failures);
        self.next_retry =
            Some(now + chrono::TimeDelta::from_std(backoff).expect("backoff fits a TimeDelta"));
        self.last_error = Some(format!("{err:#}"));
        backoff
    }
}

/// The status of a step that schedules its own checks.
#[derive(Debug, Default, Clone, serde::Serialize, serde::Deserialize)]
pub struct CheckStatus {
    /// When the step's next check is due. A step without one checks at every
    /// poll.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_check: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "TaskStatus::is_default")]
    pub task_status: TaskStatus,
}

impl CheckStatus {
    /// How long until the step's retry or next check is due, or `None` if it's
    /// due now.
    pub fn wait(&self, now: chrono::DateTime<chrono::Utc>) -> Option<std::time::Duration> {
        let at = self.task_status.next_retry.or(self.next_check)?;
        (at > now).then(|| (at - now).to_std().expect("`at` is after `now`"))
    }

    /// Records a successful check, which scheduled the next at `next_check`.
    pub fn succeeded(
        &mut self,
        next_check: Option<chrono::DateTime<chrono::Utc>>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Outcome {
        *self = Self {
            next_check,
            task_status: TaskStatus::default(),
        };
        match next_check {
            Some(at) => Outcome::Sleep((at - now).to_std().unwrap_or_default()),
            None => Outcome::Idle,
        }
    }
}

pub fn retry_backoff(failures: u32) -> std::time::Duration {
    match failures {
        0 => std::time::Duration::ZERO,
        1 => std::time::Duration::from_secs(60),
        2 => std::time::Duration::from_secs(300),
        _ => std::time::Duration::from_secs(900),
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Message {
    Wake,
}

#[derive(Debug, Default, Clone, serde::Serialize, serde::Deserialize)]
pub struct TenantControllerState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing_contact: Option<TaskStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_status: Option<quotas::QuotaUpdateStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub free_trial: Option<CheckStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trial_alerts: Option<CheckStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing_threshold: Option<CheckStatus>,
}

pub struct TenantController {
    billing_provider: Option<Arc<dyn BillingProvider>>,
    catalog_stats: Arc<catalog_stats::Client>,
}

impl TenantController {
    pub fn new(
        billing_provider: Option<Arc<dyn BillingProvider>>,
        catalog_stats: Arc<catalog_stats::Client>,
    ) -> Self {
        Self {
            billing_provider,
            catalog_stats,
        }
    }
}

pub(crate) struct Tenant {
    pub tenant: String,
    pub billing_emails: Vec<String>,
    pub billing_name: Option<String>,
    pub billing_address: Option<serde_json::Value>,
    pub plan_kind: PlanKind,
    pub collection_method: CollectionMethod,
    pub trial_start: Option<chrono::NaiveDate>,
}

impl Tenant {
    /// Whether the tenant's invoices are charged to its default payment method,
    /// which it must then have.
    pub fn needs_payment_method(&self) -> bool {
        self.plan_kind == PlanKind::SelfServe
            && self.collection_method == CollectionMethod::ChargeDefaultPaymentMethod
    }
}

async fn fetch_tenant_by_controller_task(
    pool: &sqlx::PgPool,
    task_id: models::Id,
) -> anyhow::Result<Option<Tenant>> {
    let row = sqlx::query_as!(
        Tenant,
        r#"
        SELECT tenant as "tenant!", billing_emails, billing_name, billing_address, plan_kind as "plan_kind: PlanKind", collection_method as "collection_method: CollectionMethod", trial_start
        FROM tenants
        WHERE controller_task_id = $1
        "#,
        task_id as models::Id,
    )
    .fetch_optional(pool)
    .await?;

    Ok(row)
}

impl Executor for TenantController {
    const TASK_TYPE: automations::TaskType = task_types::TENANT_CONTROLLER;

    type Receive = Message;
    type State = TenantControllerState;
    type Outcome = Action;

    async fn poll<'s>(
        &'s self,
        pool: &'s sqlx::PgPool,
        task_id: models::Id,
        _parent_id: Option<models::Id>,
        state: &'s mut Self::State,
        inbox: &'s mut std::collections::VecDeque<(models::Id, Option<Self::Receive>)>,
    ) -> anyhow::Result<Self::Outcome> {
        let Some(mut tenant) = fetch_tenant_by_controller_task(pool, task_id)
            .await
            .context("fetching tenant for controller task")?
        else {
            tracing::warn!(%task_id, "no tenant found for controller task, completing");
            return Ok(Action::Done);
        };

        // Wake messages request reconciliation of the current tenant state. Cancel
        // pending billing retry backoff so new state is reconciled now rather than
        // after the backoff window (a timer-driven poll arrives with an empty
        // inbox and keeps its backoff).
        let woken_by_message = !inbox.is_empty();
        inbox.drain(..);

        let billing_status = state.billing_contact.get_or_insert_with(Default::default);
        let quota_status = state.quota_status.get_or_insert_with(Default::default);
        if woken_by_message {
            billing_status.failures = 0;
            billing_status.next_retry = None;
            quota_status.task_status.failures = 0;
            quota_status.task_status.next_retry = None;
        }

        let now = chrono::Utc::now();

        // The free trial check runs first, since a trial it starts makes the
        // trial alerts due.
        let trial_start = tenant.trial_start;
        let free_trial_status = state.free_trial.get_or_insert_with(Default::default);
        let mut result = free_trial::check(
            free_trial_status,
            pool,
            &mut tenant,
            &self.catalog_stats,
            now,
        )
        .await?;

        // Trial alerts are evaluated at their own checks, when this poll started
        // a trial, and when a message may report a changed payment method.
        let trial_alerts_status = state.trial_alerts.get_or_insert_with(Default::default);
        let trial_alerts_wait = trial_alerts_status
            .wait(now)
            .filter(|_| !woken_by_message && tenant.trial_start == trial_start);

        // Billing contact and quotas run only when woken by a message or once a
        // retry of their own failure is due. Trial alerts read the payment
        // method of a tenant that needs one. They share one retrieval of the
        // tenant's Stripe customer, which other polls skip.
        let retry_due = |status: &TaskStatus| {
            status.failures != 0 && status.next_retry.is_none_or(|at| at <= now)
        };
        let customer = match &self.billing_provider {
            Some(provider)
                if woken_by_message
                    || retry_due(billing_status)
                    || retry_due(&quota_status.task_status)
                    || (trial_alerts_wait.is_none() && tenant.needs_payment_method()) =>
            {
                Some(
                    billing::find_customer(pool, provider.as_ref(), &tenant.tenant)
                        .await
                        .context("looking up Stripe customer"),
                )
            }
            _ => None,
        };

        if woken_by_message || billing_status.failures != 0 {
            result = result.combine(
                billing_contact::reconcile(
                    billing_status,
                    &tenant,
                    &self.billing_provider,
                    customer.as_ref(),
                    now,
                )
                .await?,
            );
        }
        if woken_by_message || quota_status.task_status.failures != 0 {
            result = result.combine(
                quotas::update_quotas(quota_status, pool, &tenant, customer.as_ref(), now).await?,
            );
        }

        result = result.combine(match trial_alerts_wait {
            Some(wait) => Outcome::Sleep(wait),
            None => {
                trial_alerts::evaluate(trial_alerts_status, pool, &tenant, customer.as_ref(), now)
                    .await?
            }
        });

        // The billing threshold is evaluated at its own checks, and when a
        // message may report a changed amount.
        let threshold_status = state.billing_threshold.get_or_insert_with(Default::default);
        result = result.combine(
            match threshold_status.wait(now).filter(|_| !woken_by_message) {
                Some(wait) => Outcome::Sleep(wait),
                None => {
                    billing_threshold::evaluate(
                        threshold_status,
                        pool,
                        &tenant,
                        &self.catalog_stats,
                        now,
                    )
                    .await?
                }
            },
        );

        match result.wait() {
            None => Ok(Action::Suspend),
            Some(duration) => Ok(Action::Sleep(duration)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use control_plane_api::billing::InMemoryBillingProvider;
    use sqlx::types::Json;

    const TENANT: &str = "tenantControllerPoll/";

    async fn poll_ready(server: &automations::Server, pool: &sqlx::PgPool) {
        let heartbeat_timeout = std::time::Duration::from_secs(5);
        let mut permits = Arc::new(tokio::sync::Semaphore::new(1))
            .acquire_many_owned(1)
            .await
            .unwrap();
        let mut ready = automations::server::dequeue_tasks(
            &mut permits,
            pool,
            server,
            &[task_types::TENANT_CONTROLLER.0],
            heartbeat_timeout,
        )
        .await
        .unwrap();
        assert_eq!(ready.len(), 1);
        automations::executors::poll_task(ready.pop().unwrap(), heartbeat_timeout)
            .await
            .unwrap();
    }

    /// Replaces the controller's state and makes it due to poll.
    async fn set_state(pool: &sqlx::PgPool, tenant: &str, state: TenantControllerState) {
        sqlx::query("UPDATE internal.tasks SET inner_state = $2, wake_at = NOW() WHERE task_id = (SELECT controller_task_id FROM tenants WHERE tenant = $1)")
            .bind(tenant)
            .bind(Json(state))
            .execute(pool)
            .await
            .unwrap();
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn only_messages_reconcile_billing(pool: sqlx::PgPool) {
        let provider = Arc::new(InMemoryBillingProvider::new());
        provider.add_customer(TENANT, "cus_test", Some("pm_test"));

        let client = Arc::new(catalog_stats::test_util::connect_emulator("estuary-local").await);
        catalog_stats::test_util::delete_rows_with_prefix(&client, TENANT)
            .await
            .unwrap();
        let server = automations::Server::new()
            .register(TenantController::new(Some(provider.clone()), client));

        sqlx::query("INSERT INTO tenants (tenant, billing_emails, tasks_quota, collections_quota, stripe_customer_id) VALUES ($1, '{billing@acme.co}', 2, 10, 'cus_test')")
            .bind(TENANT)
            .execute(&pool)
            .await
            .unwrap();

        poll_ready(&server, &pool).await;
        let (Json(state), scheduled, quotas): (Json<TenantControllerState>, bool, Vec<i32>) = sqlx::query_as(
            "SELECT t.inner_state, t.wake_at > NOW() AND t.wake_at <= NOW() + INTERVAL '1 day', ARRAY[te.tasks_quota, te.collections_quota] FROM tenants te JOIN internal.tasks t ON te.controller_task_id = t.task_id WHERE te.tenant = $1")
            .bind(TENANT)
            .fetch_one(&pool)
            .await
            .unwrap();
        // A scheduled poll retrieves the customer only for alerts.
        assert!(scheduled);
        assert_eq!(quotas, [2, 10]);
        assert_eq!(provider.retrieve_customer_call_count(), 1);
        assert_eq!(provider.update_billing_profile_call_count(), 0);
        let next_check = state.free_trial.unwrap().next_check;
        assert!(next_check.is_some());

        sqlx::query("SELECT internal.wake_tenant_controller($1)")
            .bind(TENANT)
            .execute(&pool)
            .await
            .unwrap();
        poll_ready(&server, &pool).await;
        let (Json(state), consumed, quotas): (Json<TenantControllerState>, bool, Vec<i32>) = sqlx::query_as(
            "SELECT t.inner_state, t.inbox IS NULL AND t.inbox_next IS NULL, ARRAY[te.tasks_quota, te.collections_quota] FROM tenants te JOIN internal.tasks t ON te.controller_task_id = t.task_id WHERE te.tenant = $1")
            .bind(TENANT)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(consumed);
        assert_eq!(quotas, [100, 10000]);
        assert_eq!(provider.retrieve_customer_call_count(), 2);
        assert_eq!(provider.update_billing_profile_call_count(), 1);
        assert_eq!(state.free_trial.as_ref().unwrap().next_check, next_check);

        // A poll before a pending retry or any check is due retrieves no
        // customer, and doesn't retry the billing contact.
        let mut state = state;
        state.billing_contact = Some(TaskStatus {
            failures: 1,
            next_retry: Some(chrono::Utc::now() + chrono::Duration::hours(1)),
            last_error: None,
        });
        sqlx::query("UPDATE internal.tasks SET inner_state = $2, wake_at = NOW() WHERE task_id = (SELECT controller_task_id FROM tenants WHERE tenant = $1)")
            .bind(TENANT)
            .bind(Json(state))
            .execute(&pool)
            .await
            .unwrap();
        poll_ready(&server, &pool).await;
        assert_eq!(provider.retrieve_customer_call_count(), 2);
        assert_eq!(provider.update_billing_profile_call_count(), 1);
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn trial_started_by_a_poll_fires_its_alerts(pool: sqlx::PgPool) {
        let tenant = "tenantControllerTrialStart/";
        let provider = Arc::new(InMemoryBillingProvider::new());
        provider.add_customer(tenant, "cus_trial", None);
        let client = Arc::new(catalog_stats::test_util::connect_emulator("estuary-local").await);
        catalog_stats::test_util::delete_rows_with_prefix(&client, tenant)
            .await
            .unwrap();
        // Three days of task usage today is beyond the free tier.
        let today = chrono::Utc::now()
            .date_naive()
            .and_time(chrono::NaiveTime::MIN)
            .and_utc();
        let usage = free_trial::tests::stats(tenant, today, 3 * 24 * 3600, 0);
        catalog_stats::test_util::seed_rows(&client, &[(catalog_stats::Grain::Daily, usage)])
            .await
            .unwrap();
        let server = automations::Server::new()
            .register(TenantController::new(Some(provider.clone()), client));

        sqlx::query("INSERT INTO tenants (tenant, stripe_customer_id) VALUES ($1, 'cus_trial')")
            .bind(tenant)
            .execute(&pool)
            .await
            .unwrap();
        // The free trial check is due, and trial alerts aren't.
        let state = TenantControllerState {
            trial_alerts: Some(CheckStatus {
                next_check: Some(chrono::Utc::now() + chrono::Duration::hours(1)),
                task_status: TaskStatus::default(),
            }),
            ..Default::default()
        };
        set_state(&pool, tenant, state).await;
        poll_ready(&server, &pool).await;

        // The poll that starts the trial evaluates trial alerts.
        let open: Vec<String> = sqlx::query_scalar(
            "select alert_type::text from alert_history where starts_with(catalog_name, $1) and resolved_at is null order by 1",
        )
        .bind(tenant)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(open, ["free_trial", "missing_payment_method"]);
        assert_eq!(provider.retrieve_customer_call_count(), 1);
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn billing_threshold_waits_for_its_check_or_a_wake(pool: sqlx::PgPool) {
        let tenant = "tenantControllerThreshold/";
        let client = Arc::new(catalog_stats::test_util::connect_emulator("estuary-local").await);
        catalog_stats::test_util::delete_rows_with_prefix(&client, tenant)
            .await
            .unwrap();
        let server = automations::Server::new().register(TenantController::new(None, client));
        // The subtotal of a contract with only a recurring fee is that fee.
        sqlx::query("INSERT INTO tenants (tenant, plan_kind, collection_method, recurring_usd_cents) VALUES ($1, 'contract', 'send_invoice', 1000)")
            .bind(tenant)
            .execute(&pool)
            .await
            .unwrap();
        let set_amount = |usd_cents: u32| {
            sqlx::query("INSERT INTO alert_configs (catalog_prefix_or_name, config) VALUES ($1, $2) ON CONFLICT (catalog_prefix_or_name) DO UPDATE SET config = excluded.config")
                .bind(tenant)
                .bind(Json(serde_json::json!({"billingThresholdExceeded": {"condition": {"usdCents": usd_cents}}})))
                .execute(&pool)
        };
        let open = || {
            sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT 1 FROM alert_history WHERE alert_type = 'billing_threshold_exceeded' AND starts_with(catalog_name, $1) AND resolved_at IS NULL)",
            )
            .bind(tenant)
            .fetch_one(&pool)
        };
        let state = || {
            sqlx::query_scalar::<_, Json<TenantControllerState>>(
                "SELECT t.inner_state FROM tenants te JOIN internal.tasks t ON te.controller_task_id = t.task_id WHERE te.tenant = $1",
            )
            .bind(tenant)
            .fetch_one(&pool)
        };

        set_amount(1000).await.unwrap();
        poll_ready(&server, &pool).await;
        assert!(open().await.unwrap());
        let Json(checked) = state().await.unwrap();
        let next_check = checked.billing_threshold.as_ref().unwrap().next_check;
        assert!(next_check.is_some());

        // A poll before the next check doesn't see the raised amount.
        set_amount(1001).await.unwrap();
        set_state(&pool, tenant, checked).await;
        poll_ready(&server, &pool).await;
        assert!(open().await.unwrap());
        let Json(unchecked) = state().await.unwrap();
        assert_eq!(unchecked.billing_threshold.unwrap().next_check, next_check);

        // A wake does.
        sqlx::query("SELECT internal.wake_tenant_controller($1)")
            .bind(tenant)
            .execute(&pool)
            .await
            .unwrap();
        poll_ready(&server, &pool).await;
        assert!(!open().await.unwrap());
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn resetting_trial_resumes_checks(pool: sqlx::PgPool) {
        let tenant = "tenantControllerReset/";
        let client = Arc::new(catalog_stats::test_util::connect_emulator("estuary-local").await);
        catalog_stats::test_util::delete_rows_with_prefix(&client, tenant)
            .await
            .unwrap();
        let server = automations::Server::new().register(TenantController::new(None, client));
        // A `send_invoice` tenant needs no payment method, so no daily alert
        // check follows its trial.
        sqlx::query("INSERT INTO tenants (tenant, trial_start, collection_method) VALUES ($1, CURRENT_DATE - 40, 'send_invoice')")
            .bind(tenant)
            .execute(&pool)
            .await
            .unwrap();
        poll_ready(&server, &pool).await;
        let suspended: bool = sqlx::query_scalar("SELECT t.wake_at IS NULL AND te.trial_start = CURRENT_DATE - 40 FROM tenants te JOIN internal.tasks t ON te.controller_task_id = t.task_id WHERE te.tenant = $1")
            .bind(tenant).fetch_one(&pool).await.unwrap();
        assert!(suspended);

        sqlx::query("UPDATE tenants SET trial_start = NULL WHERE tenant = $1")
            .bind(tenant)
            .execute(&pool)
            .await
            .unwrap();
        poll_ready(&server, &pool).await;
        let (Json(state), scheduled, untouched): (Json<TenantControllerState>, bool, bool) = sqlx::query_as(
            "SELECT t.inner_state, t.wake_at > NOW(), te.trial_start IS NULL FROM tenants te JOIN internal.tasks t ON te.controller_task_id = t.task_id WHERE te.tenant = $1")
            .bind(tenant).fetch_one(&pool).await.unwrap();
        assert!(scheduled && untouched);
        assert!(state.free_trial.unwrap().next_check.is_some());
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn failed_trial_check_recovers(pool: sqlx::PgPool) {
        let tenant = "tenantControllerRetry/";
        let bad_client =
            Arc::new(catalog_stats::test_util::connect_emulator("missing-instance").await);
        let bad_server =
            automations::Server::new().register(TenantController::new(None, bad_client));
        sqlx::query("INSERT INTO tenants (tenant) VALUES ($1)")
            .bind(tenant)
            .execute(&pool)
            .await
            .unwrap();
        poll_ready(&bad_server, &pool).await;
        let (Json(mut state), retrying, untouched): (Json<TenantControllerState>, bool, bool) = sqlx::query_as(
            "SELECT t.inner_state, t.wake_at > NOW() + INTERVAL '50 seconds' AND t.wake_at < NOW() + INTERVAL '70 seconds', te.trial_start IS NULL FROM tenants te JOIN internal.tasks t ON te.controller_task_id = t.task_id WHERE te.tenant = $1")
            .bind(tenant).fetch_one(&pool).await.unwrap();
        assert!(retrying && untouched);
        let status = state.free_trial.as_mut().unwrap();
        assert_eq!(status.task_status.failures, 1);
        assert!(
            status
                .task_status
                .last_error
                .as_deref()
                .unwrap()
                .contains("daily usage")
        );
        status.task_status.next_retry = Some(chrono::Utc::now() - chrono::Duration::seconds(1));
        sqlx::query("UPDATE internal.tasks SET inner_state = $2, wake_at = NOW() WHERE task_id = (SELECT controller_task_id FROM tenants WHERE tenant = $1)")
            .bind(tenant).bind(Json(state)).execute(&pool).await.unwrap();

        let client = Arc::new(catalog_stats::test_util::connect_emulator("estuary-local").await);
        catalog_stats::test_util::delete_rows_with_prefix(&client, tenant)
            .await
            .unwrap();
        let server = automations::Server::new().register(TenantController::new(None, client));
        poll_ready(&server, &pool).await;
        let (Json(state), scheduled): (Json<TenantControllerState>, bool) = sqlx::query_as(
            "SELECT t.inner_state, t.wake_at > NOW() AND t.wake_at <= NOW() + INTERVAL '1 day' FROM tenants te JOIN internal.tasks t ON te.controller_task_id = t.task_id WHERE te.tenant = $1")
            .bind(tenant).fetch_one(&pool).await.unwrap();
        let status = state.free_trial.unwrap();
        assert!(scheduled && status.next_check.is_some());
        assert_eq!(status.task_status.failures, 0);
        assert!(status.task_status.next_retry.is_none() && status.task_status.last_error.is_none());
    }
}
