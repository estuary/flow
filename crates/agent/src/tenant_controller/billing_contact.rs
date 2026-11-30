use std::sync::Arc;

use super::{TaskStatus, Tenant};
use crate::tenant_controller::{outcome::Outcome, retry_backoff};
use anyhow::Context;
use control_plane_api::billing::{BillingProvider, CUSTOMER_NAME_METADATA_KEY};

/// `customer` is the tenant's Stripe customer as retrieved by this poll, which
/// is `None` only if there's no billing provider or a retry isn't due.
pub async fn reconcile(
    status: &mut TaskStatus,
    tenant_row: &Tenant,
    billing_provider: &Option<Arc<dyn BillingProvider>>,
    customer: Option<&anyhow::Result<Option<stripe_shared::Customer>>>,
    now: chrono::DateTime<chrono::Utc>,
) -> anyhow::Result<Outcome> {
    if let Some(next_retry) = status.next_retry {
        if next_retry > now {
            let wait = (next_retry - now)
                .to_std()
                .unwrap_or(std::time::Duration::from_secs(60));
            return Ok(Outcome::Sleep(wait));
        }
    }

    match do_reconcile(tenant_row, billing_provider, customer).await {
        Ok(()) => {
            status.failures = 0;
            status.next_retry = None;
            status.last_error = None;
            Ok(Outcome::Idle)
        }
        Err(err) => {
            status.failures += 1;
            let backoff = retry_backoff(status.failures);
            status.next_retry = Some(now + chrono::Duration::from_std(backoff)?);
            status.last_error = Some(format!("{err:#}"));
            tracing::warn!(
                tenant = %tenant_row.tenant,
                failures = status.failures,
                ?backoff,
                "billing contact reconciliation failed: {err:#}",
            );
            Ok(Outcome::Sleep(backoff))
        }
    }
}

async fn do_reconcile(
    tenant_row: &Tenant,
    billing_provider: &Option<Arc<dyn BillingProvider>>,
    customer: Option<&anyhow::Result<Option<stripe_shared::Customer>>>,
) -> anyhow::Result<()> {
    let (Some(provider), Some(customer)) = (billing_provider, customer) else {
        return Ok(());
    };
    let Some(customer) = customer
        .as_ref()
        .map_err(|err| anyhow::anyhow!("{err:#}"))?
    else {
        return Ok(());
    };

    // An empty email list or NULL name/address leaves the corresponding Stripe
    // value unchanged.
    let desired_email = tenant_row.billing_emails.first().map(String::as_str);
    let desired_name = tenant_row.billing_name.as_deref();
    let desired_address: Option<stripe_shared::Address> = tenant_row
        .billing_address
        .as_ref()
        .map(|v| serde_json::from_value(v.clone()))
        .transpose()
        .context("deserializing stored billing_address")?;

    let current_email = customer.email.as_deref();
    // The billing name lives in customer metadata, not `Customer.name` (the
    // tenant slug). See `StripeBillingProvider::update_customer_billing_profile`.
    let current_name = customer
        .metadata
        .as_ref()
        .and_then(|m| m.get(CUSTOMER_NAME_METADATA_KEY))
        .map(String::as_str);

    let email_mismatch = desired_email.is_some() && desired_email != current_email;
    let name_mismatch = desired_name.is_some() && desired_name != current_name;
    let address_mismatch = match (&desired_address, customer.address.as_ref()) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(desired), Some(current)) => !addresses_match(desired, current),
    };

    if !email_mismatch && !name_mismatch && !address_mismatch {
        return Ok(());
    }

    provider
        .update_customer_billing_profile(&customer.id, desired_email, desired_name, desired_address)
        .await
        .context("updating Stripe customer billing profile")?;

    tracing::info!(
        tenant = %tenant_row.tenant,
        email_changed = email_mismatch,
        name_changed = name_mismatch,
        address_changed = address_mismatch,
        "reconciled billing contact with Stripe",
    );

    Ok(())
}

fn addresses_match(a: &stripe_shared::Address, b: &stripe_shared::Address) -> bool {
    a.line1 == b.line1
        && a.line2 == b.line2
        && a.city == b.city
        && a.state == b.state
        && a.postal_code == b.postal_code
        && a.country == b.country
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use control_plane_api::billing::{
        self, BillingProvider, CUSTOMER_NAME_METADATA_KEY, InMemoryBillingProvider,
    };

    use super::super::{CollectionMethod, PlanKind, Tenant};
    use super::{Outcome, TaskStatus, reconcile};

    const TENANT: &str = "acmeCo/";
    const CUSTOMER_ID: &str = "cus_test";

    fn tenant_row(
        email: Option<&str>,
        name: Option<&str>,
        address: Option<serde_json::Value>,
    ) -> Tenant {
        Tenant {
            tenant: TENANT.to_string(),
            billing_emails: email.into_iter().map(str::to_string).collect(),
            billing_name: name.map(str::to_string),
            billing_address: address,
            plan_kind: PlanKind::SelfServe,
            collection_method: CollectionMethod::ChargeDefaultPaymentMethod,
            trial_start: None,
        }
    }

    fn address(city: &str) -> stripe_shared::Address {
        stripe_shared::Address {
            line1: Some("1 Main St".to_string()),
            city: Some(city.to_string()),
            postal_code: Some("10001".to_string()),
            country: Some("US".to_string()),
            ..billing_types::stripe_fixtures::address()
        }
    }

    // Store an address the way `graphql::billing::contact::BillingAddress`
    // serializes it into the `tenants.billing_address` JSONB column, so the test
    // exercises the same stored-shape -> `stripe_shared::Address` round-trip that
    // `do_reconcile` performs.
    fn stored_address(city: &str) -> serde_json::Value {
        serde_json::json!({
            "line1": "1 Main St",
            "line2": null,
            "city": city,
            "state": null,
            "postal_code": "10001",
            "country": "US",
        })
    }

    // Seed a customer for `TENANT` with the given pre-existing Stripe state.
    async fn customer_with(
        pool: &sqlx::PgPool,
        email: Option<&str>,
        name: Option<&str>,
        address: Option<stripe_shared::Address>,
    ) -> Arc<InMemoryBillingProvider> {
        sqlx::query(
            "insert into tenants (id, tenant, stripe_customer_id) values (internal.id_generator(), $1, $2) on conflict (tenant) do nothing",
        )
        .bind(TENANT)
        .bind(CUSTOMER_ID)
        .execute(pool)
        .await
        .unwrap();
        billing_types::record_customer_id(pool, TENANT, &CUSTOMER_ID.parse().unwrap())
            .await
            .unwrap();

        let provider = InMemoryBillingProvider::new();
        provider.add_customer(TENANT, CUSTOMER_ID, None);
        provider
            .update_customer_billing_profile(&CUSTOMER_ID.parse().unwrap(), email, name, address)
            .await
            .unwrap();
        Arc::new(provider)
    }

    // The test row records `CUSTOMER_ID`, matching production customer lookup.
    async fn run(
        pool: &sqlx::PgPool,
        provider: &Arc<InMemoryBillingProvider>,
        status: &mut TaskStatus,
        row: &Tenant,
    ) -> Outcome {
        let customer = billing::find_customer(pool, provider.as_ref(), TENANT).await;
        let provider: Option<Arc<dyn BillingProvider>> = Some(provider.clone());
        reconcile(status, row, &provider, Some(&customer), chrono::Utc::now())
            .await
            .unwrap()
    }

    async fn current_customer(provider: &InMemoryBillingProvider) -> stripe_shared::Customer {
        match provider
            .retrieve_customer(&CUSTOMER_ID.parse().unwrap())
            .await
            .unwrap()
        {
            billing_types::RetrievedCustomer::Customer(customer) => customer,
            billing_types::RetrievedCustomer::DeletedCustomer(_) => {
                panic!("expected a live customer")
            }
        }
    }

    fn metadata_name(customer: &stripe_shared::Customer) -> Option<&str> {
        customer
            .metadata
            .as_ref()
            .and_then(|m| m.get(CUSTOMER_NAME_METADATA_KEY))
            .map(String::as_str)
    }

    // A NULL billing column means "no desired value": it never counts as a
    // mismatch and is never pushed to Stripe, and a change to one field leaves the
    // others untouched rather than clearing them.
    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn null_db_fields_do_not_clear_stripe(pool: sqlx::PgPool) {
        let provider = customer_with(
            &pool,
            Some("existing@example.com"),
            Some("Existing Name"),
            Some(address("New York")),
        )
        .await;

        // All-NULL desired: no mismatch, no write, existing values intact.
        let baseline = provider.update_billing_profile_call_count();
        let outcome = run(
            &pool,
            &provider,
            &mut TaskStatus::default(),
            &tenant_row(None, None, None),
        )
        .await;
        assert!(matches!(outcome, Outcome::Idle));
        assert_eq!(
            provider.update_billing_profile_call_count() - baseline,
            0,
            "NULL desired values must not trigger a Stripe write",
        );

        // Email-only change: the update passes None for name/address, and the
        // provider's leave-unchanged-on-None contract preserves them.
        let baseline = provider.update_billing_profile_call_count();
        run(
            &pool,
            &provider,
            &mut TaskStatus::default(),
            &tenant_row(Some("new@example.com"), None, None),
        )
        .await;
        assert_eq!(provider.update_billing_profile_call_count() - baseline, 1);

        let customer = current_customer(&provider).await;
        assert_eq!(customer.email.as_deref(), Some("new@example.com"));
        assert_eq!(metadata_name(&customer), Some("Existing Name"));
        assert_eq!(
            customer.address.and_then(|a| a.city),
            Some("New York".to_string()),
        );
    }

    // The billing name is written to and compared against customer metadata rather
    // than `Customer.name`, which Flow sets to the tenant slug.
    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn writes_name_to_metadata_not_customer_name(pool: sqlx::PgPool) {
        let provider = customer_with(&pool, None, None, None).await;

        let baseline = provider.update_billing_profile_call_count();
        run(
            &pool,
            &provider,
            &mut TaskStatus::default(),
            &tenant_row(None, Some("Acme Billing"), None),
        )
        .await;
        assert_eq!(provider.update_billing_profile_call_count() - baseline, 1);

        let customer = current_customer(&provider).await;
        assert_eq!(metadata_name(&customer), Some("Acme Billing"));
        assert_eq!(
            customer.name, None,
            "billing name must not land on Customer.name",
        );
    }

    // A missing Stripe customer (or an unconfigured provider) is a clean no-op
    // that stays Idle, so no retry backoff accrues.
    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn missing_customer_is_idle(pool: sqlx::PgPool) {
        let empty = Arc::new(InMemoryBillingProvider::new());
        let row = tenant_row(Some("new@example.com"), None, None);
        let mut status = TaskStatus::default();

        let outcome = run(&pool, &empty, &mut status, &row).await;
        assert!(matches!(outcome, Outcome::Idle));
        assert_eq!(status.failures, 0);

        // No provider at all is likewise idle.
        let outcome = reconcile(&mut status, &row, &None, None, chrono::Utc::now())
            .await
            .unwrap();
        assert!(matches!(outcome, Outcome::Idle));
    }

    // Address changes are detected field-by-field, and the stored JSONB
    // round-trips into `stripe_shared::Address`. An unchanged address is a no-op.
    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn reconciles_address_changes(pool: sqlx::PgPool) {
        // Changed address -> one write, new value applied.
        let provider = customer_with(&pool, None, None, Some(address("New York"))).await;
        let baseline = provider.update_billing_profile_call_count();
        run(
            &pool,
            &provider,
            &mut TaskStatus::default(),
            &tenant_row(None, None, Some(stored_address("Boston"))),
        )
        .await;
        assert_eq!(provider.update_billing_profile_call_count() - baseline, 1);
        let customer = current_customer(&provider).await;
        assert_eq!(
            customer.address.and_then(|a| a.city),
            Some("Boston".to_string()),
        );

        // Identical address -> no write.
        let provider = customer_with(&pool, None, None, Some(address("Boston"))).await;
        let baseline = provider.update_billing_profile_call_count();
        run(
            &pool,
            &provider,
            &mut TaskStatus::default(),
            &tenant_row(None, None, Some(stored_address("Boston"))),
        )
        .await;
        assert_eq!(
            provider.update_billing_profile_call_count() - baseline,
            0,
            "an unchanged address must not trigger a Stripe write",
        );
    }

    // The retry/backoff state machine: a failure records the failure and schedules
    // a retry; while that retry is pending reconcile short-circuits without
    // touching Stripe; a later success clears the state.
    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn retry_backoff_state_machine(pool: sqlx::PgPool) {
        let provider = customer_with(&pool, None, None, None).await;
        let mut status = TaskStatus::default();

        // A failure (here, an un-deserializable stored address) records a retry.
        let outcome = run(
            &pool,
            &provider,
            &mut status,
            &tenant_row(None, None, Some(serde_json::json!("not an address"))),
        )
        .await;
        assert!(matches!(outcome, Outcome::Sleep(_)));
        assert_eq!(status.failures, 1);
        assert!(status.next_retry.is_some());
        assert!(status.last_error.is_some());

        // While the retry is pending, reconcile does not call do_reconcile: even a
        // real mismatch is left untouched until the backoff elapses.
        let mismatch = tenant_row(Some("new@example.com"), None, None);
        let baseline = provider.update_billing_profile_call_count();
        let outcome = run(&pool, &provider, &mut status, &mismatch).await;
        assert!(matches!(outcome, Outcome::Sleep(_)));
        assert_eq!(provider.update_billing_profile_call_count() - baseline, 0);

        // A success (once the retry window has elapsed) resets the failure state.
        status.next_retry = None;
        let outcome = run(&pool, &provider, &mut status, &mismatch).await;
        assert!(matches!(outcome, Outcome::Idle));
        assert_eq!(status.failures, 0);
        assert!(status.next_retry.is_none());
        assert!(status.last_error.is_none());
    }
}
