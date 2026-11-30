//! Resolution of a tenant's Stripe customer.
//!
//! Customer identity comes only from `tenants.stripe_customer_id`. A NULL ID
//! means no customer is recorded; callers do not search Stripe metadata.

use super::BillingProvider;
use anyhow::Context;
use std::collections::HashMap;

/// The tenant's Stripe customer, or `None` if it has none. A recorded customer
/// that was deleted in Stripe is also `None`.
pub async fn find_customer(
    pool: &sqlx::PgPool,
    provider: &dyn BillingProvider,
    tenant: &str,
) -> anyhow::Result<Option<stripe_shared::Customer>> {
    match lookup(pool, provider, tenant).await? {
        Some(billing_types::RetrievedCustomer::Customer(customer)) => Ok(Some(customer)),
        Some(billing_types::RetrievedCustomer::DeletedCustomer(customer)) => {
            tracing::warn!(tenant, customer_id = %customer.id, "recorded Stripe customer is deleted");
            Ok(None)
        }
        None => Ok(None),
    }
}

pub async fn require_customer(
    pool: &sqlx::PgPool,
    provider: &dyn BillingProvider,
    tenant: &str,
) -> anyhow::Result<stripe_shared::Customer> {
    find_customer(pool, provider, tenant)
        .await?
        .ok_or_else(|| anyhow::anyhow!("no Stripe customer exists for tenant '{tenant}'"))
}

/// The tenant's Stripe customer, creating and recording one if it has none.
/// A recorded customer that was deleted in Stripe is an error rather than
/// being replaced, as that's a decision for an operator.
pub async fn find_or_create_customer(
    pool: &sqlx::PgPool,
    provider: &dyn BillingProvider,
    tenant: &str,
    email: &str,
    full_name: Option<&str>,
    billing_name: Option<&str>,
    address: Option<stripe_shared::Address>,
) -> anyhow::Result<stripe_shared::Customer> {
    match lookup(pool, provider, tenant).await? {
        Some(billing_types::RetrievedCustomer::DeletedCustomer(customer)) => anyhow::bail!(
            "Stripe customer {} of tenant '{tenant}' is deleted; \
             clear tenants.stripe_customer_id to create a new customer",
            customer.id
        ),
        Some(billing_types::RetrievedCustomer::Customer(customer)) => return Ok(customer),
        None => {
            let mut metadata =
                HashMap::from([("created_by_user_email".to_string(), email.to_string())]);
            if let Some(name) = full_name {
                metadata.insert("created_by_user_name".to_string(), name.to_string());
            }
            // The billing-contact name is stored in metadata, not `Customer.name`; see
            // `update_customer_billing_profile`. Set it at creation alongside email and
            // address so a contact captured before the customer existed is reflected,
            // rather than waiting for the tenant controller to observe a later edit.
            if let Some(name) = billing_name {
                metadata.insert(
                    billing_types::CUSTOMER_NAME_METADATA_KEY.to_string(),
                    name.to_string(),
                );
            }
            let customer = provider
                .create_customer(tenant, Some(email), address, metadata)
                .await?;
            billing_types::record_customer_id(pool, tenant, &customer.id)
                .await
                .with_context(|| format!("recording created Stripe customer {}", customer.id))?;
            Ok(customer)
        }
    }
}

async fn lookup(
    pool: &sqlx::PgPool,
    provider: &dyn BillingProvider,
    tenant: &str,
) -> anyhow::Result<Option<billing_types::RetrievedCustomer>> {
    let Some(id) = sqlx::query_scalar!(
        r#"select stripe_customer_id from public.tenants where tenant = $1"#,
        tenant,
    )
    .fetch_optional(pool)
    .await?
    .flatten() else {
        return Ok(None);
    };
    let customer_id: stripe_shared::CustomerId = id
        .parse()
        .with_context(|| format!("invalid recorded Stripe customer ID {id}"))?;
    let customer = provider
        .retrieve_customer(&customer_id)
        .await
        .with_context(|| format!("retrieving Stripe customer {customer_id}"))?;
    Ok(Some(customer))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::billing::InMemoryBillingProvider;

    const TENANT: &str = "acmeCo/";

    async fn insert_tenant(pool: &sqlx::PgPool, customer_id: Option<&str>) {
        sqlx::query(
            "insert into tenants (id, tenant, stripe_customer_id) values (internal.id_generator(), $1, $2)",
        )
            .bind(TENANT)
            .bind(customer_id)
            .execute(pool)
            .await
            .unwrap();
    }

    async fn recorded(pool: &sqlx::PgPool) -> Option<String> {
        sqlx::query_scalar("select stripe_customer_id from tenants where tenant = $1")
            .bind(TENANT)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn missing_id_does_not_search_or_adopt(pool: sqlx::PgPool) {
        insert_tenant(&pool, None).await;
        let provider = InMemoryBillingProvider::new();
        provider.add_customer(TENANT, "cus_unrecorded", None);

        assert!(lookup(&pool, &provider, TENANT).await.unwrap().is_none());
        assert!(
            find_customer(&pool, &provider, TENANT)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(recorded(&pool).await, None);
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn recorded_customer_is_retrieved_and_deleted_is_not_replaced(pool: sqlx::PgPool) {
        insert_tenant(&pool, Some("cus_recorded")).await;
        let provider = InMemoryBillingProvider::new();
        provider.add_customer("otherCo/", "cus_recorded", None);
        provider.add_customer(TENANT, "cus_metadata_match", None);

        let found = find_customer(&pool, &provider, TENANT)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.id.as_str(), "cus_recorded");

        provider.delete_customer("cus_recorded");
        assert!(
            find_customer(&pool, &provider, TENANT)
                .await
                .unwrap()
                .is_none()
        );
        let err = find_or_create_customer(&pool, &provider, TENANT, "a@b.test", None, None, None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("is deleted"), "{err:#}");
        assert_eq!(recorded(&pool).await.as_deref(), Some("cus_recorded"));
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn created_customer_is_recorded(pool: sqlx::PgPool) {
        let err =
            billing_types::record_customer_id(&pool, TENANT, &"cus_recorded".parse().unwrap())
                .await
                .unwrap_err();
        assert_eq!(err.to_string(), format!("tenant '{TENANT}' does not exist"));

        insert_tenant(&pool, None).await;
        let provider = InMemoryBillingProvider::new();

        let address = stripe_shared::Address {
            line1: Some("1 Billing Way".to_string()),
            ..billing_types::stripe_fixtures::address()
        };
        let created = find_or_create_customer(
            &pool,
            &provider,
            TENANT,
            "billing@example.test",
            Some("Billing User"),
            Some("Accounts Payable"),
            Some(address),
        )
        .await
        .unwrap();
        assert_eq!(created.email.as_deref(), Some("billing@example.test"));
        assert_eq!(
            created.address.as_ref().and_then(|a| a.line1.as_deref()),
            Some("1 Billing Way")
        );
        let metadata = created.metadata.as_ref().unwrap();
        assert_eq!(
            metadata
                .get(billing_types::TENANT_METADATA_KEY)
                .map(String::as_str),
            Some(TENANT)
        );
        assert_eq!(
            metadata.get("created_by_user_email").map(String::as_str),
            Some("billing@example.test")
        );
        assert_eq!(
            metadata.get("created_by_user_name").map(String::as_str),
            Some("Billing User")
        );
        assert_eq!(
            metadata
                .get(billing_types::CUSTOMER_NAME_METADATA_KEY)
                .map(String::as_str),
            Some("Accounts Payable")
        );
        assert_eq!(recorded(&pool).await.as_deref(), Some(created.id.as_str()));

        // A conflicting customer is never recorded over the existing one.
        let err = billing_types::record_customer_id(&pool, TENANT, &"cus_other".parse().unwrap())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("is billed to"), "{err:#}");
        assert_eq!(recorded(&pool).await.as_deref(), Some(created.id.as_str()));
    }
}
