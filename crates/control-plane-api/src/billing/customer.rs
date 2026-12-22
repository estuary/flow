//! Resolution of a tenant's Stripe customer.
//!
//! Customer identity comes only from `tenants.stripe_customer_id`. A NULL ID
//! means no customer is recorded; callers do not search Stripe metadata.

use super::BillingProvider;
use anyhow::Context;

/// The tenant's Stripe customer, or `None` if it has none. A recorded customer
/// that was deleted in Stripe is also `None`.
pub async fn find_customer(
    pool: &sqlx::PgPool,
    provider: &dyn BillingProvider,
    tenant: &str,
) -> anyhow::Result<Option<stripe::Customer>> {
    let Some(customer) = lookup(pool, provider, tenant).await? else {
        return Ok(None);
    };
    if customer.deleted {
        tracing::warn!(tenant, customer_id = %customer.id, "recorded Stripe customer is deleted");
        Ok(None)
    } else {
        Ok(Some(customer))
    }
}

pub async fn require_customer(
    pool: &sqlx::PgPool,
    provider: &dyn BillingProvider,
    tenant: &str,
) -> anyhow::Result<stripe::Customer> {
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
) -> anyhow::Result<stripe::Customer> {
    match lookup(pool, provider, tenant).await? {
        Some(customer) if customer.deleted => anyhow::bail!(
            "Stripe customer {} of tenant '{tenant}' is deleted; \
             clear tenants.stripe_customer_id to create a new customer",
            customer.id
        ),
        Some(customer) => Ok(customer),
        None => billing_types::create_and_record_customer(pool, provider, tenant).await,
    }
}

async fn lookup(
    pool: &sqlx::PgPool,
    provider: &dyn BillingProvider,
    tenant: &str,
) -> anyhow::Result<Option<stripe::Customer>> {
    let Some(id) = sqlx::query_scalar!(
        r#"select stripe_customer_id from public.tenants where tenant = $1"#,
        tenant,
    )
    .fetch_optional(pool)
    .await?
    .flatten() else {
        return Ok(None);
    };
    let customer_id: stripe::CustomerId = id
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
        let err = find_or_create_customer(&pool, &provider, TENANT)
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
        sqlx::query(
            r#"update tenants set billing_emails = '{billing@example.test,cc@example.test}',
                billing_name = 'Accounts Payable', billing_address = '{"line1": "1 Billing Way"}'"#,
        )
        .execute(&pool)
        .await
        .unwrap();
        let provider = InMemoryBillingProvider::new();
        let created = find_or_create_customer(&pool, &provider, TENANT)
            .await
            .unwrap();
        assert_eq!(created.email.as_deref(), Some("billing@example.test"));
        assert_eq!(
            created.address.as_ref().and_then(|a| a.line1.as_deref()),
            Some("1 Billing Way")
        );
        assert_eq!(
            created.metadata,
            Some(std::collections::HashMap::from([
                (
                    billing_types::TENANT_METADATA_KEY.to_string(),
                    TENANT.to_string()
                ),
                (
                    billing_types::CUSTOMER_NAME_METADATA_KEY.to_string(),
                    "Accounts Payable".to_string()
                ),
            ]))
        );
        assert_eq!(recorded(&pool).await.as_deref(), Some(created.id.as_str()));

        // A conflicting customer is never recorded over the existing one.
        let err = billing_types::record_customer_id(&pool, TENANT, &"cus_other".parse().unwrap())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("is billed to"), "{err:#}");
        assert_eq!(recorded(&pool).await.as_deref(), Some(created.id.as_str()));
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn billing_email_falls_back_to_the_earliest_active_admin(pool: sqlx::PgPool) {
        insert_tenant(&pool, None).await;
        let billing_email = || billing_types::billing_email(&pool, TENANT);
        assert_eq!(billing_email().await.unwrap(), None);

        sqlx::raw_sql(
            r#"
            insert into auth.users (id, email, created_at) values
                ('11111111-1111-1111-1111-111111111111', 'bot@example.test', '2026-01-01'),
                ('22222222-2222-2222-2222-222222222222', 'reader@example.test', '2026-01-02'),
                ('33333333-3333-3333-3333-333333333333', 'first@example.test', '2026-01-03'),
                ('44444444-4444-4444-4444-444444444444', 'second@example.test', '2026-01-04');
            insert into auth.users (id, email, created_at, banned_until, deleted_at) values
                ('55555555-5555-5555-5555-555555555555', 'banned@example.test', '2025-12-01', now() + interval '1 day', null),
                ('66666666-6666-6666-6666-666666666666', 'deleted@example.test', '2025-12-02', null, now());
            update auth.users set banned_until = now() - interval '1 day' where email = 'first@example.test';
            insert into internal.service_accounts (user_id, catalog_name, created_by) values
                ('11111111-1111-1111-1111-111111111111', 'acmeCo/bot', '33333333-3333-3333-3333-333333333333');
            insert into user_grants (user_id, object_role, capability) values
                ('55555555-5555-5555-5555-555555555555', 'acmeCo/', 'admin'),
                ('66666666-6666-6666-6666-666666666666', 'acmeCo/', 'admin'),
                ('11111111-1111-1111-1111-111111111111', 'acmeCo/', 'admin'),
                ('22222222-2222-2222-2222-222222222222', 'acmeCo/', 'read'),
                ('44444444-4444-4444-4444-444444444444', 'acmeCo/', 'admin'),
                ('33333333-3333-3333-3333-333333333333', 'acmeCo/', 'admin');
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(
            billing_email().await.unwrap().as_deref(),
            Some("first@example.test")
        );

        sqlx::query("update tenants set billing_emails = '{billing@example.test}'")
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            billing_email().await.unwrap().as_deref(),
            Some("billing@example.test")
        );
    }
}
