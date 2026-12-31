use crate::{BillingProvider, CUSTOMER_NAME_METADATA_KEY, record_customer_id};
use anyhow::Context;

/// Create a Stripe customer for `tenant` from its billing contact, and record
/// the customer's ID. Everything sent to Stripe is read from the tenant, so a
/// repeated call makes the same request and gets the same customer back. A call
/// that overlaps another can fail, and can then be retried.
pub async fn create_and_record_customer(
    pool: &sqlx::PgPool,
    provider: &dyn BillingProvider,
    tenant: &str,
) -> anyhow::Result<stripe::Customer> {
    let contact = sqlx::query!(
        r#"
        select
            billing_name,
            billing_address as "billing_address: sqlx::types::Json<stripe::Address>"
        from public.tenants
        where tenant = $1
        "#,
        tenant,
    )
    .fetch_optional(pool)
    .await?
    .with_context(|| format!("tenant '{tenant}' does not exist"))?;
    let email = billing_email(pool, tenant).await?;

    // `Customer.name` is the tenant, so the contact's name is kept in metadata.
    let metadata = contact
        .billing_name
        .map(|name| (CUSTOMER_NAME_METADATA_KEY.to_string(), name))
        .into_iter()
        .collect();
    let customer = provider
        .create_customer(
            tenant,
            email.as_deref(),
            contact.billing_address.map(|address| address.0),
            metadata,
        )
        .await?;
    record_customer_id(pool, tenant, &customer.id)
        .await
        .with_context(|| format!("recording created Stripe customer {}", customer.id))?;
    Ok(customer)
}

/// Where to send `tenant`'s invoices: its first billing email, or its earliest
/// active admin's email if it has none.
pub async fn billing_email(pool: &sqlx::PgPool, tenant: &str) -> anyhow::Result<Option<String>> {
    Ok(sqlx::query_scalar!(
        r#"
        select coalesce(
            (select billing_emails[1] from public.tenants where tenant = $1),
            (
                select users.email
                from public.user_grants
                join auth.users on users.id = user_grants.user_id
                where user_grants.object_role = $1
                    and user_grants.capability = 'admin'
                    and users.email is not null
                    and users.deleted_at is null
                    and (users.banned_until is null or users.banned_until <= now())
                    -- A service account's address is synthetic.
                    and not exists (
                        select from internal.service_accounts
                        where service_accounts.user_id = users.id
                    )
                order by users.created_at
                limit 1
            )
        )
        "#,
        tenant,
    )
    .fetch_one(pool)
    .await?)
}
