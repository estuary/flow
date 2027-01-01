use serde::{Deserialize, Serialize};
use std::collections::HashMap;

mod calculate;
mod db;
pub mod invoices;
mod provider;
mod stripe_impl;
pub(crate) use calculate::{Adjustment, BillingTerms, DailyUsage, calculate};
pub use calculate::{Invoice, InvoiceUsage, LineItem};
pub use db::record_customer_id;
pub use provider::{BillingProvider, default_payment_method_id};
pub use stripe_impl::StripeBillingProvider;

pub const TENANT_METADATA_KEY: &str = "estuary.dev/tenant_name";
// The human billing-contact name is stored under this customer-metadata key
// rather than Stripe's `Customer.name`, which holds the tenant slug.
pub const CUSTOMER_NAME_METADATA_KEY: &str = "estuary.dev/customer_name";
const INVOICE_TYPE_KEY: &str = "estuary.dev/invoice_type";
const BILLING_PERIOD_START_KEY: &str = "estuary.dev/period_start";
const BILLING_PERIOD_END_KEY: &str = "estuary.dev/period_end";
/// Read by Taxwire to decide whether an invoice is taxed: the date its usage or contract term began.
const TAXWIRE_SERVICE_START_KEY: &str = "taxwire_service_start";

#[derive(
    Debug,
    Clone,
    Copy,
    Eq,
    PartialEq,
    Hash,
    Serialize,
    Deserialize,
    sqlx::Type,
    strum::Display,
    strum::EnumString,
)]
#[cfg_attr(
    feature = "async-graphql",
    derive(async_graphql::Enum),
    graphql(rename_items = "SCREAMING_SNAKE_CASE")
)]
#[serde(rename_all = "snake_case")]
#[sqlx(type_name = "text")]
#[sqlx(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum InvoiceType {
    Final,
    Preview,
    Manual,
}

/// Build the Stripe metadata map that stamps a tenant onto a tenant-scoped
/// object — the SetupIntent created for `setBillingPaymentMethod`. The
/// `setup_intent.succeeded` webhook recovers
/// the tenant from exactly this map. Centralizing construction here keeps
/// `TENANT_METADATA_KEY` in one place and gives us a single spot to add further
/// tenant-scoped metadata fields later; callers needing extra keys start from
/// this map and `insert` onto it.
pub fn tenant_metadata(tenant: &str) -> HashMap<String, String> {
    HashMap::from([(TENANT_METADATA_KEY.to_string(), tenant.to_string())])
}

/// Deterministic Stripe Idempotency-Key for `Customer::create` calls. Using the
/// tenant name collapses concurrent or retried creations across processes within
/// Stripe's 24-hour idempotency window.
pub fn customer_create_idempotency_key(tenant: &str) -> String {
    format!("flow-customer-create:{tenant}")
}

/// Tenant, bill type, and billing period attached to a Flow invoice in Stripe.
/// These fields support historical backfill matching.
/// The bill's `stripe_invoice_id` records its invoice identity.
/// Manual bill dates can be edited; publishing refreshes a draft's metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvoiceMetadata {
    pub tenant: String,
    pub invoice_type: InvoiceType,
    pub period_start: String,
    pub period_end: String,
}

impl InvoiceMetadata {
    pub fn to_metadata_map(&self) -> HashMap<String, String> {
        HashMap::from([
            (TENANT_METADATA_KEY.to_string(), self.tenant.clone()),
            (INVOICE_TYPE_KEY.to_string(), self.invoice_type.to_string()),
            (
                BILLING_PERIOD_START_KEY.to_string(),
                self.period_start.clone(),
            ),
            (BILLING_PERIOD_END_KEY.to_string(), self.period_end.clone()),
            (
                TAXWIRE_SERVICE_START_KEY.to_string(),
                self.period_start.clone(),
            ),
        ])
    }

    /// Metadata for updating a draft which has `existing` metadata.
    ///
    /// The period start is the wrong service start for a later installment of a contract, or for a contract signed after it began. Those are corrected by hand in Stripe, so a service start that differs from the draft's period start is left out of the update, and Stripe keeps it.
    pub fn to_update_metadata_map(
        &self,
        existing: &HashMap<String, String>,
    ) -> HashMap<String, String> {
        let mut map = self.to_metadata_map();
        let service_start = existing.get(TAXWIRE_SERVICE_START_KEY);
        if service_start.is_some() && service_start != existing.get(BILLING_PERIOD_START_KEY) {
            map.remove(TAXWIRE_SERVICE_START_KEY);
        }
        map
    }
}

/// This represents the payment type that's used within our tenants table.
#[derive(
    serde::Serialize,
    serde::Deserialize,
    Debug,
    Clone,
    PartialEq,
    PartialOrd,
    Eq,
    Ord,
    Hash,
    Copy,
    sqlx::Type,
)]
#[sqlx(type_name = "payment_provider_type", rename_all = "snake_case")]
pub enum PaymentProvider {
    Stripe,
    External,
    AwsMarketplace,
    GcpMarketplace,
    SnowflakeMarketplace,
}

/// Billing arrangement of the tenant: `tenants.plan_kind`.
#[derive(
    serde::Serialize, serde::Deserialize, Debug, Clone, Copy, PartialEq, Eq, Hash, sqlx::Type,
)]
#[sqlx(type_name = "plan_kind_type", rename_all = "snake_case")]
pub enum PlanKind {
    SelfServe,
    Contract,
    Internal,
}

/// How usage-based invoices are collected.
#[derive(
    serde::Serialize, serde::Deserialize, Debug, Clone, Copy, PartialEq, Eq, Hash, sqlx::Type,
)]
#[cfg_attr(
    feature = "async-graphql",
    derive(async_graphql::Enum),
    graphql(rename_items = "SCREAMING_SNAKE_CASE")
)]
#[sqlx(type_name = "collection_method_type", rename_all = "snake_case")]
pub enum CollectionMethod {
    ChargeDefaultPaymentMethod,
    SendInvoice,
}

/// Exclusive end of a one-month trial, using the last day when the next month is shorter.
pub fn trial_end(trial_start: chrono::NaiveDate) -> chrono::NaiveDate {
    trial_start
        .checked_add_months(chrono::Months::new(1))
        .expect("trial end is within the representable range")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tenant_metadata_carries_tenant() {
        assert_eq!(
            tenant_metadata("acme/widgets"),
            HashMap::from([(
                "estuary.dev/tenant_name".to_string(),
                "acme/widgets".to_string()
            )])
        );
    }

    #[test]
    fn draft_updates_keep_a_corrected_service_start() {
        let bill = |period_start: &str| InvoiceMetadata {
            tenant: "acmeCo/".to_string(),
            invoice_type: InvoiceType::Manual,
            period_start: period_start.to_string(),
            period_end: "2027-06-14".to_string(),
        };
        let drafted = bill("2027-03-15").to_metadata_map();
        assert_eq!(drafted["taxwire_service_start"], "2027-03-15");

        let mut corrected = drafted.clone();
        corrected.insert("taxwire_service_start".into(), "2026-12-15".into());
        let mut without = drafted.clone();
        without.remove("taxwire_service_start");

        // The bill's start date is edited from 2027-03-15 to 2027-03-20 after its invoice is drafted.
        for (existing, sent) in [
            (drafted, Some("2027-03-20")),
            (without, Some("2027-03-20")),
            (corrected, None),
        ] {
            let update = bill("2027-03-20").to_update_metadata_map(&existing);
            assert_eq!(
                update.get("taxwire_service_start").map(String::as_str),
                sent
            );
            assert_eq!(update["estuary.dev/period_start"], "2027-03-20");
        }
    }

    #[test]
    fn customer_create_idempotency_key_format() {
        // Same input must produce the same key across processes for cross-call
        // idempotency to work; the prefix namespaces it from future deterministic
        // keys for other Stripe writes.
        assert_eq!(
            customer_create_idempotency_key("acme/widgets"),
            "flow-customer-create:acme/widgets"
        );
        assert_eq!(
            customer_create_idempotency_key("acme/widgets"),
            customer_create_idempotency_key("acme/widgets"),
        );
    }
}
