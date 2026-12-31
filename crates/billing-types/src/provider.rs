use std::collections::HashMap;

/// `BillingProvider` is intentionally a narrow seam around outbound Stripe API
/// calls. It is not meant to be a complete billing service boundary, which is
/// why the interface still uses Stripe-native types. Database-backed billing
/// reads live separately under `control_plane_api::billing::db`. Two things
/// combine both: `create_and_record_customer` creates a tenant's customer, and
/// `control_plane_api::billing::customer` resolves its recorded ID for the API.
///
/// This trait exists for two reasons:
/// 1. Keep the Stripe SDK wiring in one place.
/// 2. Make resolver tests deterministic without calling live Stripe.
#[async_trait::async_trait]
pub trait BillingProvider: Send + Sync + std::fmt::Debug {
    /// Retrieve a customer by ID. Stripe returns a deleted customer with
    /// `deleted` set rather than failing.
    async fn retrieve_customer(
        &self,
        customer_id: &stripe::CustomerId,
    ) -> anyhow::Result<stripe::Customer>;

    /// Create a customer named `tenant` with the caller's `metadata`. The implementation sets the tenant entry to `tenant`, replacing any caller value.
    async fn create_customer(
        &self,
        tenant: &str,
        email: Option<&str>,
        address: Option<stripe::Address>,
        metadata: HashMap<String, String>,
    ) -> anyhow::Result<stripe::Customer>;

    async fn update_customer_default_payment_method(
        &self,
        customer_id: &stripe::CustomerId,
        payment_method_id: Option<&str>,
    ) -> anyhow::Result<stripe::Customer>;

    async fn list_payment_methods(
        &self,
        customer_id: &stripe::CustomerId,
    ) -> anyhow::Result<Vec<stripe::PaymentMethod>>;

    /// Create a SetupIntent for `customer_id`, stamping `tenant` into the
    /// SetupIntent's metadata. The `setup_intent.succeeded` webhook echoes that
    /// metadata back, which is how the webhook handler recovers the tenant
    /// without a second Stripe lookup (see `control_plane_api::server::public::stripe_webhooks`).
    async fn create_setup_intent(
        &self,
        customer_id: &stripe::CustomerId,
        tenant: &str,
    ) -> anyhow::Result<stripe::SetupIntent>;

    async fn get_payment_method(
        &self,
        payment_method_id: &stripe::PaymentMethodId,
    ) -> anyhow::Result<stripe::PaymentMethod>;

    async fn detach_payment_method(
        &self,
        payment_method_id: &stripe::PaymentMethodId,
    ) -> anyhow::Result<stripe::PaymentMethod>;

    /// Retrieve an invoice by ID, or `None` if it no longer exists in Stripe.
    async fn retrieve_invoice(
        &self,
        invoice_id: &stripe::InvoiceId,
    ) -> anyhow::Result<Option<stripe::Invoice>>;

    async fn retrieve_payment_intent(
        &self,
        id: &stripe::PaymentIntentId,
    ) -> anyhow::Result<stripe::PaymentIntent>;

    async fn update_customer_billing_profile(
        &self,
        customer_id: &stripe::CustomerId,
        email: Option<&str>,
        name: Option<&str>,
        address: Option<stripe::Address>,
    ) -> anyhow::Result<stripe::Customer>;

    /// Find the active coupon code with this case-insensitive text. Stripe
    /// deactivates a code when it or its coupon expires.
    async fn find_active_coupon_code(
        &self,
        code: &str,
    ) -> anyhow::Result<Option<stripe::PromotionCode>>;

    /// Deactivate a coupon code and stamp `tenant` into its metadata.
    /// Returns false if another tenant claimed it first.
    async fn claim_coupon_code(
        &self,
        id: &stripe::PromotionCodeId,
        tenant: &str,
    ) -> anyhow::Result<bool>;

    /// Credit `usd_cents` to the customer's balance for a coupon code, whose
    /// ID is recorded under `COUPON_CODE_METADATA_KEY`.
    async fn credit_coupon_code(
        &self,
        customer_id: &stripe::CustomerId,
        id: &stripe::PromotionCodeId,
        usd_cents: i64,
    ) -> anyhow::Result<stripe::CustomerBalanceTransaction>;
}

pub fn default_payment_method_id(customer: &stripe::Customer) -> Option<String> {
    customer
        .invoice_settings
        .as_ref()
        .and_then(|s| s.default_payment_method.as_ref())
        .map(|e| e.id().to_string())
}
