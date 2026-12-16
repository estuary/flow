use super::BillingProvider;
use billing_types::TENANT_METADATA_KEY;
use std::sync::Mutex;

#[derive(Debug, Default)]
struct State {
    customers: Vec<stripe::Customer>,
    payment_methods: Vec<(stripe::CustomerId, stripe::PaymentMethod)>,
    invoices: Vec<stripe::Invoice>,
    payment_intents: Vec<stripe::PaymentIntent>,
    coupon_codes: Vec<stripe::PromotionCode>,
    stale_coupon_codes: Option<Vec<stripe::PromotionCode>>,
    setup_intent_counter: u64,
    retrieve_customer_calls: usize,
    update_billing_profile_calls: usize,
}

/// In-memory `BillingProvider` used by tests and local development.
#[derive(Debug, Default)]
pub struct InMemoryBillingProvider {
    state: Mutex<State>,
}

impl InMemoryBillingProvider {
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of `retrieve_customer` calls, letting tests assert which polls
    /// call Stripe.
    pub fn retrieve_customer_call_count(&self) -> usize {
        self.state.lock().unwrap().retrieve_customer_calls
    }

    /// Number of `update_customer_billing_profile` calls, letting tests assert
    /// that an already-synced customer is not needlessly rewritten.
    pub fn update_billing_profile_call_count(&self) -> usize {
        self.state.lock().unwrap().update_billing_profile_calls
    }

    pub fn add_customer(&self, tenant: &str, id: &str, default_pm: Option<&str>) {
        let mut state = self.state.lock().unwrap();
        state.customers.push(stripe::Customer {
            id: id.parse().unwrap(),
            invoice_settings: Some(stripe::InvoiceSettingCustomerSetting {
                default_payment_method: default_pm
                    .map(|pm| stripe::Expandable::Id(pm.parse().unwrap())),
                ..Default::default()
            }),
            metadata: Some(billing_types::tenant_metadata(tenant)),
            ..Default::default()
        });
    }

    pub fn add_payment_method(
        &self,
        customer_id: &str,
        id: &str,
        type_: stripe::PaymentMethodType,
        billing_details: stripe::BillingDetails,
        card: Option<stripe::CardDetails>,
        us_bank_account: Option<stripe::PaymentMethodUsBankAccount>,
    ) {
        let pm = stripe::PaymentMethod {
            id: id.parse().unwrap(),
            type_,
            billing_details,
            card,
            us_bank_account,
            ..Default::default()
        };
        self.state
            .lock()
            .unwrap()
            .payment_methods
            .push((customer_id.parse().unwrap(), pm));
    }

    /// Set a customer's balance in cents. As in Stripe, credit is negative.
    pub fn set_customer_balance(&self, id: &str, balance: i64) {
        let mut state = self.state.lock().unwrap();
        for customer in state.customers.iter_mut().filter(|c| c.id.as_str() == id) {
            customer.balance = Some(balance);
        }
    }

    /// Mark a customer deleted, as Stripe does: it's still retrievable by ID
    /// and marked with Stripe's deleted flag.
    pub fn delete_customer(&self, id: &str) {
        let mut state = self.state.lock().unwrap();
        for customer in state.customers.iter_mut().filter(|c| c.id.as_str() == id) {
            customer.deleted = true;
        }
    }

    pub fn add_invoice(&self, invoice: stripe::Invoice) {
        self.state.lock().unwrap().invoices.push(invoice);
    }

    pub fn add_payment_intent(&self, pi: stripe::PaymentIntent) {
        self.state.lock().unwrap().payment_intents.push(pi);
    }

    pub fn add_coupon_code(&self, coupon_code: stripe::PromotionCode) {
        let mut state = self.state.lock().unwrap();
        state.coupon_codes.push(coupon_code);
    }

    /// Find coupon codes as they are now from here on, so that each request
    /// reads them as if before any other's claim.
    pub fn freeze_coupon_codes(&self) {
        let mut state = self.state.lock().unwrap();
        state.stale_coupon_codes = Some(state.coupon_codes.clone());
    }
}

#[async_trait::async_trait]
impl BillingProvider for InMemoryBillingProvider {
    async fn retrieve_customer(
        &self,
        customer_id: &stripe::CustomerId,
    ) -> anyhow::Result<stripe::Customer> {
        let mut state = self.state.lock().unwrap();
        state.retrieve_customer_calls += 1;
        state
            .customers
            .iter()
            .find(|c| &c.id == customer_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("customer not found: {customer_id}"))
    }

    async fn create_customer(
        &self,
        tenant: &str,
        email: Option<&str>,
        address: Option<stripe::Address>,
        mut metadata: std::collections::HashMap<String, String>,
    ) -> anyhow::Result<stripe::Customer> {
        let mut state = self.state.lock().unwrap();
        let id = format!("cus_mock_{}", tenant.replace('/', ""));
        // Tenant identity is authoritative even if caller metadata conflicts.
        metadata.insert(TENANT_METADATA_KEY.to_string(), tenant.to_string());
        let customer = stripe::Customer {
            id: id.parse().unwrap(),
            email: email.map(str::to_string),
            address,
            metadata: Some(metadata),
            ..Default::default()
        };
        state.customers.push(customer.clone());
        Ok(customer)
    }

    async fn update_customer_default_payment_method(
        &self,
        customer_id: &stripe::CustomerId,
        payment_method_id: Option<&str>,
    ) -> anyhow::Result<stripe::Customer> {
        let mut state = self.state.lock().unwrap();
        let customer = state
            .customers
            .iter_mut()
            .find(|c| &c.id == customer_id)
            .ok_or_else(|| anyhow::anyhow!("customer not found: {customer_id}"))?;
        let settings = customer
            .invoice_settings
            .get_or_insert_with(Default::default);
        settings.default_payment_method =
            payment_method_id.map(|id| stripe::Expandable::Id(id.parse().unwrap()));
        Ok(customer.clone())
    }

    async fn list_payment_methods(
        &self,
        customer_id: &stripe::CustomerId,
    ) -> anyhow::Result<Vec<stripe::PaymentMethod>> {
        let state = self.state.lock().unwrap();
        Ok(state
            .payment_methods
            .iter()
            .filter(|(cid, _)| cid == customer_id)
            .map(|(_, method)| method.clone())
            .collect())
    }

    async fn create_setup_intent(
        &self,
        _customer_id: &stripe::CustomerId,
        tenant: &str,
    ) -> anyhow::Result<stripe::SetupIntent> {
        let mut state = self.state.lock().unwrap();
        state.setup_intent_counter += 1;
        Ok(stripe::SetupIntent {
            client_secret: Some(format!(
                "seti_mock_{}_secret_test",
                state.setup_intent_counter
            )),
            // Mirror the Stripe impl: the tenant is stamped into metadata.
            metadata: Some(billing_types::tenant_metadata(tenant)),
            ..Default::default()
        })
    }

    async fn get_payment_method(
        &self,
        payment_method_id: &stripe::PaymentMethodId,
    ) -> anyhow::Result<stripe::PaymentMethod> {
        let state = self.state.lock().unwrap();
        state
            .payment_methods
            .iter()
            .find(|(_, method)| &method.id == payment_method_id)
            .map(|(_, method)| method.clone())
            .ok_or_else(|| anyhow::anyhow!("payment method not found: {payment_method_id}"))
    }

    async fn detach_payment_method(
        &self,
        payment_method_id: &stripe::PaymentMethodId,
    ) -> anyhow::Result<stripe::PaymentMethod> {
        let mut state = self.state.lock().unwrap();
        let idx = state
            .payment_methods
            .iter()
            .position(|(_, method)| &method.id == payment_method_id)
            .ok_or_else(|| anyhow::anyhow!("payment method not found: {payment_method_id}"))?;
        let (_, method) = state.payment_methods.remove(idx);
        Ok(method)
    }

    async fn retrieve_invoice(
        &self,
        invoice_id: &stripe::InvoiceId,
    ) -> anyhow::Result<Option<stripe::Invoice>> {
        let state = self.state.lock().unwrap();
        Ok(state
            .invoices
            .iter()
            .find(|invoice| &invoice.id == invoice_id)
            .cloned())
    }

    async fn retrieve_payment_intent(
        &self,
        id: &stripe::PaymentIntentId,
    ) -> anyhow::Result<stripe::PaymentIntent> {
        let state = self.state.lock().unwrap();
        state
            .payment_intents
            .iter()
            .find(|pi| &pi.id == id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("payment intent not found: {id}"))
    }

    async fn update_customer_billing_profile(
        &self,
        customer_id: &stripe::CustomerId,
        email: Option<&str>,
        name: Option<&str>,
        address: Option<stripe::Address>,
    ) -> anyhow::Result<stripe::Customer> {
        let mut state = self.state.lock().unwrap();
        state.update_billing_profile_calls += 1;
        let customer = state
            .customers
            .iter_mut()
            .find(|c| &c.id == customer_id)
            .ok_or_else(|| anyhow::anyhow!("customer not found: {customer_id}"))?;
        // Mirror Stripe's update semantics: a `None` argument leaves the field
        // unchanged, and the name lives in metadata rather than `Customer.name`.
        if let Some(email) = email {
            customer.email = Some(email.to_string());
        }
        if let Some(address) = address {
            customer.address = Some(address);
        }
        if let Some(name) = name {
            customer
                .metadata
                .get_or_insert_with(Default::default)
                .insert(
                    billing_types::CUSTOMER_NAME_METADATA_KEY.to_string(),
                    name.to_string(),
                );
        }
        Ok(customer.clone())
    }

    async fn find_active_coupon_code(
        &self,
        code: &str,
    ) -> anyhow::Result<Option<stripe::PromotionCode>> {
        let state = self.state.lock().unwrap();
        let codes = state.stale_coupon_codes.as_ref();
        Ok(codes
            .unwrap_or(&state.coupon_codes)
            .iter()
            .find(|c| c.active && c.code.eq_ignore_ascii_case(code))
            .cloned())
    }

    async fn claim_coupon_code(
        &self,
        id: &stripe::PromotionCodeId,
        tenant: &str,
    ) -> anyhow::Result<bool> {
        let mut state = self.state.lock().unwrap();
        let coupon_code = state
            .coupon_codes
            .iter_mut()
            .find(|c| &c.id == id)
            .ok_or_else(|| anyhow::anyhow!("coupon code not found: {id}"))?;
        let claim = Some(billing_types::tenant_metadata(tenant));
        // Stripe's idempotency key lets only the first tenant repeat its claim.
        if !coupon_code.active {
            return Ok(coupon_code.metadata == claim);
        }
        coupon_code.active = false;
        coupon_code.metadata = claim;
        Ok(true)
    }

    async fn credit_coupon_code(
        &self,
        customer_id: &stripe::CustomerId,
        _id: &stripe::PromotionCodeId,
        usd_cents: i64,
    ) -> anyhow::Result<stripe::CustomerBalanceTransaction> {
        let mut state = self.state.lock().unwrap();
        let customer = state
            .customers
            .iter_mut()
            .find(|c| &c.id == customer_id)
            .ok_or_else(|| anyhow::anyhow!("customer not found: {customer_id}"))?;
        let ending_balance = customer.balance.unwrap_or(0) - usd_cents;
        customer.balance = Some(ending_balance);
        Ok(stripe::CustomerBalanceTransaction {
            amount: -usd_cents,
            currency: stripe::Currency::USD,
            customer: stripe::Expandable::Id(customer_id.clone()),
            ending_balance,
            ..Default::default()
        })
    }
}
