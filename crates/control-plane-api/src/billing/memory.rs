use super::BillingProvider;
use billing_types::TENANT_METADATA_KEY;
use std::sync::Mutex;

#[derive(Debug, Default)]
struct State {
    deleted_customers: std::collections::HashSet<stripe_shared::CustomerId>,
    customers: Vec<stripe_shared::Customer>,
    payment_methods: Vec<(stripe_shared::CustomerId, stripe_shared::PaymentMethod)>,
    invoices: Vec<stripe_shared::Invoice>,
    payment_intents: Vec<stripe_shared::PaymentIntent>,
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
        state.customers.push(stripe_shared::Customer {
            id: id.parse().unwrap(),
            invoice_settings: Some(stripe_shared::InvoiceSettingCustomerSetting {
                default_payment_method: default_pm
                    .map(|pm| stripe_types::Expandable::Id(pm.parse().unwrap())),
                ..billing_types::stripe_fixtures::invoice_setting_customer_setting()
            }),
            metadata: Some(billing_types::tenant_metadata(tenant)),
            ..billing_types::stripe_fixtures::customer()
        });
    }

    pub fn add_payment_method(
        &self,
        customer_id: &str,
        id: &str,
        type_: stripe_shared::PaymentMethodType,
        billing_details: stripe_shared::BillingDetails,
        card: Option<stripe_shared::PaymentMethodCard>,
        us_bank_account: Option<stripe_shared::PaymentMethodUsBankAccount>,
    ) {
        let pm = stripe_shared::PaymentMethod {
            id: id.parse().unwrap(),
            type_,
            billing_details,
            card,
            us_bank_account,
            ..billing_types::stripe_fixtures::payment_method()
        };
        self.state
            .lock()
            .unwrap()
            .payment_methods
            .push((customer_id.parse().unwrap(), pm));
    }

    /// Mark a customer deleted, as Stripe does: it's still retrievable by ID
    /// and marked with Stripe's deleted flag.
    pub fn delete_customer(&self, id: &str) {
        let mut state = self.state.lock().unwrap();
        if let Some(customer) = state.customers.iter().find(|c| c.id.as_str() == id) {
            let id = customer.id.clone();
            state.deleted_customers.insert(id);
        }
    }

    pub fn add_invoice(&self, invoice: stripe_shared::Invoice) {
        self.state.lock().unwrap().invoices.push(invoice);
    }

    pub fn add_payment_intent(&self, pi: stripe_shared::PaymentIntent) {
        self.state.lock().unwrap().payment_intents.push(pi);
    }
}

#[async_trait::async_trait]
impl BillingProvider for InMemoryBillingProvider {
    async fn retrieve_customer(
        &self,
        customer_id: &stripe_shared::CustomerId,
    ) -> anyhow::Result<billing_types::RetrievedCustomer> {
        let mut state = self.state.lock().unwrap();
        state.retrieve_customer_calls += 1;
        if state.deleted_customers.contains(customer_id) {
            return Ok(billing_types::RetrievedCustomer::DeletedCustomer(
                serde_json::from_value(
                    serde_json::json!({"object":"customer","id": customer_id, "deleted":true}),
                )?,
            ));
        }
        state
            .customers
            .iter()
            .find(|c| &c.id == customer_id)
            .cloned()
            .map(billing_types::RetrievedCustomer::Customer)
            .ok_or_else(|| anyhow::anyhow!("customer not found: {customer_id}"))
    }

    async fn create_customer(
        &self,
        tenant: &str,
        email: Option<&str>,
        address: Option<stripe_shared::Address>,
        mut metadata: std::collections::HashMap<String, String>,
    ) -> anyhow::Result<stripe_shared::Customer> {
        let mut state = self.state.lock().unwrap();
        let id = format!("cus_mock_{}", tenant.replace('/', ""));
        // Tenant identity is authoritative even if caller metadata conflicts.
        metadata.insert(TENANT_METADATA_KEY.to_string(), tenant.to_string());
        let customer = stripe_shared::Customer {
            id: id.parse().unwrap(),
            email: email.map(str::to_string),
            address,
            metadata: Some(metadata),
            ..billing_types::stripe_fixtures::customer()
        };
        state.customers.push(customer.clone());
        Ok(customer)
    }

    async fn update_customer_default_payment_method(
        &self,
        customer_id: &stripe_shared::CustomerId,
        payment_method_id: Option<&str>,
    ) -> anyhow::Result<stripe_shared::Customer> {
        let mut state = self.state.lock().unwrap();
        let customer = state
            .customers
            .iter_mut()
            .find(|c| &c.id == customer_id)
            .ok_or_else(|| anyhow::anyhow!("customer not found: {customer_id}"))?;
        let settings = customer
            .invoice_settings
            .get_or_insert_with(billing_types::stripe_fixtures::invoice_setting_customer_setting);
        settings.default_payment_method =
            payment_method_id.map(|id| stripe_types::Expandable::Id(id.parse().unwrap()));
        Ok(customer.clone())
    }

    async fn list_payment_methods(
        &self,
        customer_id: &stripe_shared::CustomerId,
    ) -> anyhow::Result<Vec<stripe_shared::PaymentMethod>> {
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
        _customer_id: &stripe_shared::CustomerId,
        tenant: &str,
    ) -> anyhow::Result<stripe_shared::SetupIntent> {
        let mut state = self.state.lock().unwrap();
        state.setup_intent_counter += 1;
        Ok(stripe_shared::SetupIntent {
            client_secret: Some(format!(
                "seti_mock_{}_secret_test",
                state.setup_intent_counter
            )),
            // Mirror the Stripe impl: the tenant is stamped into metadata.
            metadata: Some(billing_types::tenant_metadata(tenant)),
            ..billing_types::stripe_fixtures::setup_intent()
        })
    }

    async fn get_payment_method(
        &self,
        payment_method_id: &stripe_shared::PaymentMethodId,
    ) -> anyhow::Result<stripe_shared::PaymentMethod> {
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
        payment_method_id: &stripe_shared::PaymentMethodId,
    ) -> anyhow::Result<stripe_shared::PaymentMethod> {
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
        invoice_id: &stripe_shared::InvoiceId,
        _include_default_payment: bool,
    ) -> anyhow::Result<Option<stripe_shared::Invoice>> {
        let state = self.state.lock().unwrap();
        Ok(state
            .invoices
            .iter()
            .find(|invoice| invoice.id.as_ref() == Some(invoice_id))
            .cloned())
    }

    async fn retrieve_payment_intent(
        &self,
        id: &stripe_shared::PaymentIntentId,
    ) -> anyhow::Result<stripe_shared::PaymentIntent> {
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
        customer_id: &stripe_shared::CustomerId,
        email: Option<&str>,
        name: Option<&str>,
        address: Option<stripe_shared::Address>,
    ) -> anyhow::Result<stripe_shared::Customer> {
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
}
