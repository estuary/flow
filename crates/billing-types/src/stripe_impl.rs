use super::BillingProvider;
use crate::{customer_create_idempotency_key, tenant_metadata};
use anyhow::Context;
use std::collections::HashMap;

/// Production `BillingProvider` backed by the Stripe API.
#[derive(Clone)]
pub struct StripeBillingProvider {
    client: stripe::Client,
}

// Manual impl: `stripe::Client` doesn't derive `Debug`, and we wouldn't want
// it formatted anyway since it holds the API key. `BillingProvider` requires
// `Debug` so this stub satisfies the bound without leaking the secret.
impl std::fmt::Debug for StripeBillingProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StripeBillingProvider")
            .finish_non_exhaustive()
    }
}

impl StripeBillingProvider {
    pub fn new(api_key: String) -> Self {
        Self::from_client(
            stripe::Client::new(api_key)
                .with_strategy(stripe::RequestStrategy::ExponentialBackoff(4)),
        )
    }

    pub fn from_client(client: stripe::Client) -> Self {
        Self { client }
    }
}

#[async_trait::async_trait]
impl BillingProvider for StripeBillingProvider {
    #[tracing::instrument(name = "stripe.retrieve_customer", skip_all, fields(%customer_id))]
    async fn retrieve_customer(
        &self,
        customer_id: &stripe::CustomerId,
    ) -> anyhow::Result<stripe::Customer> {
        Ok(stripe::Customer::retrieve(&self.client, customer_id, &[]).await?)
    }

    #[tracing::instrument(name = "stripe.create_customer", skip_all, fields(%tenant))]
    async fn create_customer(
        &self,
        tenant: &str,
        email: Option<&str>,
        address: Option<stripe::Address>,
        mut metadata: HashMap<String, String>,
    ) -> anyhow::Result<stripe::Customer> {
        metadata.insert(crate::TENANT_METADATA_KEY.to_string(), tenant.to_string());
        let description = format!("Represents the billing entity for Flow tenant '{tenant}'");
        // Two near-simultaneous `find_or_create_customer` calls can both find
        // no customer and both create one. Pinning a deterministic
        // Idempotency-Key per tenant collapses them, and retries, inside
        // Stripe's 24h idempotency window.
        let client = self
            .client
            .clone()
            .with_strategy(stripe::RequestStrategy::Idempotent(
                customer_create_idempotency_key(tenant),
            ));
        Ok(stripe::Customer::create(
            &client,
            stripe::CreateCustomer {
                email,
                name: Some(tenant),
                address,
                description: Some(&description),
                metadata: Some(metadata),
                ..Default::default()
            },
        )
        .await?)
    }

    #[tracing::instrument(name = "stripe.update_customer_default_payment_method", skip_all, fields(%customer_id))]
    async fn update_customer_default_payment_method(
        &self,
        customer_id: &stripe::CustomerId,
        payment_method_id: Option<&str>,
    ) -> anyhow::Result<stripe::Customer> {
        let customer = stripe::Customer::update(
            &self.client,
            customer_id,
            stripe::UpdateCustomer {
                invoice_settings: Some(stripe::CustomerInvoiceSettings {
                    default_payment_method: payment_method_id.map(str::to_string),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await?;
        Ok(customer)
    }

    #[tracing::instrument(name = "stripe.list_payment_methods", skip_all, fields(%customer_id))]
    async fn list_payment_methods(
        &self,
        customer_id: &stripe::CustomerId,
    ) -> anyhow::Result<Vec<stripe::PaymentMethod>> {
        let list = stripe::Customer::retrieve_payment_methods(
            &self.client,
            customer_id,
            stripe::CustomerPaymentMethodRetrieval::default(),
        )
        .await?;
        Ok(list.data)
    }

    #[tracing::instrument(name = "stripe.create_setup_intent", skip_all, fields(%customer_id))]
    async fn create_setup_intent(
        &self,
        customer_id: &stripe::CustomerId,
        tenant: &str,
    ) -> anyhow::Result<stripe::SetupIntent> {
        let si = stripe::SetupIntent::create(
            &self.client,
            stripe::CreateSetupIntent {
                customer: Some(customer_id.clone()),
                description: Some("Store your payment details"),
                // The tenant travels on the SetupIntent so the
                // `setup_intent.succeeded` webhook can resolve it from the event
                // payload alone, without a follow-up customer lookup.
                metadata: Some(tenant_metadata(tenant)),
                automatic_payment_methods: Some(stripe::CreateSetupIntentAutomaticPaymentMethods {
                    enabled: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await?;
        Ok(si)
    }

    #[tracing::instrument(name = "stripe.get_payment_method", skip_all, fields(%payment_method_id))]
    async fn get_payment_method(
        &self,
        payment_method_id: &stripe::PaymentMethodId,
    ) -> anyhow::Result<stripe::PaymentMethod> {
        let pm = stripe::PaymentMethod::retrieve(&self.client, payment_method_id, &[]).await?;
        Ok(pm)
    }

    #[tracing::instrument(name = "stripe.detach_payment_method", skip_all, fields(%payment_method_id))]
    async fn detach_payment_method(
        &self,
        payment_method_id: &stripe::PaymentMethodId,
    ) -> anyhow::Result<stripe::PaymentMethod> {
        let pm = stripe::PaymentMethod::detach(&self.client, payment_method_id).await?;
        Ok(pm)
    }

    #[tracing::instrument(name = "stripe.retrieve_invoice", skip_all, fields(%invoice_id))]
    async fn retrieve_invoice(
        &self,
        invoice_id: &stripe::InvoiceId,
    ) -> anyhow::Result<Option<stripe::Invoice>> {
        match stripe::Invoice::retrieve(&self.client, invoice_id, &[]).await {
            Ok(invoice) => Ok(Some(invoice)),
            Err(stripe::StripeError::Stripe(err)) if err.http_status == 404 => Ok(None),
            Err(err) => Err(err).with_context(|| format!("retrieving Stripe invoice {invoice_id}")),
        }
    }

    #[tracing::instrument(name = "stripe.retrieve_payment_intent", skip_all, fields(payment_intent_id = %id))]
    async fn retrieve_payment_intent(
        &self,
        id: &stripe::PaymentIntentId,
    ) -> anyhow::Result<stripe::PaymentIntent> {
        let pi = stripe::PaymentIntent::retrieve(&self.client, id, &["latest_charge"]).await?;
        Ok(pi)
    }

    #[tracing::instrument(name = "stripe.update_customer_billing_profile", skip_all, fields(%customer_id))]
    async fn update_customer_billing_profile(
        &self,
        customer_id: &stripe::CustomerId,
        email: Option<&str>,
        name: Option<&str>,
        address: Option<stripe::Address>,
    ) -> anyhow::Result<stripe::Customer> {
        // The human billing name is written to customer metadata, not Stripe's
        // `Customer.name`, which holds the tenant slug.
        // TODO(billing): move the name back onto `Customer.name` and retire
        // this metadata field.
        let metadata = name.map(|name| {
            std::collections::HashMap::from([(
                crate::CUSTOMER_NAME_METADATA_KEY.to_string(),
                name.to_string(),
            )])
        });
        let customer = stripe::Customer::update(
            &self.client,
            customer_id,
            stripe::UpdateCustomer {
                email,
                address,
                metadata,
                ..Default::default()
            },
        )
        .await?;
        Ok(customer)
    }
}
