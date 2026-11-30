use super::BillingProvider;
use crate::{customer_create_idempotency_key, tenant_metadata};
use anyhow::Context;
use std::collections::HashMap;
use stripe::StripeRequest;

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
            stripe::ClientBuilder::new(api_key)
                .request_strategy(stripe::RequestStrategy::ExponentialBackoff(4))
                .build()
                .expect("valid Stripe client configuration"),
        )
    }

    pub fn from_client(client: stripe::Client) -> Self {
        Self { client }
    }
}

#[async_trait::async_trait]
impl BillingProvider for StripeBillingProvider {
    async fn retrieve_customer(
        &self,
        customer_id: &stripe_shared::CustomerId,
    ) -> anyhow::Result<crate::RetrievedCustomer> {
        Ok(
            stripe_core::customer::RetrieveCustomer::new(customer_id.clone())
                .send(&self.client)
                .await?,
        )
    }

    async fn create_customer(
        &self,
        tenant: &str,
        email: Option<&str>,
        address: Option<stripe_shared::Address>,
        mut metadata: HashMap<String, String>,
    ) -> anyhow::Result<stripe_shared::Customer> {
        metadata.insert(crate::TENANT_METADATA_KEY.to_string(), tenant.to_string());
        let description = format!("Represents the billing entity for Flow tenant '{tenant}'");
        // Two near-simultaneous `find_or_create_customer` calls can both find
        // no customer and both create one. Pinning a deterministic
        // Idempotency-Key per tenant collapses them, and retries, inside
        // Stripe's 24h idempotency window.
        let mut request = stripe_core::customer::CreateCustomer::new()
            .name(tenant)
            .description(description)
            .metadata(metadata);
        if let Some(email) = email {
            request = request.email(email);
        }
        if let Some(address) = address {
            request = request.address(customer_address(address));
        }
        Ok(request
            .customize()
            .request_strategy(stripe::RequestStrategy::Idempotent(
                stripe::IdempotencyKey::new(customer_create_idempotency_key(tenant))?,
            ))
            .send(&self.client)
            .await?)
    }

    async fn update_customer_default_payment_method(
        &self,
        customer_id: &stripe_shared::CustomerId,
        payment_method_id: Option<&str>,
    ) -> anyhow::Result<stripe_shared::Customer> {
        Ok(
            stripe_core::customer::UpdateCustomer::new(customer_id.clone())
                .invoice_settings(stripe_core::customer::UpdateCustomerInvoiceSettings {
                    default_payment_method: payment_method_id.map(str::to_string),
                    ..Default::default()
                })
                .send(&self.client)
                .await?,
        )
    }

    async fn list_payment_methods(
        &self,
        customer_id: &stripe_shared::CustomerId,
    ) -> anyhow::Result<Vec<stripe_shared::PaymentMethod>> {
        let list = stripe_core::customer::ListPaymentMethodsCustomer::new(customer_id.clone())
            .send(&self.client)
            .await?;
        Ok(list.data)
    }

    async fn create_setup_intent(
        &self,
        customer_id: &stripe_shared::CustomerId,
        tenant: &str,
    ) -> anyhow::Result<stripe_shared::SetupIntent> {
        Ok(stripe_core::setup_intent::CreateSetupIntent::new()
            .customer(customer_id.as_str())
            .description("Store your payment details")
            .metadata(tenant_metadata(tenant))
            .automatic_payment_methods(
                stripe_core::setup_intent::CreateSetupIntentAutomaticPaymentMethods::new(true),
            )
            .send(&self.client)
            .await?)
    }

    async fn get_payment_method(
        &self,
        payment_method_id: &stripe_shared::PaymentMethodId,
    ) -> anyhow::Result<stripe_shared::PaymentMethod> {
        let pm =
            stripe_payment::payment_method::RetrievePaymentMethod::new(payment_method_id.clone())
                .send(&self.client)
                .await?;
        Ok(pm)
    }

    async fn detach_payment_method(
        &self,
        payment_method_id: &stripe_shared::PaymentMethodId,
    ) -> anyhow::Result<stripe_shared::PaymentMethod> {
        let pm =
            stripe_payment::payment_method::DetachPaymentMethod::new(payment_method_id.clone())
                .send(&self.client)
                .await?;
        Ok(pm)
    }

    async fn retrieve_invoice(
        &self,
        invoice_id: &stripe_shared::InvoiceId,
        include_default_payment: bool,
    ) -> anyhow::Result<Option<stripe_shared::Invoice>> {
        let mut request = stripe_billing::invoice::RetrieveInvoice::new(invoice_id.clone());
        if include_default_payment {
            request = request.expand(vec!["payments".to_string()]);
        }
        match request.send(&self.client).await {
            Ok(invoice) if !include_default_payment => Ok(Some(invoice)),
            Ok(mut invoice) => {
                if let Some(payments) = &mut invoice.payments {
                    while payments.has_more && !payments.data.iter().any(|p| p.is_default) {
                        let last = payments
                            .data
                            .last()
                            .context("empty Stripe invoice payment page with has_more")?;
                        let page = stripe_billing::invoice_payment::ListInvoicePayment::new()
                            .invoice(invoice_id.as_str())
                            .starting_after(last.id.as_str())
                            .limit(100)
                            .send(&self.client)
                            .await
                            .with_context(|| {
                                format!("listing payments for Stripe invoice {invoice_id}")
                            })?;
                        anyhow::ensure!(
                            !page.has_more || !page.data.is_empty(),
                            "empty Stripe invoice payment page with has_more"
                        );
                        payments.has_more = page.has_more;
                        payments.data.extend(page.data);
                    }
                }
                Ok(Some(invoice))
            }
            Err(stripe::StripeError::Stripe(_, 404)) => Ok(None),
            Err(err) => Err(err).with_context(|| format!("retrieving Stripe invoice {invoice_id}")),
        }
    }

    async fn retrieve_payment_intent(
        &self,
        id: &stripe_shared::PaymentIntentId,
    ) -> anyhow::Result<stripe_shared::PaymentIntent> {
        let pi = stripe_core::payment_intent::RetrievePaymentIntent::new(id.clone())
            .expand(vec!["latest_charge".to_string()])
            .send(&self.client)
            .await?;
        Ok(pi)
    }

    async fn update_customer_billing_profile(
        &self,
        customer_id: &stripe_shared::CustomerId,
        email: Option<&str>,
        name: Option<&str>,
        address: Option<stripe_shared::Address>,
    ) -> anyhow::Result<stripe_shared::Customer> {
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
        let mut request = stripe_core::customer::UpdateCustomer::new(customer_id.clone());
        if let Some(email) = email {
            request = request.email(email);
        }
        if let Some(address) = address {
            request = request.address(customer_address(address));
        }
        if let Some(metadata) = metadata {
            request = request.metadata(metadata);
        }
        Ok(request.send(&self.client).await?)
    }
}

fn customer_address(
    address: stripe_shared::Address,
) -> stripe_core::customer::OptionalFieldsCustomerAddress {
    stripe_core::customer::OptionalFieldsCustomerAddress {
        city: address.city,
        country: address.country,
        line1: address.line1,
        line2: address.line2,
        state: address.state,
        postal_code: address.postal_code,
    }
}
