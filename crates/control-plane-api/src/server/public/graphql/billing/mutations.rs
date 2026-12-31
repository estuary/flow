use super::super::tenant::validate_tenant_name;
use super::super::verify_authorization;
use super::billing_provider;
use super::contact::{self, BillingAddress, BillingAddressInput, BillingContact};
use super::payment_methods::PaymentMethod;
use crate::billing::{self, BillingProvider};
use anyhow::Context as _;
use async_graphql::{Context, Result, SimpleObject};

async fn require_customer_payment_methods(
    provider: &dyn BillingProvider,
    customer_id: &stripe::CustomerId,
    payment_method_id: &str,
) -> Result<Vec<stripe::PaymentMethod>> {
    let methods = provider
        .list_payment_methods(customer_id)
        .await
        .map_err(|err| async_graphql::Error::new(err.to_string()))?;

    if methods
        .iter()
        .all(|method| method.id.as_str() != payment_method_id)
    {
        return Err(async_graphql::Error::new("payment method not found"));
    }

    Ok(methods)
}

#[derive(Debug, Default)]
pub struct BillingMutation;

#[async_graphql::Object]
impl BillingMutation {
    async fn create_billing_setup_intent(
        &self,
        ctx: &Context<'_>,
        tenant: String,
    ) -> Result<CreateBillingSetupIntentPayload> {
        let env = ctx.data::<crate::Envelope>()?;
        let tenant = validate_tenant_name(&tenant)?;
        verify_authorization(
            env,
            [tenant.as_str()],
            models::authz::CapabilityBit::EditBilling,
        )
        .await?;

        let provider = billing_provider(ctx)?;
        let customer =
            billing::find_or_create_customer(&env.pg_pool, provider.as_ref(), tenant.as_str())
                .await
                .map_err(|err| async_graphql::Error::new(err.to_string()))?;

        let setup_intent = provider
            .create_setup_intent(&customer.id, tenant.as_str())
            .await
            .map_err(|err| async_graphql::Error::new(err.to_string()))?;
        let client_secret = setup_intent
            .client_secret
            .context("stripe setup intent response was missing client_secret")?;

        Ok(CreateBillingSetupIntentPayload {
            client_secret: super::super::Sensitive::new(client_secret),
        })
    }

    /// Redeem a single-use coupon code. The full amount is added to the tenant's
    /// available credit.
    async fn redeem_coupon(
        &self,
        ctx: &Context<'_>,
        tenant: String,
        code: super::super::Sensitive,
    ) -> Result<RedeemCouponPayload> {
        let env = ctx.data::<crate::Envelope>()?;
        let tenant = validate_tenant_name(&tenant)?;
        verify_authorization(
            env,
            [tenant.as_str()],
            models::authz::CapabilityBit::EditBilling,
        )
        .await?;

        // Every rejected code gets this message, so that responses don't help guess codes.
        let invalid_code =
            || async_graphql::Error::new("This code isn't valid or has already been used.");
        let code = code.0.trim();
        if code.is_empty() {
            return Err(invalid_code());
        }

        let provider = billing_provider(ctx)?;
        let coupon_code = provider
            .find_active_coupon_code(code)
            .await
            .map_err(|err| async_graphql::Error::new(err.to_string()))?
            .ok_or_else(invalid_code)?;
        let coupon = &coupon_code.coupon;
        let is_account_credit = coupon
            .metadata
            .as_ref()
            .and_then(|m| m.get(billing::ACCOUNT_CREDIT_METADATA_KEY))
            .is_some_and(|value| value == "true");
        let Some(amount) = coupon.amount_off.filter(|_| is_account_credit) else {
            return Err(invalid_code());
        };
        let customer =
            billing::find_or_create_customer(&env.pg_pool, provider.as_ref(), tenant.as_str())
                .await
                .map_err(|err| async_graphql::Error::new(err.to_string()))?;

        // Claim before crediting, so that only one tenant is credited. If the
        // credit then fails, the code is used up and we have to add it by hand.
        if !provider
            .claim_coupon_code(&coupon_code.id, tenant.as_str())
            .await
            .map_err(|err| async_graphql::Error::new(err.to_string()))?
        {
            return Err(invalid_code());
        }
        let transaction = provider
            .credit_coupon_code(&customer.id, &coupon_code.id, amount)
            .await
            .map_err(|err| async_graphql::Error::new(err.to_string()))?;

        Ok(RedeemCouponPayload {
            amount,
            credit_balance: (-transaction.ending_balance).max(0),
        })
    }

    async fn set_billing_payment_method(
        &self,
        ctx: &Context<'_>,
        tenant: String,
        payment_method_id: String,
    ) -> Result<BillingPaymentMethodPayload> {
        let env = ctx.data::<crate::Envelope>()?;
        let tenant = validate_tenant_name(&tenant)?;
        verify_authorization(
            env,
            [tenant.as_str()],
            models::authz::CapabilityBit::EditBilling,
        )
        .await?;

        let provider = billing_provider(ctx)?;
        let customer = billing::require_customer(&env.pg_pool, provider.as_ref(), tenant.as_str())
            .await
            .map_err(|err| async_graphql::Error::new(err.to_string()))?;
        let methods =
            require_customer_payment_methods(provider.as_ref(), &customer.id, &payment_method_id)
                .await?;
        let updated_customer = provider
            .update_customer_default_payment_method(&customer.id, Some(payment_method_id.as_str()))
            .await
            .map_err(|err| async_graphql::Error::new(err.to_string()))?;

        crate::server::wake_tenant_controller(&env.pg_pool, tenant.as_str()).await?;
        let primary_payment_method = billing::default_payment_method_id(&updated_customer)
            .and_then(|id| methods.iter().find(|m| m.id.as_str() == id))
            .map(PaymentMethod::from);
        Ok(BillingPaymentMethodPayload {
            payment_methods: methods.iter().map(PaymentMethod::from).collect(),
            primary_payment_method,
        })
    }

    async fn set_billing_contact(
        &self,
        ctx: &Context<'_>,
        tenant: String,
        #[graphql(
            desc = "Email addresses for invoice delivery.",
            validator(list, email, min_items = 1, max_items = 10)
        )]
        emails: Vec<String>,
        name: String,
        address: BillingAddressInput,
    ) -> Result<SetBillingContactPayload> {
        let env = ctx.data::<crate::Envelope>()?;
        let tenant = validate_tenant_name(&tenant)?;
        verify_authorization(
            env,
            [tenant.as_str()],
            models::authz::CapabilityBit::EditBilling,
        )
        .await?;

        if name.trim().is_empty() || name.len() > 256 {
            return Err(async_graphql::Error::new(
                "name must be non-empty and at most 256 characters",
            ));
        }

        let address = BillingAddress::from(address);
        let contact = contact::update_billing_contact(
            &env.pg_pool,
            tenant.as_str(),
            &emails,
            &name,
            &address,
        )
        .await
        .map_err(|err| async_graphql::Error::new(err.to_string()))?;

        Ok(SetBillingContactPayload { contact })
    }

    async fn delete_billing_payment_method(
        &self,
        ctx: &Context<'_>,
        tenant: String,
        payment_method_id: String,
    ) -> Result<BillingPaymentMethodPayload> {
        let env = ctx.data::<crate::Envelope>()?;
        let tenant = validate_tenant_name(&tenant)?;
        verify_authorization(
            env,
            [tenant.as_str()],
            models::authz::CapabilityBit::EditBilling,
        )
        .await?;

        let provider = billing_provider(ctx)?;
        let customer = billing::require_customer(&env.pg_pool, provider.as_ref(), tenant.as_str())
            .await
            .map_err(|err| async_graphql::Error::new(err.to_string()))?;
        let methods =
            require_customer_payment_methods(provider.as_ref(), &customer.id, &payment_method_id)
                .await?;
        let deleted_payment_method_id: stripe::PaymentMethodId = payment_method_id
            .parse()
            .map_err(|_| async_graphql::Error::new("invalid payment method ID"))?;
        let deleted_default_payment_method = billing::default_payment_method_id(&customer)
            .as_deref()
            == Some(payment_method_id.as_str());

        provider
            .detach_payment_method(&deleted_payment_method_id)
            .await
            .map_err(|err| async_graphql::Error::new(err.to_string()))?;
        let remaining_methods: Vec<stripe::PaymentMethod> = methods
            .into_iter()
            .filter(|method| method.id.as_str() != payment_method_id)
            .collect();

        let primary_id = if deleted_default_payment_method {
            let fallback = remaining_methods
                .first()
                .map(|method| method.id.to_string());
            let updated_customer = provider
                .update_customer_default_payment_method(&customer.id, fallback.as_deref())
                .await
                .map_err(|err| async_graphql::Error::new(err.to_string()))?;
            billing::default_payment_method_id(&updated_customer)
        } else {
            billing::default_payment_method_id(&customer)
        };

        crate::server::wake_tenant_controller(&env.pg_pool, tenant.as_str()).await?;
        let primary_payment_method = primary_id
            .and_then(|id| remaining_methods.iter().find(|m| m.id.as_str() == id))
            .map(PaymentMethod::from);

        Ok(BillingPaymentMethodPayload {
            payment_methods: remaining_methods.iter().map(PaymentMethod::from).collect(),
            primary_payment_method,
        })
    }
}

#[derive(Debug, Clone, SimpleObject)]
pub struct CreateBillingSetupIntentPayload {
    client_secret: super::super::Sensitive,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct RedeemCouponPayload {
    /// Credit added, in cents.
    amount: i64,
    /// Credit available toward future invoices after the redemption, in cents.
    credit_balance: i64,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct BillingPaymentMethodPayload {
    payment_methods: Vec<PaymentMethod>,
    primary_payment_method: Option<PaymentMethod>,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct SetBillingContactPayload {
    contact: BillingContact,
}

#[cfg(test)]
mod tests {
    use super::super::test_util::*;
    use crate::billing;
    use crate::test_server;
    use serde_json::json;
    use std::sync::Arc;

    async fn record_customer_id(pool: &sqlx::PgPool, tenant: &str, id: &str) {
        billing_types::record_customer_id(pool, tenant, &id.parse().unwrap())
            .await
            .unwrap();
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn graphql_billing_payment_methods_and_mutations(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let tenant = "billingmock";
        let user_id = provision_test_tenant(&pool, tenant).await;
        let victim_tenant = "billingvictim";
        let victim_user_id = provision_test_tenant(&pool, victim_tenant).await;

        let mock = billing::InMemoryBillingProvider::new();
        mock.add_customer("billingmock/", "cus_123", Some("pm_1"));
        mock.set_customer_balance("cus_123", -90000);
        record_customer_id(&pool, "billingmock/", "cus_123").await;
        mock.add_payment_method(
            "cus_123",
            "pm_1",
            stripe::PaymentMethodType::Card,
            stripe::BillingDetails {
                name: Some("Alice".to_string()),
                ..Default::default()
            },
            Some(stripe::CardDetails {
                brand: "visa".to_string(),
                last4: "4242".to_string(),
                ..Default::default()
            }),
            None,
        );
        mock.add_payment_method(
            "cus_123",
            "pm_2",
            stripe::PaymentMethodType::UsBankAccount,
            stripe::BillingDetails {
                name: Some("Alice".to_string()),
                ..Default::default()
            },
            None,
            Some(stripe::PaymentMethodUsBankAccount {
                bank_name: Some("STRIPE TEST BANK".to_string()),
                last4: Some("6789".to_string()),
                ..Default::default()
            }),
        );
        mock.add_customer("billingvictim/", "cus_victim", Some("pm_v"));
        mock.set_customer_balance("cus_victim", 5000);
        record_customer_id(&pool, "billingvictim/", "cus_victim").await;
        mock.add_payment_method(
            "cus_victim",
            "pm_v",
            stripe::PaymentMethodType::Card,
            stripe::BillingDetails {
                name: Some("Victim".to_string()),
                ..Default::default()
            },
            Some(stripe::CardDetails {
                brand: "visa".to_string(),
                last4: "4444".to_string(),
                exp_month: 12,
                exp_year: 2030,
                ..Default::default()
            }),
            None,
        );

        let (server, token) = start_server_and_token(&pool, user_id, tenant, Arc::new(mock)).await;
        let victim_token = server.make_access_token(
            victim_user_id,
            Some(&format!("{victim_tenant}@example.test")),
        );

        let query_response: serde_json::Value = server
            .graphql(
                &json!({
                    "query": r#"
                        query {
                          tenant(name: "billingmock/") {
                            billing {
                              creditBalance
                              primaryPaymentMethod { id }
                              paymentMethods {
                                id
                                type
                                billingDetails {
                                  name
                                }
                                card {
                                  brand
                                  last4
                                  expMonth
                                  expYear
                                }
                                usBankAccount {
                                  bankName
                                  last4
                                  accountHolderType
                                }
                              }
                            }
                          }
                        }
                    "#
                }),
                Some(&token),
            )
            .await;
        insta::assert_json_snapshot!("payment_methods_query", query_response);

        let mutation_response: serde_json::Value = server
            .graphql(
                &json!({
                    "query": r#"
                        mutation {
                          setBillingPaymentMethod(tenant: "billingmock/", paymentMethodId: "pm_2") {
                            primaryPaymentMethod { id }
                            paymentMethods { id }
                          }
                        }
                    "#
                }),
                Some(&token),
            )
            .await;
        insta::assert_json_snapshot!("set_payment_method", mutation_response);

        // Delete the current default (pm_2); expect fallback to promote pm_1.
        let delete_default_response: serde_json::Value = server
            .graphql(
                &json!({
                    "query": r#"
                        mutation {
                          deleteBillingPaymentMethod(tenant: "billingmock/", paymentMethodId: "pm_2") {
                            primaryPaymentMethod { id }
                            paymentMethods { id }
                          }
                        }
                    "#
                }),
                Some(&token),
            )
            .await;
        insta::assert_json_snapshot!("delete_default_payment_method", delete_default_response);

        // Setting and deleting a payment method each wake the tenant controller.
        let wakes: i32 = sqlx::query_scalar(
            "select coalesce(cardinality(t.inbox), 0) from tenants te join internal.tasks t on t.task_id = te.controller_task_id where te.tenant = 'billingmock/'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(wakes, 2);

        let cross_tenant_delete_response: serde_json::Value = server
            .graphql(
                &json!({
                    "query": r#"
                        mutation {
                          deleteBillingPaymentMethod(tenant: "billingmock/", paymentMethodId: "pm_v") {
                            primaryPaymentMethod { id }
                          }
                        }
                    "#
                }),
                Some(&token),
            )
            .await;
        insta::assert_json_snapshot!("cross_tenant_delete_denied", cross_tenant_delete_response);

        let victim_query_response: serde_json::Value = server
            .graphql(
                &json!({
                    "query": r#"
                        query {
                          tenant(name: "billingvictim/") {
                            billing {
                              creditBalance
                              primaryPaymentMethod { id }
                              paymentMethods { id }
                            }
                          }
                        }
                    "#
                }),
                Some(&victim_token),
            )
            .await;
        insta::assert_json_snapshot!("victim_tenant_query", victim_query_response);
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn graphql_billing_contact(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let tenant = "contacttest";
        let user_id = provision_test_tenant(&pool, tenant).await;
        let victim_tenant = "contactvictim";
        let _victim_user_id = provision_test_tenant(&pool, victim_tenant).await;

        let mock = billing::InMemoryBillingProvider::new();
        mock.add_customer("contacttest/", "cus_ct", None);
        record_customer_id(&pool, "contacttest/", "cus_ct").await;

        let (server, token) = start_server_and_token(&pool, user_id, tenant, Arc::new(mock)).await;

        let set_response: serde_json::Value = server
            .graphql(
                &json!({
                    "query": r#"
                        mutation {
                          setBillingContact(
                            tenant: "contacttest/"
                            emails: ["billing@example.com", "ap@example.com"]
                            name: "Acme Corp"
                            address: {
                              line1: "123 Main St"
                              city: "Springfield"
                              state: "IL"
                              postalCode: "62704"
                              country: "US"
                            }
                          ) {
                            contact {
                              emails
                              name
                              address { line1 line2 city state postalCode country }
                            }
                          }
                        }
                    "#
                }),
                Some(&token),
            )
            .await;
        insta::assert_json_snapshot!("set_billing_contact", set_response);

        let invalid_email_response: serde_json::Value = server
            .graphql(
                &json!({
                    "query": r#"
                        mutation {
                          setBillingContact(
                            tenant: "contacttest/"
                            emails: ["billing@example.com", "greg@"]
                            name: "Changed"
                            address: { city: "Boston" }
                          ) {
                            contact { emails }
                          }
                        }
                    "#
                }),
                Some(&token),
            )
            .await;
        insta::assert_json_snapshot!("invalid_billing_contact_email", invalid_email_response);

        let query_response: serde_json::Value = server
            .graphql(
                &json!({
                    "query": r#"
                        query {
                          tenant(name: "contacttest/") {
                            billing {
                              contact {
                                emails
                                name
                                address { line1 line2 city state postalCode country }
                              }
                            }
                          }
                        }
                    "#
                }),
                Some(&token),
            )
            .await;
        insta::assert_json_snapshot!("query_billing_contact", query_response);

        let cross_tenant_response: serde_json::Value = server
            .graphql(
                &json!({
                    "query": r#"
                        mutation {
                          setBillingContact(
                            tenant: "contactvictim/"
                            emails: ["hacker@evil.com"]
                            name: "Hacker"
                            address: { line1: "1 Evil St" country: "US" }
                          ) {
                            contact { emails }
                          }
                        }
                    "#
                }),
                Some(&token),
            )
            .await;
        insta::assert_json_snapshot!(
            "cross_tenant_set_billing_contact_denied",
            cross_tenant_response
        );
    }

    /// A coupon code for $500 of account credit.
    fn new_coupon_code(code: &str) -> stripe::PromotionCode {
        stripe::PromotionCode {
            id: format!("promo_{code}").parse().unwrap(),
            code: code.to_string(),
            active: true,
            coupon: stripe::Coupon {
                amount_off: Some(50000),
                metadata: Some([("estuary.dev/account_credit".into(), "true".into())].into()),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// The credit balance after redeeming a $500 code, or the message of the error.
    async fn redeem(
        server: &test_server::TestServer,
        (tenant, token): &(&str, String),
        code: &str,
    ) -> Result<i64, String> {
        let response: serde_json::Value = server
            .graphql(
                &json!({
                    "query": r#"
                        mutation($tenant: String!, $code: Sensitive!) {
                          redeemCoupon(tenant: $tenant, code: $code) { amount creditBalance }
                        }
                    "#,
                    "variables": { "tenant": tenant, "code": code }
                }),
                Some(token),
            )
            .await;
        if let Some(error) = response["errors"][0]["message"].as_str() {
            return Err(error.to_string());
        }
        let payload = &response["data"]["redeemCoupon"];
        assert_eq!(payload["amount"], 50000, "{response:#}");
        Ok(payload["creditBalance"].as_i64().unwrap())
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn graphql_redeem_coupon(pool: sqlx::PgPool) {
        use crate::billing::BillingProvider;

        let _guard = test_server::init();
        let user_id = provision_test_tenant(&pool, "creditone").await;
        let other_user_id = provision_test_tenant(&pool, "credittwo").await;
        let mock = Arc::new(billing::InMemoryBillingProvider::new());
        let (server, token) =
            start_server_and_token(&pool, user_id, "creditone", mock.clone()).await;
        let one = ("creditone/", token);
        let other_token = server.make_access_token(other_user_id, Some("credittwo@example.test"));
        let two = ("credittwo/", other_token);
        let viewer_token = server.make_restricted_access_token(
            user_id,
            Some("creditone@example.test"),
            Some(vec!["Viewer".to_string(), "ViewBilling".to_string()]),
            None,
        );
        let viewer = ("creditone/", viewer_token);
        // The dashboard matches on this exact text.
        let invalid = Err("This code isn't valid or has already been used.".to_string());

        // Codes that can't be redeemed aren't claimed and don't create a customer.
        let denied = redeem(&server, &viewer, "ACME-NONE").await.unwrap_err();
        assert!(denied.contains("Retry with one of: EditBilling"));
        assert_eq!(redeem(&server, &one, "ACME-NONE").await, invalid);
        let refused: [(&str, fn(&mut stripe::PromotionCode)); 4] = [
            ("", |_| {}),
            ("ACME-INACTIVE", |c| c.active = false),
            ("ACME-DISCOUNT", |c| c.coupon.metadata = None),
            ("ACME-PERCENT", |c| c.coupon.amount_off = None),
        ];
        for (code, change) in refused {
            let mut coupon_code = new_coupon_code(code);
            change(&mut coupon_code);
            let was_active = coupon_code.active;
            mock.add_coupon_code(coupon_code);
            assert_eq!(redeem(&server, &one, code).await, invalid, "{code}");
            let found = mock.find_active_coupon_code(code).await.unwrap();
            assert_eq!(found.is_some(), was_active, "{code}");
        }
        let customer = billing::find_customer(&pool, mock.as_ref(), one.0).await;
        assert!(customer.unwrap().is_none());

        mock.add_coupon_code(new_coupon_code("ACME-FIRST"));
        assert_eq!(redeem(&server, &one, " acme-first ").await, Ok(50000));
        assert_eq!(redeem(&server, &one, "ACME-FIRST").await, invalid);
        assert_eq!(redeem(&server, &two, "ACME-FIRST").await, invalid);

        // Both tenants read the code as active before either claims it.
        mock.add_coupon_code(new_coupon_code("ACME-RACE"));
        mock.freeze_coupon_codes();
        assert_eq!(redeem(&server, &one, "ACME-RACE").await, Ok(100000));
        assert_eq!(redeem(&server, &two, "ACME-RACE").await, invalid);
    }
}
