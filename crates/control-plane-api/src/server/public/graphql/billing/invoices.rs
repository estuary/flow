use super::super::filters;
use super::loaders::{ChargeDataLoader, StripeInvoiceLoader};
use super::payment_methods::{CardPaymentMethodDetails, UsBankAccountPaymentMethodDetails};
use crate::billing::{DbInvoiceRow, InvoiceCursor, InvoiceQuery, InvoiceType};
use anyhow::Context as _;
use async_graphql::{
    ComplexObject, Context, InputObject, Result, SimpleObject,
    connection::{self},
    dataloader::DataLoader,
};
use chrono::NaiveDate;

impl connection::CursorType for InvoiceCursor {
    type Error = anyhow::Error;

    fn decode_cursor(s: &str) -> std::result::Result<Self, Self::Error> {
        let mut splits = s.split(';');
        let Some(date_end) = splits.next() else {
            anyhow::bail!("invalid invoice cursor, no date_end: '{s}'");
        };
        let Some(date_start) = splits.next() else {
            anyhow::bail!("invalid invoice cursor, no date_start: '{s}'");
        };
        let Some(invoice_type) = splits.next() else {
            anyhow::bail!("invalid invoice cursor, no invoice_type: '{s}'");
        };

        let date_end =
            NaiveDate::parse_from_str(date_end, "%Y-%m-%d").context("invalid invoice cursor")?;
        let date_start =
            NaiveDate::parse_from_str(date_start, "%Y-%m-%d").context("invalid invoice cursor")?;
        let invoice_type = invoice_type.parse::<InvoiceType>().map_err(|_| {
            anyhow::anyhow!("invalid invoice cursor, unknown invoice type: '{invoice_type}'")
        })?;

        Ok(Self {
            date_start,
            date_end,
            invoice_type,
        })
    }

    fn encode_cursor(&self) -> String {
        format!(
            "{};{};{}",
            self.date_end, self.date_start, self.invoice_type
        )
    }
}

#[derive(Debug, Clone, Default, InputObject)]
pub struct InvoiceTypeFilter {
    pub eq: Option<InvoiceType>,
}

#[derive(Debug, Clone, Default, InputObject)]
pub struct InvoiceFilter {
    pub date_start: Option<filters::DateFilter>,
    pub date_end: Option<filters::DateFilter>,
    pub invoice_type: Option<InvoiceTypeFilter>,
}

impl InvoiceFilter {
    pub(super) fn into_query(self) -> InvoiceQuery {
        let date_start = self.date_start.unwrap_or_default();
        let date_end = self.date_end.unwrap_or_default();

        InvoiceQuery {
            date_start_gt: date_start.gt,
            date_start_lt: date_start.lt,
            date_end_gt: date_end.gt,
            date_end_lt: date_end.lt,
            invoice_type_eq: self.invoice_type.and_then(|f| f.eq),
        }
    }
}

#[derive(Debug, Clone, SimpleObject)]
#[graphql(complex)]
pub struct Invoice {
    pub date_start: String,
    pub date_end: String,
    pub invoice_type: InvoiceType,
    pub subtotal: i32,
    pub line_items: async_graphql::Json<serde_json::Value>,
    pub extra: async_graphql::Json<serde_json::Value>,
    #[graphql(skip)]
    stripe_invoice_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, async_graphql::Enum)]
pub enum ChargeStatus {
    Failed,
    Pending,
    Succeeded,
}

impl TryFrom<&stripe_shared::ChargeStatus> for ChargeStatus {
    type Error = async_graphql::Error;
    fn try_from(s: &stripe_shared::ChargeStatus) -> Result<Self> {
        Ok(match s {
            stripe_shared::ChargeStatus::Failed => Self::Failed,
            stripe_shared::ChargeStatus::Pending => Self::Pending,
            stripe_shared::ChargeStatus::Succeeded => Self::Succeeded,
            _ => {
                return Err(async_graphql::Error::new(format!(
                    "unknown Stripe charge status {s}"
                )));
            }
        })
    }
}

#[derive(Debug, Clone, SimpleObject)]
pub struct InvoicePaymentDetails {
    pub status: ChargeStatus,
    pub receipt_url: Option<String>,
    pub card: Option<CardPaymentMethodDetails>,
    pub us_bank_account: Option<UsBankAccountPaymentMethodDetails>,
}

impl InvoicePaymentDetails {
    fn from_charge(charge: &stripe_shared::Charge) -> Result<Self> {
        let (card, us_bank_account) = match charge.payment_method_details {
            Some(ref details) => (
                details.card.as_ref().map(CardPaymentMethodDetails::from),
                details
                    .us_bank_account
                    .as_ref()
                    .map(UsBankAccountPaymentMethodDetails::from),
            ),
            None => (None, None),
        };
        Ok(Self {
            status: ChargeStatus::try_from(&charge.status)?,
            receipt_url: charge.receipt_url.clone(),
            card,
            us_bank_account,
        })
    }
}

#[ComplexObject]
impl Invoice {
    async fn amount_due(&self, ctx: &Context<'_>) -> Result<Option<i64>> {
        Ok(self.stripe_invoice(ctx).await?.map(|inv| inv.amount_due))
    }

    async fn status(&self, ctx: &Context<'_>) -> Result<Option<String>> {
        Ok(self
            .stripe_invoice(ctx)
            .await?
            .and_then(|inv| inv.status.as_ref().map(|s| s.as_str().to_string())))
    }

    async fn invoice_pdf(&self, ctx: &Context<'_>) -> Result<Option<String>> {
        Ok(self
            .stripe_invoice(ctx)
            .await?
            .and_then(|inv| inv.invoice_pdf.clone()))
    }

    async fn hosted_invoice_url(&self, ctx: &Context<'_>) -> Result<Option<String>> {
        Ok(self
            .stripe_invoice(ctx)
            .await?
            .and_then(|inv| inv.hosted_invoice_url.clone()))
    }

    async fn payment_details(&self, ctx: &Context<'_>) -> Result<Option<InvoicePaymentDetails>> {
        let Some(invoice) = self.stripe_invoice(ctx).await? else {
            return Ok(None);
        };
        // TODO: Expose a payments list for clients that need partial or non-default
        // payments. Keep paymentDetails tied to the invoice's default payment.
        let Some(pi) = invoice
            .payments
            .as_ref()
            .and_then(|payments| payments.data.iter().find(|payment| payment.is_default))
            .and_then(|payment| payment.payment.payment_intent.as_ref())
        else {
            return Ok(None);
        };
        let loader = ctx.data::<DataLoader<ChargeDataLoader>>()?;
        let charge = loader.load_one(pi.id().clone()).await?;
        charge
            .as_ref()
            .map(InvoicePaymentDetails::from_charge)
            .transpose()
    }
}

impl Invoice {
    pub(super) fn from_row(row: DbInvoiceRow) -> Self {
        Self {
            date_start: row.date_start.to_string(),
            date_end: row.date_end.to_string(),
            invoice_type: row.invoice_type,
            subtotal: row.subtotal,
            line_items: async_graphql::Json(row.line_items.0),
            extra: async_graphql::Json(row.extra.0),
            stripe_invoice_id: row.stripe_invoice_id,
        }
    }

    /// The finalized Stripe invoice for this bill, if one is available. Draft
    /// invoices and bills without a recorded invoice return `null`.
    async fn stripe_invoice(&self, ctx: &Context<'_>) -> Result<Option<stripe_shared::Invoice>> {
        let Some(invoice_id) = &self.stripe_invoice_id else {
            return Ok(None);
        };
        let invoice_id: stripe_shared::InvoiceId = invoice_id
            .parse()
            .map_err(|_| async_graphql::Error::new("invalid recorded Stripe invoice ID"))?;
        let loader = ctx.data::<DataLoader<StripeInvoiceLoader>>()?;
        loader.load_one(invoice_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_util::*;
    use crate::billing;
    use crate::test_server;
    use serde_json::json;
    use std::sync::Arc;

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn graphql_billing_invoice_filter(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let tenant = "aliceco";
        let user_id = provision_test_tenant(&pool, tenant).await;

        insert_billing_historical(&pool, tenant, "2024-01-01", 1234, "Usage").await;
        insert_billing_historical(&pool, tenant, "2024-02-01", 900, "Usage").await;

        let (server, token) = start_server_and_token(&pool, user_id, tenant, mock_provider()).await;

        let response: serde_json::Value = server
            .graphql(
                &json!({
                    "query": r#"
                        query {
                          tenant(name: "aliceco/") {
                            name
                            billing {
                              invoices(
                                first: 10
                                filter: {
                                  invoiceType: { eq: FINAL }
                                  dateStart: { gt: "2023-12-31", lt: "2024-02-01" }
                                }
                              ) {
                                edges {
                                  node {
                                    dateStart
                                    dateEnd
                                    invoiceType
                                    subtotal
                                    lineItems
                                    extra
                                  }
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

        insta::assert_json_snapshot!("invoice_filter_by_date_start", response);

        let by_end: serde_json::Value = server
            .graphql(
                &json!({
                    "query": r#"
                        query {
                          tenant(name: "aliceco/") {
                            billing {
                              invoices(
                                first: 10
                                filter: {
                                  invoiceType: { eq: FINAL }
                                  dateEnd: { gt: "2024-01-31", lt: "2024-03-01" }
                                }
                              ) {
                                edges { node { dateStart dateEnd invoiceType } }
                              }
                            }
                          }
                        }
                    "#
                }),
                Some(&token),
            )
            .await;
        let edges = &by_end["data"]["tenant"]["billing"]["invoices"]["edges"];
        assert_eq!(edges.as_array().map(Vec::len), Some(1));
        assert_eq!(edges[0]["node"]["dateStart"].as_str(), Some("2024-02-01"));
        assert_eq!(edges[0]["node"]["dateEnd"].as_str(), Some("2024-02-29"));
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn graphql_billing_invoice_stripe_fields(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let tenant = "invoicefields";
        let user_id = provision_test_tenant(&pool, tenant).await;

        // February's invoice is paid and March's is still a draft, which is
        // hidden from the tenant. April's bill has no recorded invoice.
        for month in ["2024-02-01", "2024-03-01", "2024-04-01"] {
            insert_billing_historical(&pool, tenant, month, 2500, "Usage").await;
        }
        for (month, invoice_id) in [("2024-02-01", "in_paid"), ("2024-03-01", "in_draft")] {
            sqlx::query(
                "update internal.billing_historicals set stripe_invoice_id = $1 where billed_month = $2::timestamptz",
            )
            .bind(invoice_id)
            .bind(month)
            .execute(&pool)
            .await
            .expect("record invoice ID");
        }

        let mock = billing::InMemoryBillingProvider::new();
        mock.add_invoice(stripe_shared::Invoice {
            id: Some("in_paid".parse().unwrap()),
            amount_due: 2600,
            status: Some(stripe_shared::InvoiceStatus::Paid),
            invoice_pdf: Some("https://example.test/invoice.pdf".to_string()),
            hosted_invoice_url: Some("https://example.test/hosted".to_string()),
            payments: Some(serde_json::from_value(json!({
                "object":"list", "url":"/v1/invoice_payments", "has_more":false,
                "data":[
                    {"id":"inpay_other","invoice":"in_paid","amount_requested":2600,"created":0,
                     "currency":"usd","is_default":false,"livemode":false,"status":"paid","status_transitions":{},
                     "payment":{"type":"payment_intent","payment_intent":"pi_other"}},
                    {"id":"inpay_default","invoice":"in_paid","amount_requested":2600,"created":0,
                     "currency":"usd","is_default":true,"livemode":false,"status":"paid","status_transitions":{},
                     "payment":{"type":"payment_intent","payment_intent":"pi_test_123"}}
                ]
            })).unwrap()),
            ..billing_types::stripe_fixtures::invoice()
        });
        mock.add_invoice(stripe_shared::Invoice {
            id: Some("in_draft".parse().unwrap()),
            amount_due: 2500,
            status: Some(stripe_shared::InvoiceStatus::Draft),
            ..billing_types::stripe_fixtures::invoice()
        });
        mock.add_payment_intent(stripe_shared::PaymentIntent {
            id: "pi_test_123".parse().unwrap(),
            latest_charge: Some(stripe_types::Expandable::Object(Box::new(
                stripe_shared::Charge {
                    status: stripe_shared::ChargeStatus::Succeeded,
                    receipt_url: Some("https://example.test/receipt".to_string()),
                    payment_method_details: Some(stripe_shared::PaymentMethodDetails {
                        card: Some(stripe_shared::PaymentMethodDetailsCard {
                            brand: Some("visa".to_string()),
                            last4: Some("4242".to_string()),
                            exp_month: 12,
                            exp_year: 2025,
                            ..billing_types::stripe_fixtures::payment_method_details_card()
                        }),
                        ..billing_types::stripe_fixtures::payment_method_details()
                    }),
                    ..billing_types::stripe_fixtures::charge()
                },
            ))),
            ..billing_types::stripe_fixtures::payment_intent()
        });

        let (server, token) = start_server_and_token(&pool, user_id, tenant, Arc::new(mock)).await;

        let response: serde_json::Value = server
            .graphql(
                &json!({
                    "query": r#"
                        query {
                          tenant(name: "invoicefields/") {
                            billing {
                              invoices(
                                first: 10
                                filter: {
                                  invoiceType: { eq: FINAL }
                                  dateStart: { gt: "2024-01-31", lt: "2024-05-01" }
                                }
                              ) {
                                edges {
                                  node {
                                    dateStart
                                    amountDue
                                    status
                                    invoicePdf
                                    hostedInvoiceUrl
                                    paymentDetails {
                                      status
                                      receiptUrl
                                      card { brand last4 expMonth expYear }
                                      usBankAccount { bankName last4 accountHolderType }
                                    }
                                  }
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

        insta::assert_json_snapshot!("invoice_stripe_fields", response);
    }

    fn invoices_page(response: &serde_json::Value) -> &serde_json::Value {
        &response["data"]["tenant"]["billing"]["invoices"]
    }

    fn cursor(page: &serde_json::Value, field: &str) -> String {
        page["pageInfo"][field]
            .as_str()
            .unwrap_or_else(|| panic!("page is missing {field}: {page:#?}"))
            .to_string()
    }

    async fn fetch_page(
        server: &test_server::TestServer,
        token: &str,
        tenant: &str,
        filter: serde_json::Value,
        page_args: serde_json::Value,
    ) -> serde_json::Value {
        let mut variables = serde_json::Map::from_iter([
            ("tenant".to_string(), json!(tenant)),
            ("filter".to_string(), filter),
        ]);
        variables.extend(page_args.as_object().unwrap().clone());
        server
            .graphql(
                &json!({ "query": INVOICES_PAGE_QUERY, "variables": variables }),
                Some(token),
            )
            .await
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn graphql_billing_invoice_pagination(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let tenant = "invoicepages";
        let user_id = provision_test_tenant(&pool, tenant).await;

        for month in ["2024-01-01", "2024-02-01", "2024-03-01"] {
            insert_billing_historical(&pool, tenant, month, 500, "Usage").await;
        }

        let (server, token) = start_server_and_token(&pool, user_id, tenant, mock_provider()).await;
        let filter = json!({
            "invoiceType": { "eq": "FINAL" },
            "dateStart": { "gt": "2023-12-31", "lt": "2024-04-01" },
        });

        let first_page = fetch_page(
            &server,
            &token,
            "invoicepages/",
            filter.clone(),
            json!({"first": 1}),
        )
        .await;
        insta::assert_json_snapshot!("pagination_first_page", invoices_page(&first_page));

        let after = cursor(invoices_page(&first_page), "endCursor");
        let second_page = fetch_page(
            &server,
            &token,
            "invoicepages/",
            filter.clone(),
            json!({"after": after, "first": 1}),
        )
        .await;
        insta::assert_json_snapshot!("pagination_second_page", invoices_page(&second_page));

        let before = cursor(invoices_page(&second_page), "startCursor");
        let previous_page = fetch_page(
            &server,
            &token,
            "invoicepages/",
            filter,
            json!({"before": before, "last": 1}),
        )
        .await;
        insta::assert_json_snapshot!("pagination_previous_page", invoices_page(&previous_page));
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn graphql_billing_invoice_tie_break_pagination(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let tenant = "invoicetie";
        let user_id = provision_test_tenant(&pool, tenant).await;

        for month in ["2024-02-01", "2024-03-01"] {
            insert_billing_historical(&pool, tenant, month, 500, "Usage").await;
        }

        sqlx::query(
            r#"
            insert into internal.manual_bills (tenant, usd_cents, description, date_start, date_end)
            values ($1, 700, 'Manual adjustment', '2024-03-01', '2024-03-31')
            "#,
        )
        .bind(format!("{tenant}/"))
        .execute(&pool)
        .await
        .expect("insert manual bill");

        let (server, token) = start_server_and_token(&pool, user_id, tenant, mock_provider()).await;
        let filter = json!({ "dateStart": { "gt": "2024-01-31", "lt": "2024-04-01" } });

        let first_page = fetch_page(
            &server,
            &token,
            "invoicetie/",
            filter.clone(),
            json!({"first": 1}),
        )
        .await;
        insta::assert_json_snapshot!("tie_break_first_page", invoices_page(&first_page));

        let after = cursor(invoices_page(&first_page), "endCursor");
        let second_page = fetch_page(
            &server,
            &token,
            "invoicetie/",
            filter.clone(),
            json!({"after": after, "first": 1}),
        )
        .await;
        insta::assert_json_snapshot!("tie_break_second_page", invoices_page(&second_page));

        let before = cursor(invoices_page(&second_page), "startCursor");
        let previous_page = fetch_page(
            &server,
            &token,
            "invoicetie/",
            filter,
            json!({"before": before, "last": 1}),
        )
        .await;
        insta::assert_json_snapshot!("tie_break_previous_page", invoices_page(&previous_page));
    }
}
