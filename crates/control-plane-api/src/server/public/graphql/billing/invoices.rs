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
    #[graphql(skip)]
    preview: Option<billing_types::invoices::Preview>,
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
    /// Daily subtotals and the month-end estimate for a preview invoice.
    /// Current-month previews require usage on at least one UTC date
    /// 7 to 14 days ago, inclusive. Final and manual invoices return null.
    async fn projection(
        &self,
        ctx: &Context<'_>,
    ) -> Result<Option<billing_types::invoices::InvoiceProjection>> {
        let Some(preview) = &self.preview else {
            return Ok(None);
        };
        let stats = ctx.data::<std::sync::Arc<catalog_stats::Client>>()?;
        Ok(preview.projection(stats).await?)
    }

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
            line_items: async_graphql::Json(row.line_items),
            extra: async_graphql::Json(row.extra),
            stripe_invoice_id: row.stripe_invoice_id,
            preview: row.preview,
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
        insert_billing_historical(&pool, tenant, "2024-03-01", 1500, "Usage").await;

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
                                  dateStart: { gt: "2024-01-01", lt: "2024-03-01" }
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
                                  dateEnd: { gt: "2024-01-31", lt: "2024-03-31" }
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

        // February's manual bill is paid and March's invoice is still a draft, which is
        // hidden from the tenant. April's bill has no recorded invoice.
        for month in ["2024-03-01", "2024-04-01"] {
            insert_billing_historical(&pool, tenant, month, 2500, "Usage").await;
        }
        sqlx::query(
            "update internal.billing_historicals set stripe_invoice_id = 'in_draft' where billed_month = '2024-03-01'",
        )
        .execute(&pool)
        .await
        .expect("record invoice ID");
        sqlx::query(
            "insert into internal.manual_bills (tenant, usd_cents, description, date_start, date_end, stripe_invoice_id)
             values ($1, 2500, 'Manual charge', '2024-02-01', '2024-02-29', 'in_paid')",
        )
        .bind(format!("{tenant}/"))
        .execute(&pool)
        .await
        .expect("insert manual bill");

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

        let request = json!({
            "query": r#"
                        query {
                          tenant(name: "invoicefields/") {
                            billing {
                              invoices(
                                first: 10
                                filter: {
                                  dateStart: { gt: "2024-01-31", lt: "2024-05-01" }
                                }
                              ) {
                                edges {
                                  node {
                                    dateStart
                                    dateEnd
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
        });
        let response: serde_json::Value = server.graphql(&request, Some(&token)).await;

        insta::assert_json_snapshot!("invoice_stripe_fields", response);

        // Changing a manual bill's dates keeps its Stripe invoice and payment details.
        sqlx::query(
            "update internal.manual_bills set date_start = '2024-02-15', date_end = '2024-03-15'",
        )
        .execute(&pool)
        .await
        .expect("change manual bill dates");
        let updated: serde_json::Value = server.graphql(&request, Some(&token)).await;
        let mut expected = response;
        let manual = &mut expected["data"]["tenant"]["billing"]["invoices"]["edges"][2]["node"];
        manual["dateStart"] = json!("2024-02-15");
        manual["dateEnd"] = json!("2024-03-15");
        assert_eq!(updated, expected);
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

        let last_page = fetch_page(
            &server,
            &token,
            "invoicepages/",
            filter.clone(),
            json!({"last": 1}),
        )
        .await;
        let page = invoices_page(&last_page);
        assert_eq!(page["edges"][0]["node"]["dateStart"], "2024-01-01");
        assert_eq!(page["pageInfo"]["hasPreviousPage"], true);
        assert_eq!(page["pageInfo"]["hasNextPage"], false);

        for args in [json!({}), json!({"first": 10}), json!({"last": 10})] {
            let response = fetch_page(&server, &token, "invoicepages/", filter.clone(), args).await;
            let page = invoices_page(&response);
            let months: Vec<_> = page["edges"]
                .as_array()
                .unwrap()
                .iter()
                .map(|edge| edge["node"]["dateStart"].as_str().unwrap())
                .collect();
            assert_eq!(months, ["2024-03-01", "2024-02-01", "2024-01-01"]);
            assert_eq!(page["pageInfo"]["hasPreviousPage"], false);
            assert_eq!(page["pageInfo"]["hasNextPage"], false);
        }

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
        assert_eq!(invoices_page(&previous_page), invoices_page(&first_page));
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
        assert_eq!(invoices_page(&previous_page), invoices_page(&first_page));
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../../fixtures", scripts("data_planes"))
    )]
    async fn graphql_legacy_frozen_invoices(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let tenant = "nousage";
        let user_id = provision_test_tenant(&pool, tenant).await;
        // The report the SQL calculation froze for a month without usage.
        let report = json!({
            "billed_month": "2024-01-01T00:00:00+00:00",
            "billed_prefix": "nousage/",
            "daily_usage": null,
            "free_tier_credit": 0,
            "line_items": null,
            "processed_data_gb": null,
            "recurring_fee": null,
            "subtotal": null,
            "task_usage_hours": null,
            "trial_credit": 0,
            "trial_start": null,
        });
        let mut fractional = report.clone();
        fractional["billed_month"] = json!("2023-08-01T00:00:00+00:00");
        fractional["line_items"] = json!([
            {"description": "Data processing", "count": 1.5, "rate": 50, "subtotal": 75},
        ]);
        fractional["subtotal"] = json!(75);
        for frozen in [&report, &fractional] {
            sqlx::query(
                "insert into internal.billing_historicals (tenant, billed_month, report)
                 values ($1, $2::text::timestamptz, $3)",
            )
            .bind("nousage/")
            .bind(frozen["billed_month"].as_str().unwrap())
            .bind(frozen)
            .execute(&pool)
            .await
            .expect("insert frozen report");
        }
        let (server, token) = start_server_and_token(&pool, user_id, tenant, mock_provider()).await;
        let response: serde_json::Value = server
            .graphql(
                &json!({
                    "query": INVOICE_DETAILS,
                    "variables": {"tenant": "nousage/", "filter": {"invoiceType": {"eq": "FINAL"}}}
                }),
                Some(&token),
            )
            .await;
        assert!(response.get("errors").is_none(), "{response:#}");
        let edges = invoices_page(&response)["edges"].as_array().unwrap();
        assert_eq!(edges.len(), 2);
        let no_usage = &edges[0]["node"];
        assert_eq!(no_usage["extra"], report);
        assert_eq!(no_usage["lineItems"], json!([]));
        assert_eq!(no_usage["subtotal"], 0);
        let usage = &edges[1]["node"];
        assert_eq!(usage["extra"], fractional);
        assert_eq!(usage["lineItems"], fractional["line_items"]);
        assert_eq!(usage["subtotal"], 75);
    }

    const INVOICE_DETAILS: &str = r#"
        query($tenant: String!, $filter: InvoiceFilter, $first: Int, $withDays: Boolean! = false) {
          tenant(name: $tenant) { billing {
            invoices(first: $first, filter: $filter) {
              edges { node {
                dateStart dateEnd invoiceType subtotal lineItems extra amountDue
                projection { subtotal days @include(if: $withDays) { date subtotal projected } }
              } }
            }
          } }
        }
    "#;

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../../fixtures", scripts("data_planes"))
    )]
    async fn graphql_previews_use_bigtable_and_keep_frozen_and_manual_invoices(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let tenant = "previewusage";
        let prefix = "previewusage/";
        let user_id = provision_test_tenant(&pool, tenant).await;
        sqlx::query("UPDATE tenants SET created_at = '2024-02-01', data_tiers = ARRAY[50], usage_tiers = ARRAY[14], recurring_usd_cents = 1000, trial_start = '2020-01-01' WHERE tenant = $1")
            .bind(prefix).execute(&pool).await.unwrap();
        insert_billing_historical(&pool, tenant, "2024-02-01", 2500, "Frozen charge").await;
        sqlx::query("UPDATE internal.billing_historicals SET stripe_invoice_id = 'in_preview_test' WHERE tenant = $1")
            .bind(prefix).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO internal.manual_bills (tenant, usd_cents, description, date_start, date_end, stripe_invoice_id) VALUES ($1, 700, 'Manual charge', '2024-03-01', '2024-03-31', 'in_manual_preview_test')")
            .bind(prefix).execute(&pool).await.unwrap();
        let client = Arc::new(catalog_stats::test_util::connect_emulator("estuary-local").await);
        catalog_stats::test_util::delete_rows_with_prefix(&client, prefix)
            .await
            .unwrap();
        let row: catalog_stats::CatalogStats = serde_json::from_value(json!({
            "_meta": {"uuid": "00000000-0000-0000-0000-000000000000"},
            "catalogName": prefix, "ts": "2024-03-08T00:00:00Z",
            "statsSummary": {"readByMe": {"bytesTotal": 500000000, "docsTotal": 0},
                "writtenByMe": {"bytesTotal": 1000000000, "docsTotal": 0}, "usageSeconds": 5400}
        }))
        .unwrap();
        let today = chrono::Utc::now().date_naive();
        let current_month = chrono::Datelike::with_day(&today, 1).unwrap();
        let mut current_row = row.clone();
        current_row.ts = today.and_hms_opt(0, 0, 0).unwrap().and_utc();
        let mut week_ago = current_row.clone();
        week_ago.ts = current_row.ts - chrono::Days::new(7);
        let same_month = week_ago.ts.date_naive() >= current_month;
        catalog_stats::test_util::seed_rows(
            &client,
            &[
                (catalog_stats::Grain::Daily, row),
                (catalog_stats::Grain::Daily, week_ago),
                (catalog_stats::Grain::Daily, current_row),
            ],
        )
        .await
        .unwrap();
        let provider = billing::InMemoryBillingProvider::new();
        provider.add_invoice(stripe_shared::Invoice {
            id: Some("in_preview_test".parse().unwrap()),
            amount_due: 2600,
            status: Some(stripe_shared::InvoiceStatus::Open),
            ..billing_types::stripe_fixtures::invoice()
        });
        provider.add_invoice(stripe_shared::Invoice {
            id: Some("in_manual_preview_test".parse().unwrap()),
            amount_due: 750,
            status: Some(stripe_shared::InvoiceStatus::Open),
            ..billing_types::stripe_fixtures::invoice()
        });
        let server = test_server::TestServer::start_with(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
            test_server::Options {
                billing_provider: Some(Arc::new(provider)),
                catalog_stats: Some(client),
                ..Default::default()
            },
        )
        .await;
        let token = server.make_access_token(user_id, Some("previewusage@example.test"));
        let response: serde_json::Value = server.graphql(&json!({
            "query": INVOICE_DETAILS,
            "variables": {"tenant": prefix, "first": 10, "filter": {"dateStart": {"gt": "2024-01-31", "lt": "2024-04-01"}}}
        }), Some(&token)).await;
        assert!(response.get("errors").is_none(), "{response:#}");
        let edges = invoices_page(&response)["edges"].as_array().unwrap();
        insta::assert_json_snapshot!("preview_final_and_manual_nodes", edges);

        let current: serde_json::Value = server.graphql(&json!({
            "query": INVOICE_DETAILS,
            "variables": {"tenant": prefix, "first": 1, "withDays": true, "filter": {"invoiceType": {"eq": "PREVIEW"}}}
        }), Some(&token)).await;
        assert!(current.get("errors").is_none(), "{current:#}");
        let current_invoice = &invoices_page(&current)["edges"][0]["node"];
        assert_eq!(current_invoice["dateStart"], current_month.to_string());
        assert_eq!(current_invoice["invoiceType"], "PREVIEW");
        // Only in-month rows contribute to recorded usage and its rounded charges.
        let (units, subtotal) = if same_month { (3.0, 1192) } else { (1.5, 1128) };
        assert_eq!(current_invoice["subtotal"], subtotal);
        assert_eq!(current_invoice["extra"]["processed_data_gb"], units);
        assert_eq!(current_invoice["extra"]["task_usage_hours"], units);
        let projection = &current_invoice["projection"];
        let days = projection["days"].as_array().unwrap();
        let today_index = chrono::Datelike::day0(&today) as usize;
        assert_eq!(days[today_index]["date"], today.to_string());
        assert!(
            days[..today_index]
                .iter()
                .all(|day| day["projected"] == false)
        );
        assert!(
            days[today_index..]
                .iter()
                .all(|day| day["projected"] == true)
        );
        assert_eq!(days.first().unwrap()["date"], current_invoice["dateStart"]);
        assert_eq!(days.last().unwrap()["date"], current_invoice["dateEnd"]);
        assert_eq!(days.last().unwrap()["subtotal"], projection["subtotal"]);
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../../fixtures", scripts("data_planes"))
    )]
    async fn graphql_preview_page_only_requires_stats_for_selected_rows(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let tenant = "previewpage";
        let prefix = "previewpage/";
        let user_id = provision_test_tenant(&pool, tenant).await;
        sqlx::query("UPDATE tenants SET created_at = '2024-03-01' WHERE tenant = $1")
            .bind(prefix)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO internal.manual_bills (tenant, usd_cents, description, date_start, date_end) VALUES ($1, 700, 'Manual charge', '2024-03-01', '2024-03-31')")
            .bind(prefix).execute(&pool).await.unwrap();
        let (server, token) = start_server_and_token(&pool, user_id, tenant, mock_provider()).await;
        let filter = json!({"dateStart": {"gt": "2024-02-29", "lt": "2024-04-01"}});
        for (args, has_previous, has_next) in [
            (json!({"first": 0}), false, true),
            (json!({"last": 0}), true, false),
        ] {
            let response = fetch_page(&server, &token, prefix, filter.clone(), args).await;
            assert!(response.get("errors").is_none(), "{response:#}");
            let page = invoices_page(&response);
            assert_eq!(page["edges"], json!([]));
            assert_eq!(page["pageInfo"]["hasPreviousPage"], has_previous);
            assert_eq!(page["pageInfo"]["hasNextPage"], has_next);
        }
        let first = fetch_page(&server, &token, prefix, filter.clone(), json!({"first": 1})).await;
        assert!(first.get("errors").is_none(), "{first:#}");
        let page = invoices_page(&first);
        assert_eq!(page["edges"][0]["node"]["invoiceType"], "MANUAL");
        assert_eq!(page["pageInfo"]["hasNextPage"], true);
        let next = fetch_page(
            &server,
            &token,
            prefix,
            filter.clone(),
            json!({"first": 1, "after": cursor(page, "endCursor")}),
        )
        .await;
        assert!(
            next["errors"]
                .to_string()
                .contains("catalog stats are not configured"),
            "{next:#}"
        );
        let empty = fetch_page(
            &server,
            &token,
            prefix,
            json!({"invoiceType": {"eq": "FINAL"}}),
            json!({"first": 1}),
        )
        .await;
        assert!(empty.get("errors").is_none(), "{empty:#}");
        assert_eq!(invoices_page(&empty)["edges"].as_array().unwrap().len(), 0);
        let client = Arc::new(catalog_stats::test_util::connect_emulator("estuary-local").await);
        catalog_stats::test_util::delete_rows_with_prefix(&client, prefix)
            .await
            .unwrap();
        let configured = test_server::TestServer::start_with(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
            test_server::Options {
                catalog_stats: Some(client),
                ..Default::default()
            },
        )
        .await;
        let configured_token =
            configured.make_access_token(user_id, Some("previewpage@example.test"));
        let current: serde_json::Value = configured
            .graphql(
                &json!({
                    "query": INVOICE_DETAILS,
                    "variables": {"tenant": prefix, "first": 1, "withDays": true}
                }),
                Some(&configured_token),
            )
            .await;
        assert!(current.get("errors").is_none(), "{current:#}");
        let invoice = &invoices_page(&current)["edges"][0]["node"];
        assert_eq!(invoice["invoiceType"], "PREVIEW");
        assert_eq!(invoice.get("projection"), Some(&serde_json::Value::Null));
        assert!(invoice["subtotal"].is_number());

        let second = fetch_page(
            &configured,
            &configured_token,
            prefix,
            filter.clone(),
            json!({"first": 1, "after": cursor(page, "endCursor")}),
        )
        .await;
        assert_eq!(
            invoices_page(&second)["edges"][0]["node"]["invoiceType"],
            "PREVIEW",
            "{second:#}"
        );
        let back = fetch_page(
            &configured,
            &configured_token,
            prefix,
            filter,
            json!({"last": 1, "before": cursor(invoices_page(&second), "startCursor")}),
        )
        .await;
        assert_eq!(
            invoices_page(&back)["edges"][0]["node"]["invoiceType"],
            "MANUAL",
            "{back:#}"
        );
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../../fixtures", scripts("data_planes"))
    )]
    async fn graphql_preview_read_failure_and_authorization(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let owner = "previewowner";
        let target = "previewtarget";
        let owner_id = provision_test_tenant(&pool, owner).await;
        let target_id = provision_test_tenant(&pool, target).await;
        let client =
            Arc::new(catalog_stats::test_util::connect_emulator("nonexistent-instance").await);
        let server = test_server::TestServer::start_with(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
            test_server::Options {
                catalog_stats: Some(client),
                ..Default::default()
            },
        )
        .await;
        let target_token = server.make_access_token(target_id, Some("previewtarget@example.test"));
        let request = json!({
            "query": INVOICE_DETAILS,
            "variables": {"tenant": "previewtarget/", "first": 1, "filter": {"invoiceType": {"eq": "PREVIEW"}}}
        });
        let response: serde_json::Value = server.graphql(&request, Some(&target_token)).await;
        assert!(
            response["errors"]
                .to_string()
                .contains("reading daily billing statistics"),
            "{response:#}"
        );
        assert!(
            response["data"]["tenant"]["billing"]["invoices"].is_null(),
            "{response:#}"
        );
        let viewer_token = server.make_restricted_access_token(
            target_id,
            Some("previewtarget@example.test"),
            Some(vec!["Viewer".to_string()]),
            None,
        );
        let viewer_denied: serde_json::Value = server.graphql(&request, Some(&viewer_token)).await;
        let denied = &viewer_denied["errors"][0];
        assert_eq!(
            denied["path"],
            json!(["tenant", "billing"]),
            "{viewer_denied:#}"
        );
        assert_eq!(
            denied["extensions"]["code"], "FORBIDDEN",
            "{viewer_denied:#}"
        );

        let owner_token = server.make_access_token(owner_id, Some("previewowner@example.test"));
        let denied: serde_json::Value = server.graphql(&request, Some(&owner_token)).await;
        assert_eq!(
            denied["data"]["tenant"],
            serde_json::Value::Null,
            "{denied:#}"
        );
        assert!(denied.get("errors").is_some());
        assert!(
            !denied["errors"]
                .to_string()
                .contains("reading daily billing statistics")
        );
    }
}
