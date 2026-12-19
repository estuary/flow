use crate::stripe_utils::Invoice;
use anyhow::Context;
use chrono::{Duration, NaiveDate, Utc};
use clap::Args;
use futures::{
    TryFutureExt,
    stream::{self, StreamExt},
};
use indicatif::{ProgressBar, ProgressStyle};
use itertools::Itertools;
use num_format::{Locale, ToFormattedString};
use std::collections::HashSet;
use stripe::Client;
use stripe_shared::InvoiceId;

const PROGRESS_BAR_TEMPLATE: &str = "{spinner} [{elapsed_precise}] [{bar:40}] {pos}/{len} {msg}";

#[derive(Debug, Args)]
#[clap(rename_all = "kebab-case")]
/// Process and finalize invoices for a specific billing period. Invoices with auto_advance enabled will be charged automatically by Stripe.
pub struct SendInvoices {
    /// Stripe API key.
    #[clap(long)]
    pub stripe_api_key: String,
    /// Control-plane DB connection string
    #[clap(long)]
    pub connection_string: String,
    /// The month to send invoices for: YYYY-MM (also accepts YYYY-MM-01)
    #[clap(long, value_parser = crate::parse_month)]
    pub month: NaiveDate,
    /// A list of tenants to exclude
    #[clap(long, value_delimiter = ',', conflicts_with = "tenants")]
    pub exclude_tenants: Vec<String>,
    /// A list of tenants to include (if set, excludes all others)
    #[clap(long, value_delimiter = ',', required_unless_present = "all_tenants")]
    pub tenants: Vec<String>,
    /// Whether to run on all tenants
    #[clap(long, conflicts_with = "tenants")]
    pub all_tenants: bool,
    /// Check for and fix invoices with auto_advance turned off
    #[clap(long)]
    pub fix_auto_advance: bool,
}

pub async fn do_send_invoices(cmd: &SendInvoices) -> anyhow::Result<()> {
    let stripe_client = stripe::ClientBuilder::new(cmd.stripe_api_key.to_owned())
        .request_strategy(stripe::RequestStrategy::ExponentialBackoff(4))
        .build()?;
    let month_human_repr = cmd.month.format("%B %Y");
    tracing::info!("Loading invoice targets from the database for {month_human_repr}");

    // 1. Load the month's bills, then fetch each bill's recorded invoice
    let db_pool = crate::connect_db(&cmd.connection_string, 1).await?;
    let mut invoice_rows =
        crate::publish::load_invoices(&db_pool, cmd.month, &cmd.tenants, &cmd.exclude_tenants)
            .await
            .context("Loading invoice targets from billing database")?;
    db_pool.close().await;
    // Most usage bills have no recorded invoice because publish skipped them.
    // Manual bills are kept either way, so an unpublished one gets the warning below.
    invoice_rows.retain(|row| {
        row.stripe_invoice_id.is_some()
            || row.metadata().invoice_type == billing_types::InvoiceType::Manual
    });

    tracing::info!(
        "Fetching {} recorded invoices from Stripe",
        invoice_rows.len()
    );
    let pb = ProgressBar::new(invoice_rows.len() as u64);
    pb.set_message("fetching recorded invoices");
    pb.set_style(ProgressStyle::with_template(PROGRESS_BAR_TEMPLATE).unwrap());
    let fetched = stream::iter(invoice_rows.into_iter().map(|row| {
        let stripe_client = &stripe_client;
        let pb = pb.clone();
        async move {
            let metadata = row.metadata();
            let result = retrieve_recorded_invoice(
                stripe_client,
                row.stripe_invoice_id.as_deref(),
                row.stripe_customer_id.as_deref(),
                &metadata,
            )
            .await;
            pb.inc(1);
            (row, metadata, result)
        }
    }))
    .buffered(10)
    .collect::<Vec<_>>()
    .await;
    pb.finish_with_message("Finished fetching recorded invoices");

    let mut draft_invoices = Vec::new();
    let mut finalized_invoices = Vec::new();
    let mut failures = 0;
    for (row, metadata, result) in fetched {
        match result {
            Ok(Some(invoice)) => match invoice.status() {
                Some(stripe_shared::InvoiceStatus::Draft) => draft_invoices.push(invoice),
                Some(stripe_shared::InvoiceStatus::Open) => finalized_invoices.push(invoice),
                _ => {
                    tracing::info!(tenant = %metadata.tenant, stripe_invoice_id = ?row.stripe_invoice_id, "Skipping invoice that is no longer draft or open")
                }
            },
            Ok(None) => {
                tracing::warn!(tenant = %metadata.tenant, period_start = %metadata.period_start, period_end = %metadata.period_end, "Skipping manual bill without a recorded Stripe invoice ID; publish it first")
            }
            Err(error) => {
                failures += 1;
                tracing::error!(tenant = %metadata.tenant, stripe_invoice_id = ?row.stripe_invoice_id, error = %format!("{error:#}"), "Failed to retrieve recorded Stripe invoice");
            }
        }
    }

    tracing::info!(
        "Fetched {} draft invoices for {month_human_repr}.",
        draft_invoices.len()
    );

    let selected_drafts = draft_invoices.len();
    draft_invoices = update_draft_collection_methods(&stripe_client, draft_invoices).await?;
    failures += selected_drafts - draft_invoices.len();

    if !draft_invoices.is_empty() {
        print_invoice_table("Invoices to finalize", &draft_invoices);
        prompt_to_continue("Enter Y to finalize these invoices, or anything else to abort: ")
            .await?;

        // 2b. Move the draft invoices to the `open` state
        let selected = draft_invoices.len();
        let mut finalized = finalize_invoices(&stripe_client, draft_invoices).await?;
        failures += selected - finalized.len();
        finalized_invoices.append(&mut finalized);
    }

    if finalized_invoices.is_empty() {
        tracing::info!("No invoices to send for {month_human_repr}");
    }

    // 2c. Check for and fix auto_advance if flag is set
    if cmd.fix_auto_advance {
        failures += check_and_fix_auto_advance(&stripe_client, &finalized_invoices).await?;
    }

    // 3. Show final status of invoices (auto-advance will handle charging automatically)
    if !finalized_invoices.is_empty() {
        print_invoice_table("Final invoice status", &finalized_invoices);
        tracing::info!(
            "Processed {} invoices for {month_human_repr}. Invoices with auto_advance enabled will be charged automatically by Stripe.",
            finalized_invoices.len()
        );
    }
    anyhow::ensure!(
        failures == 0,
        "Failed to process {failures} invoice(s); review the errors above before retrying"
    );
    Ok(())
}

async fn retrieve_recorded_invoice(
    stripe_client: &Client,
    recorded_id: Option<&str>,
    expected_customer: Option<&str>,
    metadata: &billing_types::InvoiceMetadata,
) -> anyhow::Result<Option<Invoice>> {
    let Some(recorded_id) = recorded_id else {
        return Ok(None);
    };
    let invoice_id: InvoiceId = recorded_id
        .parse()
        .with_context(|| format!("Invalid recorded Stripe invoice ID {recorded_id}"))?;
    let invoice = stripe_billing::invoice::RetrieveInvoice::new(invoice_id.clone())
        .expand(vec!["customer".to_owned()])
        .send(stripe_client)
        .await?;
    let expected_customer = expected_customer
        .with_context(|| format!("No recorded Stripe customer for invoice {invoice_id}"))?;
    crate::stripe_utils::verify_invoice_customer(&invoice, expected_customer)?;
    Ok(Some(Invoice::with_metadata(invoice, metadata.clone())?))
}

/// Invoices that are created with the `charge_automatically` collection method
/// can only proceed if the customer has a payment method on file. If not, the
/// invoice's collection method must be changed to 'send_invoice' and a due date
/// must be set in order to send the notification for manual payment.
async fn update_draft_collection_methods(
    stripe_client: &Client,
    mut to_update: Vec<Invoice>,
) -> anyhow::Result<Vec<Invoice>> {
    let mut valid = Vec::new();
    let mut needs_update = HashSet::new();
    for inv in to_update {
        match collection_method_needs_update(&inv)
            .context("Invalid draft collection configuration; rerun publish-invoices")
        {
            Ok(update) => {
                if update {
                    needs_update.insert(inv.id().clone());
                }
                valid.push(inv);
            }
            Err(error) => {
                tracing::error!(invoice = %inv.id(), tenant = %inv.tenant(), error = %format!("{error:#}"), "Skipping invoice")
            }
        }
    }
    to_update = valid;

    // Modify the table row for those that need to be updated showing the transition
    let table_rows = to_update
        .iter()
        .filter_map(|inv| {
            if needs_update.contains(inv.id()) {
                let mut row = inv.to_table_row();
                row[4] = comfy_table::Cell::new("charge_automatically => send_invoice")
                    .fg(comfy_table::Color::Yellow)
                    .add_attribute(comfy_table::Attribute::Bold);
                Some(row)
            } else {
                None
            }
        })
        .collect_vec();

    if !table_rows.is_empty() {
        let table = build_invoice_table(table_rows, None);
        println!(
            "\nThe following draft invoices will be updated to use the 'send_invoice' collection method:"
        );
        println!("{}", table);

        prompt_to_continue("Enter Y to update collection methods, or anything else to abort: ")
            .await?;

        let (updates, mut unchanged): (Vec<_>, Vec<_>) = to_update
            .into_iter()
            .partition(|inv| needs_update.contains(inv.id()));
        unchanged.extend(update_collection_methods(stripe_client, updates).await?);
        to_update = unchanged;
    }

    Ok(to_update)
}

async fn update_collection_methods(
    stripe_client: &Client,
    invoices: Vec<Invoice>,
) -> anyhow::Result<Vec<Invoice>> {
    let pb = ProgressBar::new(invoices.len() as u64);
    pb.set_message("updating collection method");
    pb.set_style(ProgressStyle::with_template(PROGRESS_BAR_TEMPLATE).unwrap());
    let mut updated = Vec::new();
    for inv in invoices {
        let res: Result<stripe_shared::Invoice, _> =
            stripe_billing::invoice::UpdateInvoice::new(inv.id().clone())
                .collection_method(stripe_shared::InvoiceCollectionMethod::SendInvoice)
                .due_date((Utc::now() + Duration::days(30)).timestamp())
                .send(stripe_client)
                .await;
        match res {
            Ok(mut invoice) => {
                invoice.customer = inv.customer.clone();
                updated.push(Invoice::with_metadata(invoice, inv.metadata().clone())?);
            }
            Err(e) => {
                tracing::error!(
                    invoice = %inv.id(),
                    tenant = %inv.tenant(),
                    error = %format!("{e:#}"),
                    "Skipping invoice after collection method update failed"
                );
            }
        }
        pb.inc(1);
    }
    pb.finish_with_message("Collection method update complete");
    Ok(updated)
}

// Missing payment methods are a late collection decision. Incorrect manual
// invoice configuration must be repaired by publish before operator approval.
fn collection_method_needs_update(invoice: &Invoice) -> anyhow::Result<bool> {
    let method = &invoice.collection_method;
    anyhow::ensure!(
        !invoice.is_manual() || method == &stripe_shared::InvoiceCollectionMethod::SendInvoice,
        "manual invoice must use send_invoice"
    );
    if method == &stripe_shared::InvoiceCollectionMethod::SendInvoice {
        return Ok(false);
    }
    anyhow::ensure!(
        invoice.customer().is_some(),
        "missing expanded Stripe customer"
    );
    Ok(!invoice.has_cc())
}

// Finalizes the invoices and re-fetches them to ensure we have the correct state
// This calls `/invoices/{id}/finalize` to move draft invoices to the `open` state
async fn finalize_invoices(
    stripe_client: &Client,
    to_finalize: Vec<Invoice>,
) -> anyhow::Result<Vec<Invoice>> {
    let pb = ProgressBar::new(to_finalize.len() as u64);
    pb.set_message("finalizing invoices");
    pb.set_style(ProgressStyle::with_template(PROGRESS_BAR_TEMPLATE).unwrap());
    let finalize_futs = to_finalize.into_iter().map(|row| {
        let stripe_client = stripe_client;
        let pb = pb.clone();
        let context = format!("Invoice {} (tenant: {})", row.id(), row.tenant());
        async move {
            // The operator can pause at the prompt. Re-read before enabling collection,
            // and require another send run if the approved collection decision changed.
            let current = Invoice::with_metadata(
                stripe_billing::invoice::RetrieveInvoice::new(row.id().clone()).expand(vec!["customer".to_owned()]).send(stripe_client)
                    .await
                    .with_context(|| {
                        format!("Refreshing invoice {} before finalization", row.id())
                    })?,
                row.metadata().clone(),
            )?;
            anyhow::ensure!(
                current.status() == Some(stripe_shared::InvoiceStatus::Draft),
                "invoice {} is no longer a draft",
                row.id()
            );
            anyhow::ensure!(
                current.collection_method == row.collection_method
                    && !collection_method_needs_update(&current).context(
                        "Invalid draft collection configuration; rerun publish-invoices"
                    )?,
                "invoice {} collection decision changed; rerun send-invoices",
                row.id()
            );
            stripe_billing::invoice::FinalizeInvoiceInvoice::new(row.id().clone())
                .auto_advance(true).send(stripe_client)
            .await
            .context("Finalizing invoice")?;
            pb.inc(1);

            let invoice = stripe_billing::invoice::RetrieveInvoice::new(row.id().clone()).expand(vec!["customer".to_owned()]).send(stripe_client)
            .await
            .context(
                "Invoice was finalized but could not be read back; check Stripe before retrying",
            )?;
            Invoice::with_metadata(invoice, row.metadata().clone())
        }
        .map_err(move |error: anyhow::Error| error.context(context))
    });
    let finalize_results = stream::iter(finalize_futs)
        .buffer_unordered(10)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .filter(|res: &anyhow::Result<Invoice>| {
            if let Err(e) = res {
                tracing::error!(error = %format!("{e:#}"), "Failed to process invoice");
                return false;
            }
            true
        })
        .map(Result::unwrap)
        .collect::<Vec<_>>();

    pb.finish_with_message("Finished finalizing invoices");

    Ok(finalize_results)
}

async fn check_and_fix_auto_advance(
    stripe_client: &Client,
    invoices: &[Invoice],
) -> anyhow::Result<usize> {
    // Find invoices with auto_advance turned off
    let needs_auto_advance_fix: Vec<Invoice> = invoices
        .iter()
        .filter(|inv| {
            inv.auto_advance.map_or(false, |aa| !aa)
                && matches!(inv.status(), Some(stripe_shared::InvoiceStatus::Open))
        })
        .cloned()
        .collect();

    if needs_auto_advance_fix.is_empty() {
        return Ok(0);
    }

    // Show table of invoices that need auto_advance fixed
    let table_rows: Vec<_> = needs_auto_advance_fix
        .iter()
        .map(|inv| {
            let mut row = inv.to_table_row();
            row.push(
                comfy_table::Cell::new("auto_advance: false => true")
                    .fg(comfy_table::Color::Yellow)
                    .add_attribute(comfy_table::Attribute::Bold),
            );
            row
        })
        .collect();

    if !table_rows.is_empty() {
        let mut table = comfy_table::Table::new();
        table
            .load_preset(comfy_table::presets::UTF8_FULL)
            .apply_modifier(comfy_table::modifiers::UTF8_ROUND_CORNERS)
            .apply_modifier(comfy_table::modifiers::UTF8_SOLID_INNER_BORDERS);

        let mut header = Invoice::table_header();
        header.push("Auto Advance Update");
        table.set_header(header);

        for row in table_rows {
            table.add_row(row);
        }

        println!("\nThe following open invoices have auto_advance turned off and will be updated:");
        println!("{}", table);

        prompt_to_continue(
            "Enter Y to turn on auto_advance for these invoices, or anything else to skip: ",
        )
        .await?;

        // Update auto_advance to true
        return update_auto_advance(stripe_client, needs_auto_advance_fix).await;
    }

    Ok(0)
}

async fn update_auto_advance(
    stripe_client: &Client,
    invoices: Vec<Invoice>,
) -> anyhow::Result<usize> {
    let pb = ProgressBar::new(invoices.len() as u64);
    pb.set_message("updating auto_advance");
    pb.set_style(ProgressStyle::with_template(PROGRESS_BAR_TEMPLATE).unwrap());

    let mut failures = 0;
    for inv in invoices {
        let res: anyhow::Result<stripe_shared::Invoice> = async {
            let current = Invoice::with_metadata(
                stripe_billing::invoice::RetrieveInvoice::new(inv.id().clone()).expand(vec!["customer".to_owned()]).send(stripe_client).await?,
                inv.metadata().clone(),
            )?;
            anyhow::ensure!(
                current.status() == Some(stripe_shared::InvoiceStatus::Open),
                "invoice is no longer open"
            );
            anyhow::ensure!(
                !collection_method_needs_update(&current)
                    .context("Open invoice requires explicit correction in Stripe")?,
                "open invoice needs collection-method correction in Stripe; leaving auto_advance disabled"
            );
            stripe_billing::invoice::UpdateInvoice::new(inv.id().clone())
                .auto_advance(true).send(stripe_client).await.context("Enabling invoice collection")
        }.await;

        match res {
            Ok(_) => {
                pb.println(format!(
                    "Updated auto_advance for invoice {} (tenant: {})",
                    inv.id(),
                    inv.tenant()
                ));
            }
            Err(e) => {
                failures += 1;
                tracing::error!(
                    invoice = %inv.id(),
                    tenant = %inv.tenant(),
                    error = %format!("{e:#}"),
                    "Failed to update auto_advance for invoice"
                );
            }
        }
        pb.inc(1);
    }

    pb.finish_with_message("Auto-advance updates complete");
    Ok(failures)
}

fn build_invoice_table<I>(rows: I, subtotal: Option<f64>) -> comfy_table::Table
where
    I: IntoIterator<Item = Vec<comfy_table::Cell>>,
{
    let mut table = comfy_table::Table::new();
    table
        .load_preset(comfy_table::presets::UTF8_FULL)
        .apply_modifier(comfy_table::modifiers::UTF8_ROUND_CORNERS)
        .apply_modifier(comfy_table::modifiers::UTF8_SOLID_INNER_BORDERS);
    table.set_header(Invoice::table_header());
    for row in rows {
        table.add_row(row);
    }
    if let Some(subtotal) = subtotal {
        let subtotal_int = subtotal.trunc() as i64;
        let subtotal_cents = (subtotal.fract() * 100.0).round() as u8;
        let formatted_subtotal = format!(
            "${}.{:02}",
            subtotal_int.to_formatted_string(&Locale::en),
            subtotal_cents
        );
        table.add_row(vec![
            comfy_table::Cell::new("Subtotal").add_attribute(comfy_table::Attribute::Bold),
            comfy_table::Cell::new(formatted_subtotal).add_attribute(comfy_table::Attribute::Bold),
            comfy_table::Cell::new(""),
            comfy_table::Cell::new(""),
            comfy_table::Cell::new(""),
            comfy_table::Cell::new(""),
        ]);
    }
    table
}

fn print_invoice_table(title: &str, rows: &[Invoice]) {
    let subtotal: f64 = rows.iter().map(|r| r.amount()).sum();
    let table = build_invoice_table(
        rows.iter().map(|row| {
            let cells = row.to_table_row();
            if row.collection_method == stripe_shared::InvoiceCollectionMethod::ChargeAutomatically
                && !row.has_cc()
            {
                let mut red_cells = cells
                    .into_iter()
                    .map(|cell| cell.fg(comfy_table::Color::Red))
                    .collect::<Vec<_>>();

                red_cells[4] = comfy_table::Cell::new("!! Missing default payment method !!")
                    .fg(comfy_table::Color::Red);
                red_cells
            } else {
                cells
            }
        }),
        Some(subtotal),
    );
    println!("\n{title}:");
    println!("{}", table);
}

async fn prompt_to_continue(message: &str) -> anyhow::Result<()> {
    let message = message.to_string();
    let proceed = tokio::task::spawn_blocking(move || {
        println!("\n{}", message);
        let mut buf = String::with_capacity(8);
        match std::io::stdin().read_line(&mut buf) {
            Ok(_) => buf.trim().eq_ignore_ascii_case("y"),
            Err(err) => {
                tracing::error!(error = %err, "failed to read from stdin");
                false
            }
        }
    })
    .await
    .expect("failed to join spawned task");
    if proceed {
        Ok(())
    } else {
        Err(anyhow::anyhow!("Aborted by user."))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stripe_stub::stripe_stub;
    use billing_types::InvoiceType;

    fn invoice(manual: bool, has_payment_method: bool) -> Invoice {
        Invoice::with_metadata(
            stripe_shared::Invoice {
                id: Some("in_test".parse().unwrap()),
                status: Some(stripe_shared::InvoiceStatus::Draft),
                collection_method: stripe_shared::InvoiceCollectionMethod::ChargeAutomatically,
                customer: Some(stripe_types::Expandable::Object(Box::new(
                    stripe_shared::Customer {
                        id: "cus_test".parse().unwrap(),
                        invoice_settings: Some(stripe_shared::InvoiceSettingCustomerSetting {
                            default_payment_method: has_payment_method
                                .then(|| stripe_types::Expandable::Id("pm_test".parse().unwrap())),
                            ..billing_types::stripe_fixtures::invoice_setting_customer_setting()
                        }),
                        ..billing_types::stripe_fixtures::customer()
                    },
                ))),
                metadata: None,
                ..billing_types::stripe_fixtures::invoice()
            },
            billing_types::InvoiceMetadata {
                tenant: "acmeCo/".to_string(),
                invoice_type: if manual {
                    InvoiceType::Manual
                } else {
                    InvoiceType::Final
                },
                period_start: "2026-08-01".to_string(),
                period_end: "2026-08-31".to_string(),
            },
        )
        .unwrap()
    }

    #[tokio::test]
    async fn recorded_id_retrieval_checks_customer_and_keeps_database_context() {
        let cases = [
            (Some("cus_recorded"), Some("cus_recorded"), false, true),
            (Some("cus_recorded"), Some("cus_recorded"), true, true),
            (Some("cus_other"), Some("cus_recorded"), false, false),
            (Some("cus_other"), Some("cus_recorded"), true, false),
            (None, Some("cus_recorded"), false, false),
            (Some("cus_recorded"), None, false, false),
            (None, None, false, false),
        ];
        for (actual_customer, expected_customer, expanded, accepted) in cases {
            let customer = actual_customer.map(|id| {
                if expanded {
                    stripe_types::Expandable::Object(Box::new(stripe_shared::Customer {
                        id: id.parse().unwrap(),
                        ..billing_types::stripe_fixtures::customer()
                    }))
                } else {
                    stripe_types::Expandable::Id(id.parse().unwrap())
                }
            });
            let response_invoice = stripe_shared::Invoice {
                id: Some("in_recorded".parse().unwrap()),
                status: Some(stripe_shared::InvoiceStatus::Draft),
                collection_method: stripe_shared::InvoiceCollectionMethod::SendInvoice,
                customer,
                metadata: None,
                ..billing_types::stripe_fixtures::invoice()
            };
            let (client, requests) = stripe_stub(vec![(
                axum::http::StatusCode::OK,
                serde_json::to_value(&response_invoice).unwrap(),
            )])
            .await;
            let metadata = billing_types::InvoiceMetadata {
                tenant: "acmeCo/".to_string(),
                invoice_type: InvoiceType::Manual,
                period_start: "2026-07-15".to_string(),
                period_end: "2026-09-14".to_string(),
            };
            let result = retrieve_recorded_invoice(
                &client,
                Some("in_recorded"),
                expected_customer,
                &metadata,
            )
            .await;
            if accepted {
                let invoice = result.unwrap().unwrap();
                assert_eq!(invoice.tenant(), "acmeCo/");
                assert!(invoice.is_manual());
                assert_eq!(invoice.metadata().period_start, "2026-07-15");
            } else {
                assert!(result.unwrap_err().to_string().contains("customer"));
            }
            assert_eq!(
                *requests.lock().unwrap(),
                ["GET /v1/invoices/in_recorded?expand[0]=customer"]
            );
        }
    }

    #[test]
    fn collection_policy() {
        for has_payment_method in [false, true] {
            let mut manual = invoice(true, has_payment_method);
            assert!(
                collection_method_needs_update(&manual)
                    .unwrap_err()
                    .to_string()
                    .contains("manual invoice")
            );
            manual.collection_method = stripe_shared::InvoiceCollectionMethod::SendInvoice;
            assert!(!collection_method_needs_update(&manual).unwrap());

            let mut usage = invoice(false, has_payment_method);
            assert_eq!(
                collection_method_needs_update(&usage).unwrap(),
                !has_payment_method
            );
            usage.collection_method = stripe_shared::InvoiceCollectionMethod::SendInvoice;
            assert!(!collection_method_needs_update(&usage).unwrap());
        }
    }

    #[tokio::test]
    async fn failed_conversion_is_excluded_from_finalization() {
        let mut successful = invoice(false, false);
        successful.id = Some("in_success".parse().unwrap());
        let mut converted = successful.clone();
        converted.collection_method = stripe_shared::InvoiceCollectionMethod::SendInvoice;
        let mut finalized = converted.clone();
        finalized.status = Some(stripe_shared::InvoiceStatus::Open);
        let (client, requests) = stripe_stub(vec![
            (axum::http::StatusCode::BAD_REQUEST, serde_json::json!({"error": {"type": "invalid_request_error", "message": "update failed"}})),
            (axum::http::StatusCode::OK, serde_json::to_value(&*converted).unwrap()),
            (axum::http::StatusCode::OK, serde_json::to_value(&*converted).unwrap()),
            (axum::http::StatusCode::OK, serde_json::to_value(&*finalized).unwrap()),
            (axum::http::StatusCode::OK, serde_json::to_value(&*finalized).unwrap()),
        ]).await;
        let updated = update_collection_methods(&client, vec![invoice(false, false), successful])
            .await
            .unwrap();
        assert_eq!(updated.len(), 1);
        let finalized = finalize_invoices(&client, updated).await.unwrap();
        assert_eq!(finalized.len(), 1);
        assert_eq!(
            *requests.lock().unwrap(),
            [
                "POST /v1/invoices/in_test",
                "POST /v1/invoices/in_success",
                "GET /v1/invoices/in_success?expand[0]=customer",
                "POST /v1/invoices/in_success/finalize",
                "GET /v1/invoices/in_success?expand[0]=customer",
            ]
        );
    }

    #[tokio::test]
    async fn payment_method_removed_after_confirmation_prevents_finalization() {
        let (client, requests) = stripe_stub(vec![(
            axum::http::StatusCode::OK,
            serde_json::to_value(&*invoice(false, false)).unwrap(),
        )])
        .await;
        assert!(
            finalize_invoices(&client, vec![invoice(false, true)])
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            *requests.lock().unwrap(),
            ["GET /v1/invoices/in_test?expand[0]=customer"]
        );
    }

    #[tokio::test]
    async fn only_valid_open_invoices_can_enable_collection() {
        for (manual, has_payment_method, valid) in [
            (false, false, false),
            (true, true, false),
            (false, true, true),
        ] {
            let mut current = invoice(manual, has_payment_method);
            current.status = Some(stripe_shared::InvoiceStatus::Open);
            let response = (
                axum::http::StatusCode::OK,
                serde_json::to_value(&*current).unwrap(),
            );
            let (client, requests) = stripe_stub(vec![response.clone(), response]).await;
            // The second response is used only when collection is allowed.
            let expected = if valid {
                vec![
                    "GET /v1/invoices/in_test?expand[0]=customer",
                    "POST /v1/invoices/in_test",
                ]
            } else {
                vec!["GET /v1/invoices/in_test?expand[0]=customer"]
            };
            let failures = update_auto_advance(&client, vec![current]).await.unwrap();
            assert_eq!(failures, usize::from(!valid));
            assert_eq!(*requests.lock().unwrap(), expected);
        }
    }
}
