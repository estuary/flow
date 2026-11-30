# Billing types

Billing code shared by `agent`, `billing-integrations`, and `control-plane-api`. `lib.rs` defines Stripe metadata keys and invoice and payment provider types. `provider.rs` defines the `BillingProvider` trait, which `stripe_impl.rs` implements with Stripe. `db.rs` records a tenant's Stripe customer ID.

`trial_end` defines the calendar-month trial boundary used by tenant alerts and the
GraphQL billing plan.

## Invoice calculation

The calculation in `calculate.rs` separates numeric pricing and credit allocation
from invoice formatting. `BillingTerms` and the calculation inputs stay within
this crate; `Invoice` carries the invoice JSON.

`invoices::generate` reads billing terms and adjustments from PostgreSQL and daily
tenant usage from Bigtable. It returns the calculated invoices without writing
them to storage. Tenants are invoiced from the month they were created. PostgreSQL inputs are read in one snapshot, and the transaction
is released before reading Bigtable.

`invoices::Preview` loads one tenant's terms, adjustments, and daily usage
for an unfrozen month. Its invoice and daily projection share those inputs.
A current-month projection requires usage on at least one UTC date 7 to 14
days ago, inclusive. It averages usage over the last seven completed UTC
days, counting missing days as zero. It adds the remaining fraction of
today's estimate to recorded usage and uses the full average for later days.
Prior-month usage contributes only to the forecast.

`invoices::freeze` reads usage, calculates invoices, and inserts them in serial
batches of 500 tenants. It refuses a month that hasn't ended. One PostgreSQL transaction commits all frozen invoices;
a read, calculation, or insertion failure rolls back earlier batches. The write
transaction stays open during subsequent Bigtable reads. Without named tenants, reruns retain invoices
already frozen for that tenant and month. Named tenants have their frozen `report` replaced. Either way, Stripe invoice IDs are retained.
The PostgreSQL and Bigtable reads do not share a snapshot.

Calculation takes a year and `chrono::Month` to select a UTC calendar month.
Charges use cumulative integer bytes and seconds rounded up to billable GB and
hours, with amounts calculated in cents.
Each day is allocated the change in cumulative tier price, so credits apply to
usage in the applicable free or trial period. Only `self_serve` tenants get
free-tier and trial credits. Usage fields also show fractional
GB and hours for display. Months with no usage still include recurring fees and
adjustments.

Run focused checks through `mise exec -- cargo nextest run -p billing-types`. Integration
tests require this checkout's `local:supabase` and `local:bigtable` services.

The Stripe client uses Rustls with AWS-LC and system trust roots. The SDK pins the Stripe API version for outbound requests. `stripe_fixtures.rs` supplies synthetic objects for the in-memory provider and billing tests.
