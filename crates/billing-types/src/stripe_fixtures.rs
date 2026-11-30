//! Synthetic Stripe objects used by the in-memory billing provider and billing tests.

pub fn customer() -> stripe_shared::Customer {
    serde_json::from_value(serde_json::json!({
        "id": "cus_test",
        "created": 0,
        "livemode": false
    }))
    .expect("valid Stripe fixture")
}

pub fn invoice() -> stripe_shared::Invoice {
    serde_json::from_value(serde_json::json!({
        "id": "in_test",
        "amount_due": 0,
        "amount_overpaid": 0,
        "amount_paid": 0,
        "amount_remaining": 0,
        "amount_shipping": 0,
        "attempt_count": 0,
        "attempted": false,
        "automatic_tax": {
            "enabled": false
        },
        "collection_method": "charge_automatically",
        "created": 0,
        "currency": "usd",
        "default_tax_rates": [],
        "discounts": [],
        "issuer": {
            "type": "self"
        },
        "lines": {
            "object": "list",
            "data": [],
            "has_more": false,
            "url": "/v1/invoices/in_test/lines"
        },
        "livemode": false,
        "payment_settings": {},
        "period_end": 0,
        "period_start": 0,
        "post_payment_credit_notes_amount": 0,
        "pre_payment_credit_notes_amount": 0,
        "starting_balance": 0,
        "status_transitions": {},
        "subtotal": 0,
        "total": 0
    }))
    .expect("valid Stripe fixture")
}

pub fn setup_intent() -> stripe_shared::SetupIntent {
    serde_json::from_value(serde_json::json!({
        "id": "seti_test",
        "created": 0,
        "livemode": false,
        "payment_method_types": [
            "card"
        ],
        "status": "succeeded",
        "usage": "off_session"
    }))
    .expect("valid Stripe fixture")
}

pub fn payment_method() -> stripe_shared::PaymentMethod {
    serde_json::from_value(serde_json::json!({
        "id": "pm_test",
        "billing_details": {},
        "created": 0,
        "livemode": false,
        "type": "card"
    }))
    .expect("valid Stripe fixture")
}

pub fn payment_method_card() -> stripe_shared::PaymentMethodCard {
    serde_json::from_value(serde_json::json!({
        "brand": "visa",
        "exp_month": 12,
        "exp_year": 2030,
        "funding": "credit",
        "last4": "4242"
    }))
    .expect("valid Stripe fixture")
}

pub fn payment_intent() -> stripe_shared::PaymentIntent {
    serde_json::from_value(serde_json::json!({
        "id": "pi_test",
        "amount": 0,
        "amount_capturable": 0,
        "amount_received": 0,
        "capture_method": "automatic",
        "confirmation_method": "automatic",
        "created": 0,
        "currency": "usd",
        "livemode": false,
        "metadata": {},
        "payment_method_types": [
            "card"
        ],
        "status": "succeeded"
    }))
    .expect("valid Stripe fixture")
}

pub fn charge() -> stripe_shared::Charge {
    serde_json::from_value(serde_json::json!({
        "id": "ch_test",
        "amount": 0,
        "amount_captured": 0,
        "amount_refunded": 0,
        "billing_details": {},
        "captured": true,
        "created": 0,
        "currency": "usd",
        "disputed": false,
        "livemode": false,
        "metadata": {},
        "paid": true,
        "refunded": false,
        "status": "succeeded"
    }))
    .expect("valid Stripe fixture")
}

pub fn payment_method_details() -> stripe_shared::PaymentMethodDetails {
    serde_json::from_value(serde_json::json!({
        "type": "card"
    }))
    .expect("valid Stripe fixture")
}

pub fn payment_method_details_card() -> stripe_shared::PaymentMethodDetailsCard {
    serde_json::from_value(serde_json::json!({
        "exp_month": 12,
        "exp_year": 2030
    }))
    .expect("valid Stripe fixture")
}

pub fn billing_details() -> stripe_shared::BillingDetails {
    serde_json::from_value(serde_json::json!({})).expect("valid Stripe fixture")
}

pub fn address() -> stripe_shared::Address {
    serde_json::from_value(serde_json::json!({})).expect("valid Stripe fixture")
}

pub fn invoice_setting_customer_setting() -> stripe_shared::InvoiceSettingCustomerSetting {
    serde_json::from_value(serde_json::json!({})).expect("valid Stripe fixture")
}

pub fn payment_method_us_bank_account() -> stripe_shared::PaymentMethodUsBankAccount {
    serde_json::from_value(serde_json::json!({})).expect("valid Stripe fixture")
}
