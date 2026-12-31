use billing_types::{BillingProvider, StripeBillingProvider};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
};

#[derive(Clone)]
struct StubState {
    responses: Arc<Mutex<VecDeque<(axum::http::StatusCode, serde_json::Value)>>>,
    requests: Arc<Mutex<Vec<Request>>>,
}
#[derive(Debug)]
struct Request {
    path: String,
    headers: axum::http::HeaderMap,
    form: HashMap<String, String>,
}
/// Records the request's path and its parameters, from the query of a GET or the body of a POST.
async fn record(
    axum::extract::State(state): axum::extract::State<StubState>,
    uri: axum::http::Uri,
    headers: axum::http::HeaderMap,
    axum::Form(form): axum::Form<HashMap<String, String>>,
) -> (axum::http::StatusCode, axum::Json<serde_json::Value>) {
    state.requests.lock().unwrap().push(Request {
        path: uri.path().to_string(),
        headers,
        form,
    });
    let (status, body) = state.responses.lock().unwrap().pop_front().unwrap_or_else(|| (
        axum::http::StatusCode::BAD_REQUEST,
        serde_json::json!({"error": {"type": "invalid_request_error", "message": "unexpected request"}}),
    ));
    (status, axum::Json(body))
}
async fn stripe_provider(
    responses: Vec<(axum::http::StatusCode, serde_json::Value)>,
) -> (StripeBillingProvider, StubState) {
    let state = StubState {
        responses: Arc::new(Mutex::new(responses.into_iter().collect())),
        requests: Arc::new(Mutex::new(Vec::new())),
    };
    let app = axum::Router::new()
        .fallback(record)
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (
        StripeBillingProvider::from_client(stripe::Client::from_url(url.as_str(), "test")),
        state,
    )
}
fn customer(id: &str, metadata: serde_json::Value) -> serde_json::Value {
    serde_json::json!({"id": id, "object": "customer", "created": 0, "livemode": false, "metadata": metadata})
}
#[tokio::test]
async fn create_customer_is_idempotent_per_tenant_and_tagged_with_it() {
    let tenant = "acmeCo/";
    let (provider, state) = stripe_provider(vec![(
        axum::http::StatusCode::OK,
        customer("cus_test", serde_json::json!({})),
    )])
    .await;
    let metadata = HashMap::from([
        (
            "estuary.dev/tenant_name".to_string(),
            "wrong-tenant".to_string(),
        ),
        ("custom-field".to_string(), "preserved".to_string()),
    ]);
    provider
        .create_customer(tenant, None, None, metadata)
        .await
        .unwrap();
    let requests = state.requests.lock().unwrap();
    let request = &requests[0];
    assert_eq!(
        request.headers.get("idempotency-key").unwrap(),
        "flow-customer-create:acmeCo/"
    );
    assert_eq!(request.form["name"], tenant);
    assert_eq!(request.form["metadata[estuary.dev/tenant_name]"], tenant);
    assert_eq!(request.form["metadata[custom-field]"], "preserved");
    assert!(!request.form.contains_key("email"));
}

#[tokio::test]
async fn retrieve_invoice_maps_only_not_found_to_none() {
    let (provider, state) = stripe_provider(vec![
        (
            axum::http::StatusCode::NOT_FOUND,
            serde_json::json!({"error": {"type": "invalid_request_error", "message": "No such invoice"}}),
        ),
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            serde_json::json!({"error": {"type": "api_error", "message": "unavailable"}}),
        ),
    ])
    .await;
    let id: stripe::InvoiceId = "in_missing".parse().unwrap();
    assert!(provider.retrieve_invoice(&id).await.unwrap().is_none());
    let error = provider.retrieve_invoice(&id).await.unwrap_err();
    assert!(format!("{error:#}").contains("500") || format!("{error:#}").contains("unavailable"));
    let requests = state.requests.lock().unwrap();
    assert_eq!(requests[0].path, "/v1/invoices/in_missing");
    assert_eq!(requests[1].path, "/v1/invoices/in_missing");
}

fn stripe_error(status: u16, kind: &str) -> (axum::http::StatusCode, serde_json::Value) {
    (
        axum::http::StatusCode::from_u16(status).unwrap(),
        serde_json::json!({"error": {"type": kind}}),
    )
}

#[tokio::test]
async fn only_active_coupon_codes_are_found_and_claims_are_idempotent() {
    let coupon_code = serde_json::json!({
        "id": "promo_1", "object": "promotion_code", "active": false, "code": "ACME-CODE",
        "coupon": {"id": "coupon_1", "object": "coupon"}, "created": 0, "livemode": false,
        "restrictions": {"first_time_transaction": false}, "times_redeemed": 0,
    });
    let (provider, state) = stripe_provider(vec![
        (axum::http::StatusCode::OK, coupon_code.clone()),
        stripe_error(400, "idempotency_error"),
        stripe_error(409, "idempotency_error"),
        (
            axum::http::StatusCode::OK,
            serde_json::json!({
                "object": "list", "data": [coupon_code], "has_more": false, "url": "/v1/promotion_codes",
            }),
        ),
    ])
    .await;
    let id: stripe::PromotionCodeId = "promo_1".parse().unwrap();
    assert!(provider.claim_coupon_code(&id, "acmeCo/").await.unwrap());
    assert!(!provider.claim_coupon_code(&id, "bobCo/").await.unwrap());
    // The first claim is still in progress.
    assert!(provider.claim_coupon_code(&id, "bobCo/").await.is_err());
    let found = provider.find_active_coupon_code("ACME-CODE").await;
    assert_eq!(found.unwrap().unwrap().id, id);

    let requests = state.requests.lock().unwrap();
    let request = &requests[0];
    assert_eq!(request.path, "/v1/promotion_codes/promo_1");
    assert_eq!(request.headers["idempotency-key"], "redeem-claim:promo_1");
    assert_eq!(
        serde_json::json!(request.form),
        serde_json::json!({"active": "false", "metadata[estuary.dev/tenant_name]": "acmeCo/"})
    );
    assert_eq!(
        serde_json::json!(requests[3].form),
        serde_json::json!({"active": "true", "code": "ACME-CODE", "limit": "1"})
    );
}

#[tokio::test]
async fn coupon_code_credits_are_idempotent() {
    let transaction = serde_json::json!({
        "id": "cbtxn_1", "object": "customer_balance_transaction", "amount": -50000, "created": 0,
        "currency": "usd", "customer": "cus_1", "ending_balance": -50000, "livemode": false,
        "type": "adjustment",
    });
    let (provider, state) = stripe_provider(vec![(axum::http::StatusCode::OK, transaction)]).await;
    let customer_id: stripe::CustomerId = "cus_1".parse().unwrap();
    provider
        .credit_coupon_code(&customer_id, &"promo_1".parse().unwrap(), 50000)
        .await
        .unwrap();

    let requests = state.requests.lock().unwrap();
    let request = &requests[0];
    assert_eq!(request.path, "/v1/customers/cus_1/balance_transactions");
    assert_eq!(request.headers["idempotency-key"], "redeem-credit:promo_1");
    assert_eq!(
        serde_json::json!(request.form),
        serde_json::json!({
            "amount": "-50000", "currency": "usd", "metadata[estuary.dev/coupon_code_id]": "promo_1",
        })
    );
}
