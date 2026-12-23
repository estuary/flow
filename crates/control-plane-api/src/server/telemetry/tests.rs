use opentelemetry::trace::TracerProvider as _;
use tracing_subscriber::{Layer as _, layer::SubscriberExt as _};

#[test]
fn export_filter_scopes_to_requests() {
    let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let subscriber = tracing_subscriber::registry().with(
        tracing_opentelemetry::layer()
            .with_tracer(provider.tracer("test"))
            .with_filter(super::export_filter()),
    );
    let _guard = tracing::subscriber::set_default(subscriber);

    let _background = tracing::info_span!("background").entered();
    tracing::info!("outside a request");
    tracing::debug!(target: "sqlx::query", "a query outside a request");
    {
        let _request = tracing::info_span!("request", otel.kind = "server").entered();
        let _child = tracing::info_span!("child").entered();
        tracing::debug_span!("verbose").in_scope(|| tracing::info!("inside a verbose span"));
        tracing::debug!("too verbose");
        tracing::debug!(target: "sqlx::query", "a query");
        tracing::error!("inside a request");
    }

    let spans = exporter.get_finished_spans().unwrap();
    let summary: Vec<_> = spans
        .iter()
        .map(|span| {
            let parent = spans
                .iter()
                .find(|parent| parent.span_context.span_id() == span.parent_span_id)
                .map(|parent| parent.name.to_string());
            let events: Vec<_> = span
                .events
                .iter()
                .map(|event| event.name.to_string())
                .collect();
            (span.name.to_string(), parent, events)
        })
        .collect();
    insta::assert_debug_snapshot!(summary, @r#"
    [
        (
            "child",
            Some(
                "request",
            ),
            [
                "inside a verbose span",
                "a query",
                "inside a request",
            ],
        ),
        (
            "request",
            None,
            [],
        ),
    ]
    "#);
}
