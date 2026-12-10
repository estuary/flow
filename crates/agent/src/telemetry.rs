use anyhow::Context as _;
use opentelemetry::trace::TracerProvider as _;
use tracing_subscriber::{Layer as _, layer::SubscriberExt as _};

pub fn init(
    format: super::LogFormat,
) -> anyhow::Result<Option<opentelemetry_sdk::trace::SdkTracerProvider>> {
    // The exporter falls back to a localhost endpoint, so export only when a deployment sets one.
    let provider = if std::env::var_os("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").is_some() {
        let exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .build()
            .context("failed to build OTLP trace exporter")?;
        // The builder reads `OTEL_SERVICE_NAME`, which deployments set to tell this binary's services apart.
        let resource = opentelemetry_sdk::Resource::builder().with_attribute(
            opentelemetry::KeyValue::new("service.version", env!("FLOW_VERSION")),
        );
        Some(
            opentelemetry_sdk::trace::SdkTracerProvider::builder()
                // `x-estuary-traceparent` comes from untrusted callers: it may join their trace, but must not decide whether agent-api records the request. The default sampler would follow its sampled flag and drop the request's spans when the flag is unset.
                .with_sampler(opentelemetry_sdk::trace::Sampler::AlwaysOn)
                .with_batch_exporter(exporter)
                .with_resource(resource.build())
                .build(),
        )
    } else {
        None
    };

    let traces = provider.as_ref().map(|provider| {
        tracing_opentelemetry::layer()
            .with_tracer(provider.tracer(env!("CARGO_PKG_NAME")))
            .with_filter(control_plane_api::server::export_filter())
    });
    let subscriber = tracing_subscriber::registry().with(traces);
    // Use reasonable defaults for printing structured logs to stdout.
    let logs = tracing_subscriber::fmt::layer();
    let filter = tracing_subscriber::EnvFilter::from_default_env();
    if format == super::LogFormat::Json {
        tracing::subscriber::set_global_default(subscriber.with(logs.json().with_filter(filter)))
    } else {
        let no_color = matches!(std::env::var("NO_COLOR"), Ok(v) if v == "1");
        tracing::subscriber::set_global_default(
            subscriber.with(logs.with_ansi(!no_color).with_filter(filter)),
        )
    }
    .expect("setting tracing default failed");

    Ok(provider)
}
