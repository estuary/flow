//! The `tracing` subscribers of task logs.

use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, LazyLock};
use tracing_core::span;
use tracing_subscriber::prelude::*;
use tracing_subscriber::registry::LookupSpan;

/// Build a subscriber which forwards events to `log_handler`, and drops those
/// more verbose than the current value of `log_level`.
pub(crate) fn new<F>(log_handler: F, log_level: Arc<AtomicI32>) -> tracing::Dispatch
where
    F: Fn(&ops::Log) + Send + Sync + 'static,
{
    let log_filter = tracing_subscriber::filter::DynFilterFn::new(move |metadata, _cx| {
        let cur_level = match metadata.level().as_str() {
            "TRACE" => ops::LogLevel::Trace as i32,
            "DEBUG" => ops::LogLevel::Debug as i32,
            "INFO" => ops::LogLevel::Info as i32,
            "WARN" => ops::LogLevel::Warn as i32,
            "ERROR" => ops::LogLevel::Error as i32,
            _ => ops::LogLevel::UndefinedLevel as i32,
        };

        if let Some(path) = metadata.module_path() {
            // Hyper / HTTP/2 debug logs are just too noisy and not very useful.
            if path.starts_with("h2::") && cur_level >= ops::LogLevel::Debug as i32 {
                return false;
            }
        }

        cur_level <= log_level.load(Ordering::Relaxed)
    });

    REGISTRY
        .clone()
        // This filter is global, so the Registry never creates the spans it rejects.
        .with(log_filter)
        .with(::ops::tracing::Layer::new(
            log_handler,
            std::time::SystemTime::now,
        ))
        .into()
}

/// Span storage of every subscriber built by [`new`].
///
/// A span may close under a different subscriber than the one which made it.
/// A runtime drops an aborted stream outside of the stream's subscriber, and a
/// transport which streams share holds its callers' spans. `Registry` releases
/// a closing span's parent through the subscriber that is then current, and
/// panics if that one doesn't know the parent. Sharing the storage means that
/// each of these subscribers knows the spans of all others.
#[derive(Clone)]
struct SharedRegistry(Arc<tracing_subscriber::Registry>);

static REGISTRY: LazyLock<SharedRegistry> =
    LazyLock::new(|| SharedRegistry(Arc::new(tracing_subscriber::registry())));

impl<'a> LookupSpan<'a> for SharedRegistry {
    type Data = <tracing_subscriber::Registry as LookupSpan<'a>>::Data;

    fn span_data(&'a self, id: &span::Id) -> Option<Self::Data> {
        self.0.span_data(id)
    }
}

impl tracing::Subscriber for SharedRegistry {
    fn register_callsite(
        &self,
        metadata: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        self.0.register_callsite(metadata)
    }
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        self.0.enabled(metadata)
    }
    fn new_span(&self, attrs: &span::Attributes<'_>) -> span::Id {
        self.0.new_span(attrs)
    }
    fn record(&self, id: &span::Id, values: &span::Record<'_>) {
        self.0.record(id, values)
    }
    fn record_follows_from(&self, id: &span::Id, follows: &span::Id) {
        self.0.record_follows_from(id, follows)
    }
    fn event(&self, event: &tracing::Event<'_>) {
        self.0.event(event)
    }
    fn enter(&self, id: &span::Id) {
        self.0.enter(id)
    }
    fn exit(&self, id: &span::Id) {
        self.0.exit(id)
    }
    fn clone_span(&self, id: &span::Id) -> span::Id {
        self.0.clone_span(id)
    }
    fn try_close(&self, id: span::Id) -> bool {
        self.0.try_close(id)
    }
    fn current_span(&self) -> span::Current {
        self.0.current_span()
    }
    // `Layered` looks for a `Registry` this way, to guard spans as they close.
    unsafe fn downcast_raw(&self, id: std::any::TypeId) -> Option<*const ()> {
        if id == std::any::TypeId::of::<Self>() {
            Some(self as *const Self as *const ())
        } else {
            unsafe { self.0.downcast_raw(id) }
        }
    }
}
