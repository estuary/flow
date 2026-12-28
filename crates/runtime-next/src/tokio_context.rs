use std::ops::{Deref, DerefMut};
use tracing_subscriber::prelude::*;

/// The process's application logs: `tracing` events as JSON lines on stderr,
/// filtered by `RUST_LOG` or else at `info`. The host process isn't Rust, and
/// so installs no global subscriber.
static APPLICATION_LOGS: std::sync::LazyLock<tracing::Dispatch> = std::sync::LazyLock::new(|| {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));

    tracing_subscriber::registry()
        .with(filter)
        .with(::ops::tracing::Layer::new(
            ::ops::stderr_log_handler,
            std::time::SystemTime::now,
        ))
        .into()
});

/// TokioContext manages a tokio::Runtime that names its threads under a given
/// thread name, and whose tracing events are application logs.
pub struct TokioContext {
    runtime: Option<tokio::runtime::Runtime>,
}

impl TokioContext {
    /// Build a new TokioContext and associated tokio::Runtime,
    /// having the `thread_name_prefix` and `worker_threads`.
    pub fn new(thread_name_prefix: String, worker_threads: usize) -> Self {
        // Map the input thread name into unique thread names suffixed with their millisecond start time.
        let thread_name_fn = move || {
            let millis = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis();
            format!("{thread_name_prefix}-{}", millis)
        };

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(worker_threads)
            .enable_all()
            .thread_name_fn(thread_name_fn)
            .on_thread_start(|| {
                let guard = tracing::dispatcher::set_default(&APPLICATION_LOGS);
                Self::DISPATCH_GUARD.with(|cell| cell.set(Some(guard)));
            })
            .on_thread_stop(|| {
                Self::DISPATCH_GUARD.with(|cell| cell.take());
            })
            .build()
            .unwrap();

        Self {
            runtime: Some(runtime),
        }
    }

    thread_local!(static DISPATCH_GUARD: std::cell::Cell<Option<tracing::dispatcher::DefaultGuard>> = std::cell::Cell::new(None));
}

impl Deref for TokioContext {
    type Target = tokio::runtime::Runtime;
    fn deref(&self) -> &Self::Target {
        self.runtime.as_ref().unwrap()
    }
}
impl DerefMut for TokioContext {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.runtime.as_mut().unwrap()
    }
}

impl Drop for TokioContext {
    fn drop(&mut self) {
        let rt = self.runtime.take().unwrap();
        let duration = std::time::Duration::from_secs(30);

        // Ask the runtime to shutdown, providing a bounded duration to do so.
        // We want to give it a reasonable chance to complete spawned tasks,
        // notably because async-process spawns a shutdown task via Drop.
        //
        // However, we don't want to wait indefinitely (as Runtime::Drop does),
        // because there isn't a guarantee that blocking background tasks will
        // ever complete (consider a blocking read from stdin: tokio::io maps
        // AsyncRead of file descriptors to blocking tasks under the hood).
        //
        // If we're within another tokio Runtime, we must spawn a blocking task
        // to perform the actual shutdown, or we'll block a current async task
        // (and in practice, tokio will panic).
        if let Ok(parent) = tokio::runtime::Handle::try_current() {
            parent.spawn_blocking(move || rt.shutdown_timeout(duration));
        } else {
            rt.shutdown_timeout(duration)
        }
    }
}
