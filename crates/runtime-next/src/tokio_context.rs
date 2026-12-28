use std::ops::Deref;
use tracing_subscriber::prelude::*;

/// TokioContext manages a tokio::Runtime of one task service. It names its threads
/// for the service's task, and its tracing events are application logs: JSON lines
/// on the stderr which all services of the process share.
pub struct TokioContext {
    runtime: Option<tokio::runtime::Runtime>,
}

impl TokioContext {
    /// Build a new TokioContext and associated tokio::Runtime,
    /// having the `task_name` and `worker_threads`.
    pub fn new(task_name: String, worker_threads: usize) -> Self {
        let dispatch = application_logs(&task_name);

        // Map the input thread name into unique thread names suffixed with their millisecond start time.
        let thread_name_fn = move || {
            let millis = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis();
            format!("{task_name}-{}", millis)
        };

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(worker_threads)
            .enable_all()
            .thread_name_fn(thread_name_fn)
            .on_thread_start(move || {
                let guard = tracing::dispatcher::set_default(&dispatch);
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

/// Build a subscriber which writes tracing events to stderr, filtered by `RUST_LOG`
/// or else at `info`. Not every event is within a span that identifies its task, so
/// each is given a `task` field.
fn application_logs(task_name: &str) -> tracing::Dispatch {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));

    tracing_subscriber::registry()
        .with(filter)
        .with(::ops::tracing::Layer::new(
            with_task(task_name, ::ops::stderr_log_handler),
            std::time::SystemTime::now,
        ))
        .into()
}

/// Wrap `handler` to give each log a `task` field, unless it has one.
fn with_task(
    task_name: &str,
    handler: impl Fn(&::ops::Log) + Send + Sync + 'static,
) -> impl Fn(&::ops::Log) + Send + Sync + 'static {
    let task: bytes::Bytes = serde_json::Value::from(task_name).to_string().into();

    move |log| {
        let mut log = log.clone();
        log.fields_json_map
            .entry("task".to_string())
            .or_insert_with(|| task.clone());
        handler(&log);
    }
}

impl Deref for TokioContext {
    type Target = tokio::runtime::Runtime;
    fn deref(&self) -> &Self::Target {
        self.runtime.as_ref().unwrap()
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

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn events_name_their_task() {
        let logs = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let handler = with_task("acmeCo/task", {
            let logs = logs.clone();
            move |log| {
                logs.lock()
                    .unwrap()
                    .push(log.fields_json_map["task"].clone())
            }
        });
        let layer = ::ops::tracing::Layer::new(handler, std::time::SystemTime::now);

        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
            tracing::info!("an event");
            tracing::info!(task = "acmeCo/other", "an event of another task");
        });
        assert_eq!(
            *logs.lock().unwrap(),
            [r#""acmeCo/task""#, r#""acmeCo/other""#]
        );
    }
}
