//! A [`Provider`] for tests, whose instances are in-process sandbox-init
//! servers on Unix sockets, each with its own work directory. It records each
//! call, and can be told to fail, or to lose or restart an instance.

use super::provider::{Endpoint, Provider, State};
use std::sync::{Arc, Mutex};

pub struct Fake {
    pub kind: &'static str,
    pub inner: Arc<Mutex<Inner>>,
    dir: tempfile::TempDir,
}

#[derive(Default)]
pub struct Inner {
    /// Each call, as `<operation> <instance>`. Instances are numbered in the
    /// order of their first call, so that descriptions are stable.
    pub calls: Vec<String>,
    /// Handles in the order of their first call.
    pub handles: Vec<String>,
    /// Running instances, by handle.
    pub instances: std::collections::BTreeMap<String, Instance>,
    pub fail_start: bool,
    pub fail_prepare: bool,
    /// A terminate fails after it has terminated the instance, as a poll
    /// which is cut short does.
    pub fail_terminate: bool,
}

pub struct Instance {
    pub work: std::path::PathBuf,
    pub socket: std::path::PathBuf,
    /// Shuts down its sandbox-init. None once it's lost.
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Fake {
    pub fn new(kind: &'static str) -> Self {
        Self {
            kind,
            inner: Default::default(),
            dir: tempfile::tempdir().unwrap(),
        }
    }

    pub fn calls(&self) -> Vec<String> {
        self.inner.lock().unwrap().calls.clone()
    }

    /// Descriptions of the running instances, with the files of their `/work`.
    pub fn instances(&self) -> Vec<String> {
        let inner = self.inner.lock().unwrap();
        inner
            .instances
            .iter()
            .map(|(handle, instance)| {
                let mut files = Vec::new();
                list_files(&instance.work, &instance.work, &mut files);
                files.sort();
                format!("{}: {}", inner.label(handle), files.join(", "))
            })
            .collect()
    }

    /// The handle of the only running instance.
    pub fn only_handle(&self) -> String {
        let inner = self.inner.lock().unwrap();
        let mut handles = inner.instances.keys();
        let handle = handles.next().expect("an instance is running").clone();
        assert!(handles.next().is_none(), "one instance is running");
        handle
    }

    /// Writes `content` to `path` of the `/work` of instance `handle`.
    pub fn write_work(&self, handle: &str, path: &str, content: &[u8]) {
        let inner = self.inner.lock().unwrap();
        let path = inner.instances[handle].work.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }

    /// Shuts down the sandbox-init of instance `handle`, so it can't be dialed.
    pub fn lose(&self, handle: &str) {
        let mut inner = self.inner.lock().unwrap();
        let instance = inner.instances.get_mut(handle).unwrap();
        _ = instance.shutdown.take().unwrap().send(());
    }

    /// Replaces the sandbox-init of instance `handle` with a new one, which
    /// isn't armed.
    pub async fn restart(&self, handle: &str) {
        let (work, socket) = {
            let mut inner = self.inner.lock().unwrap();
            let instance = inner.instances.get_mut(handle).unwrap();
            _ = instance.shutdown.take().unwrap().send(());
            (instance.work.clone(), instance.socket.clone())
        };
        while socket.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let shutdown = serve(&work, &socket);
        let mut inner = self.inner.lock().unwrap();
        inner.instances.get_mut(handle).unwrap().shutdown = Some(shutdown);
    }

    /// Replaces the sandbox-init of instance `handle` with a server which
    /// answers HTTP 404 with an HTML body, as a lost Cloud Run instance's URL does.
    pub async fn vanish(&self, handle: &str) {
        let socket = {
            let mut inner = self.inner.lock().unwrap();
            let instance = inner.instances.get_mut(handle).unwrap();
            _ = instance.shutdown.take().unwrap().send(());
            instance.socket.clone()
        };
        while socket.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();

        tokio::spawn(async move {
            let incoming = futures::stream::unfold(listener, |listener| async move {
                Some((listener.accept().await.map(|(stream, _)| stream), listener))
            });
            _ = tonic::transport::Server::builder()
                .add_routes(tonic::service::Routes::from(axum::Router::new().fallback(
                    || async {
                        (
                            axum::http::StatusCode::NOT_FOUND,
                            axum::response::Html("<html><body>Not Found</body></html>"),
                        )
                    },
                )))
                .serve_with_incoming_shutdown(incoming, async move {
                    _ = shutdown_rx.await;
                })
                .await;
            _ = std::fs::remove_file(&socket);
        });
        let mut inner = self.inner.lock().unwrap();
        inner.instances.get_mut(handle).unwrap().shutdown = Some(shutdown_tx);
    }

    fn call(&self, op: &str, handle: &str) -> std::sync::MutexGuard<'_, Inner> {
        let mut inner = self.inner.lock().unwrap();
        if !inner.handles.iter().any(|known| known == handle) {
            inner.handles.push(handle.to_string());
        }
        let call = format!("{op} {}", inner.label(handle));
        inner.calls.push(call);
        inner
    }
}

impl Inner {
    fn label(&self, handle: &str) -> String {
        let index = self.handles.iter().position(|known| known == handle);
        format!("#{}", index.map_or(0, |index| index + 1))
    }
}

// Serve sandbox-init over `socket`, returning its shutdown.
fn serve(work: &std::path::Path, socket: &std::path::Path) -> tokio::sync::oneshot::Sender<()> {
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let config = sandbox_init::Config {
        work_root: work.to_path_buf(),
        kill_grace: std::time::Duration::from_millis(100),
        drain_timeout: std::time::Duration::from_millis(100),
        ..Default::default()
    };
    let socket = socket.to_path_buf();

    tokio::spawn(async move {
        let listen = sandbox_init::Listen::Unix(socket.clone());
        let shutdown = async move {
            _ = shutdown_rx.await;
        };
        if let Err(err) = sandbox_init::serve(config, listen, shutdown).await {
            tracing::error!(?err, "fake sandbox-init failed");
        }
        _ = std::fs::remove_file(&socket);
    });
    shutdown_tx
}

fn list_files(root: &std::path::Path, dir: &std::path::Path, out: &mut Vec<String>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            list_files(root, &path, out);
            continue;
        }
        let name = path.strip_prefix(root).unwrap().display().to_string();
        let content = std::fs::read(&path).unwrap();

        out.push(match std::str::from_utf8(&content) {
            Ok(text) if text.len() <= 64 => format!("{name}={text:?}"),
            _ => format!("{name} ({} bytes)", content.len()),
        });
    }
}

fn handle(state: &State) -> &str {
    state["handle"].as_str().expect("fake state has a handle")
}

#[async_trait::async_trait]
impl Provider for Fake {
    fn kind(&self) -> &'static str {
        self.kind
    }

    async fn start(&self, _sandbox: models::Id, handle: &str) -> anyhow::Result<State> {
        let mut inner = self.call("start", handle);
        if inner.fail_start {
            anyhow::bail!("fake start failure");
        }
        let state = serde_json::json!({"fake": self.kind, "handle": handle});
        if inner.instances.contains_key(handle) {
            return Ok(state);
        }

        let attempt = inner.calls.len();
        let dir = self.dir.path().join(format!("{handle}-{attempt}"));
        let (work, socket) = (dir.join("work"), dir.join("init.sock"));
        std::fs::create_dir_all(&work)?;

        let shutdown = serve(&work, &socket);
        inner.instances.insert(
            handle.to_string(),
            Instance {
                work,
                socket,
                shutdown: Some(shutdown),
            },
        );
        Ok(state)
    }

    async fn prepare(&self, state: &State) -> anyhow::Result<()> {
        let socket = {
            let inner = self.call("prepare", handle(state));
            if inner.fail_prepare {
                anyhow::bail!("fake prepare failure");
            }
            inner.instances[handle(state)].socket.clone()
        };
        while !socket.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        Ok(())
    }

    async fn terminate(&self, state: &State) -> anyhow::Result<()> {
        let mut inner = self.call("terminate", handle(state));
        if let Some(mut instance) = inner.instances.remove(handle(state))
            && let Some(shutdown) = instance.shutdown.take()
        {
            _ = shutdown.send(());
        }
        if inner.fail_terminate {
            anyhow::bail!("fake terminate failure");
        }
        Ok(())
    }

    async fn endpoint(&self, state: &State) -> anyhow::Result<Endpoint> {
        let handle = handle(state);
        let inner = self.inner.lock().unwrap();

        // An instance which was terminated has no socket, as if it's unreachable.
        let socket = match inner.instances.get(handle) {
            Some(instance) => instance.socket.clone(),
            None => self.dir.path().join("terminated.sock"),
        };
        Ok(Endpoint {
            url: format!("unix://{}", socket.display()),
            metadata: vec![("x-fake-instance".to_string(), inner.label(handle))],
            expires_at: None,
        })
    }
}

/// Polls each due sandbox controller task, as the automations server would,
/// until none is due. A failed poll isn't polled again by this call. Returns
/// the error of each failed poll.
pub async fn run_controllers(
    pool: &sqlx::PgPool,
    controller: super::controller::Controller,
) -> Vec<String> {
    let server = automations::Server::new().register(controller);
    let mut errors = Vec::new();

    loop {
        let mut permits = std::sync::Arc::new(tokio::sync::Semaphore::new(1))
            .acquire_many_owned(1)
            .await
            .unwrap();
        // A failed poll leaves its heartbeat set, and won't be dequeued again
        // until it's older than this timeout (see `expire_heartbeats`).
        let ready = automations::server::dequeue_tasks(
            &mut permits,
            pool,
            &server,
            &[automations::task_types::SANDBOX_CONTROLLER.0],
            std::time::Duration::from_secs(3600),
        )
        .await
        .unwrap();

        if ready.is_empty() {
            return errors;
        }
        for task in ready {
            if let Err(err) =
                automations::executors::poll_task(task, std::time::Duration::from_secs(60)).await
            {
                errors.push(format!("{err:#}"));
            }
        }
    }
}

/// Lets failed controller polls be polled again, as when their heartbeats
/// time out.
pub async fn expire_heartbeats(pool: &sqlx::PgPool) {
    sqlx::query(
        "update internal.tasks set heartbeat = '0001-01-01T00:00:00Z'
         where task_type = 14",
    )
    .execute(pool)
    .await
    .unwrap();
}

/// Wakes every sleeping controller task now, with its checks due, as when
/// their waits elapse.
pub async fn wake_controllers(pool: &sqlx::PgPool) {
    sqlx::query(
        "update internal.tasks set wake_at = now(),
            inner_state = (inner_state::jsonb - 'check_at')::json
         where task_type = 14 and wake_at is not null",
    )
    .execute(pool)
    .await
    .unwrap();
}

/// Creates sandbox `catalog_name` and runs controllers until it's running.
pub async fn create_running(
    providers: &Arc<super::Providers>,
    snapshots: &Arc<super::snapshots::Store>,
    pool: &sqlx::PgPool,
    user_id: uuid::Uuid,
    catalog_name: &str,
) -> super::Sandbox {
    super::create(providers, pool, user_id, catalog_name)
        .await
        .unwrap();
    let errors = run_controllers(pool, controller(providers, snapshots)).await;
    assert!(errors.is_empty(), "{errors:?}");

    super::fetch(pool, catalog_name).await.unwrap().unwrap()
}

/// A snapshot store of at most 1 MiB in a new temporary directory, which the
/// returned guard removes.
pub fn snapshots() -> (Arc<super::snapshots::Store>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let root = url::Url::from_directory_path(dir.path()).unwrap();
    let store = super::snapshots::Store::new(root, 1 << 20).unwrap();
    (Arc::new(store), dir)
}

/// A controller of `providers` whose sandboxes stop after a day idle, and
/// which doesn't retry an unreachable instance.
pub fn controller(
    providers: &Arc<super::Providers>,
    snapshots: &Arc<super::snapshots::Store>,
) -> super::controller::Controller {
    super::controller::Controller {
        providers: providers.clone(),
        snapshots: snapshots.clone(),
        idle_timeout: std::time::Duration::from_secs(24 * 60 * 60),
        probe_window: std::time::Duration::ZERO,
    }
}
