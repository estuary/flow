//! The reactor process of a host: what a Go reactor's per-shard `TaskService`s
//! are in production, minus Go.
//!
//! Each assigned shard gets what `runtime_next::TaskService` gives it: its own
//! tokio runtime (`FLOW_RUNTIME_WORKER_THREADS` workers, default one), serving
//! the `Shard` service on its own Unix socket. The shard's runtime threads are
//! named by its label (`<host>-t<task>-s<shard>`), and the main thread by
//! `<host>-reactor`. The controller dials each socket and drives the shard's
//! sessions.
//!
//! Unlike production there's no data-plane signer or AuthN, connectors are
//! `local:` processes of this one, and every journal write goes to the run's
//! own broker.

use anyhow::Context;

#[derive(Debug, clap::Args)]
#[clap(rename_all = "kebab-case")]
pub struct Args {
    /// Name of this process's host, which names its main thread.
    #[clap(long)]
    host: String,
    /// Shard to serve, as `LABEL,TASK,SOCKET`. Repeated for each shard.
    #[clap(long = "shard", required = true)]
    shards: Vec<Shard>,
    /// Path to which readiness (pid and admin port) is written once serving.
    #[clap(long)]
    ready_file: std::path::PathBuf,
    /// Endpoint of the run's broker, to which shards publish.
    #[clap(long)]
    broker: String,
}

/// A shard to serve, on its own Unix socket.
#[derive(Debug, Clone)]
pub struct Shard {
    pub label: String,
    pub task: String,
    pub socket: std::path::PathBuf,
}

impl std::fmt::Display for Shard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{},{},{}", self.label, self.task, self.socket.display())
    }
}

impl std::str::FromStr for Shard {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> anyhow::Result<Self> {
        let [label, task, socket] = s.splitn(3, ',').collect::<Vec<_>>()[..] else {
            anyhow::bail!("{s:?} is not LABEL,TASK,SOCKET");
        };
        Ok(Self {
            label: label.to_string(),
            task: task.to_string(),
            socket: socket.into(),
        })
    }
}

/// Serves shards of a host, each on the tokio runtime which calls `serve`.
pub struct ShardServer {
    connector_router: std::sync::Arc<dyn proto_grpc::connector::Router>,
    publisher: runtime_next::JournalPublisherFactory,
    registry: service_kit::Registry,
}

impl ShardServer {
    pub fn new(broker: String, registry: service_kit::Registry) -> Self {
        Self {
            // Reference connectors take no secrets.
            connector_router: runtime_local::local_router(
                String::new(),
                registry.clone(),
                std::sync::Arc::new(flow_client_next::secret_resolver::NoOp),
            ),
            publisher: runtime_next::JournalPublisherFactory::new(crate::journal_client_factory(
                broker,
            )),
            registry,
        }
    }

    /// Bind the socket of `shard`, and spawn its service onto the current runtime.
    pub async fn serve(&self, shard: &Shard) -> anyhow::Result<()> {
        let service = runtime_next::shard::Service::new(
            self.connector_router.clone(),
            None,
            shard.task.clone(),
            self.publisher.clone(),
            runtime_next::TracingLoggerFactory,
            self.registry.clone(),
            None, // No AuthN+AuthZ signer (local loopback).
            runtime_next::shard::Disks::Persistent { uds_path: None },
        );
        let listener = tokio::net::UnixListener::bind(&shard.socket)
            .with_context(|| format!("binding {}", shard.socket.display()))?;

        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(service.into_tonic_service())
                .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(listener)),
        );
        tracing::info!(label = shard.label, task = shard.task, "serving shard");
        Ok(())
    }
}

pub fn run(args: Args, registry: service_kit::Registry) -> anyhow::Result<()> {
    let Args {
        host,
        shards,
        ready_file,
        broker,
    } = args;
    crate::set_thread_name(&format!("{host}-reactor"));

    let worker_threads = std::env::var("FLOW_RUNTIME_WORKER_THREADS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|n| *n != 0)
        .unwrap_or(1);

    // Hosts the admin surface and signal handling, and is otherwise idle.
    let control = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;

    // Building the admin router installs the metrics recorder (and spawns its
    // upkeep), which must precede the creation of any metric handle.
    let _guard = control.enter();
    let admin = service_kit::admin::build_router("runtime-lab-reactor", registry.clone());
    let admin_listener = control.block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))?;
    let admin_port = admin_listener.local_addr()?.port();
    control.spawn(async move { axum::serve(admin_listener, admin).await });

    let server = ShardServer::new(broker, registry);
    let mut runtimes = Vec::new();
    for shard in &shards {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(worker_threads)
            .thread_name(&shard.label)
            .enable_all()
            .build()?;

        runtime.block_on(server.serve(shard))?;
        runtimes.push(runtime);
    }

    crate::layout::write_json_atomic(
        &ready_file,
        &crate::layout::Ready {
            pid: std::process::id(),
            admin_port,
            endpoint: None,
        },
    )?;

    // The controller owns our lifecycle: it stops us with SIGTERM, or we die
    // with it (PR_SET_PDEATHSIG).
    control.block_on(crate::await_signal());
    tracing::info!("reactor stopping");

    for runtime in runtimes {
        runtime.shutdown_background();
    }
    control.shutdown_background();
    Ok(())
}

#[cfg(test)]
mod test {
    #[test]
    fn shard_argument_round_trips() {
        let arg = "h1-t0-s000,acmeCo/lab/sink,/run/a,b.sock";
        let shard: super::Shard = arg.parse().unwrap();
        insta::assert_debug_snapshot!(shard, @r#"
        Shard {
            label: "h1-t0-s000",
            task: "acmeCo/lab/sink",
            socket: "/run/a,b.sock",
        }
        "#);
        assert_eq!(shard.to_string(), arg);
    }
}
