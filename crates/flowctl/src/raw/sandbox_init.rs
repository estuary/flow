//! `flowctl raw sandbox-init`: the entrypoint of a sandbox instance, which
//! serves the `sandbox.Sandbox` gRPC service of `crates/sandbox-init`.
//!
//! `Cli::run` dispatches it before loading a profile config or refreshing
//! tokens: a sandbox has neither a profile nor credentials of its own.

#[derive(Debug, clap::Args)]
#[clap(rename_all = "kebab-case")]
pub struct SandboxInit {
    /// Serve on a Unix socket at this path. It takes precedence over --port.
    #[clap(long, required_unless_present = "port")]
    socket: Option<std::path::PathBuf>,
    /// Serve plaintext HTTP/2 on this TCP port of all interfaces.
    #[clap(long, env = "PORT")]
    port: Option<u16>,
}

impl SandboxInit {
    pub async fn run(&self) -> anyhow::Result<()> {
        let listen = match (&self.socket, self.port) {
            (Some(socket), _) => sandbox_init::Listen::Unix(socket.clone()),
            (None, Some(port)) => sandbox_init::Listen::Tcp(port),
            (None, None) => unreachable!("clap requires --socket or --port"),
        };

        () = sandbox_init::become_init()?;
        sandbox_init::serve(
            sandbox_init::Config::default(),
            listen,
            std::future::pending(),
        )
        .await
    }
}
