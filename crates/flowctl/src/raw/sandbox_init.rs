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
    /// Root of the sandbox's working state, which holds workspace directories.
    #[clap(long, default_value = "/work")]
    work_root: std::path::PathBuf,
    /// How long a cancelled command has to exit after SIGTERM, before SIGKILL.
    #[clap(long, default_value = "5s", value_parser = humantime::parse_duration)]
    kill_grace: std::time::Duration,
    /// How long to read remaining output after a command exits.
    #[clap(long, default_value = "1s", value_parser = humantime::parse_duration)]
    drain_timeout: std::time::Duration,
}

impl SandboxInit {
    pub async fn run(&self) -> anyhow::Result<()> {
        let config = sandbox_init::Config {
            work_root: self.work_root.clone(),
            kill_grace: self.kill_grace,
            drain_timeout: self.drain_timeout,
        };
        let listen = match (&self.socket, self.port) {
            (Some(socket), _) => sandbox_init::Listen::Unix(socket.clone()),
            (None, Some(port)) => sandbox_init::Listen::Tcp(port),
            (None, None) => unreachable!("clap requires --socket or --port"),
        };

        () = sandbox_init::become_init()?;
        sandbox_init::serve(config, listen, std::future::pending()).await
    }
}
