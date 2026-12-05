//! A [`Provider`] of local Docker containers, for development against a local
//! stack. It drives the Docker CLI named by `DOCKER_CLI`, or else `docker`, as
//! connector containers do. Containers use the host's network, so commands
//! reach the stack's services on localhost.
//!
//! Containers run [`IMAGE`], built from `local/sandbox.Dockerfile`, as its
//! user. The image doesn't include flowctl: mounts must provide it at
//! [`FLOWCTL_PATH`]. Each container's sandbox-init listens on a Unix socket in
//! its own directory of the host, which is bind-mounted into the container.
//! So clients of sandboxes must run on the host.
//!
//! A container is named by its instance's handle (`sbx-...`), and its `/work`
//! is a tmpfs no larger than a snapshot may be. Containers have no restart
//! policy. A host reboot or Docker restart ends them, and their sandboxes fail
//! with the loss of `/work` since their last snapshot. Nothing removes the
//! containers of deleted records, as after `supabase db reset`.
//! `docker ps --all --filter name=sbx-` lists the containers of every stack on
//! the daemon.

use super::provider::{Endpoint, Provider, State};
use anyhow::Context;

/// Image of each container.
pub const IMAGE: &str = "flow-sandbox:local";

/// Path of flowctl in each container.
pub const FLOWCTL_PATH: &str = "/opt/estuary/bin/flowctl";

/// Directory of each container which holds its sandbox-init socket.
const SOCKET_DIR: &str = "/run/sandbox";
/// Name of the socket in its directory.
const SOCKET_NAME: &str = "init.sock";

/// The provider, whose fields are arguments of an agent which serves a local
/// stack. It's configured when any of them are given.
#[derive(Debug, Default, clap::Args)]
#[group(id = "docker_sandbox", multiple = true)]
pub struct Docker {
    /// Read-only bind mount `HOST_PATH:CONTAINER_PATH` of Docker sandboxes.
    /// May be specified multiple times. One must provide flowctl at
    /// `/opt/estuary/bin/flowctl`.
    //
    // Mount flowctl's directory rather than the file. A file mount pins its
    // inode, and a build replaces the file, so running containers would keep
    // the build they started with.
    #[arg(
        long = "docker-sandbox-mount",
        env = "DOCKER_SANDBOX_MOUNT",
        value_delimiter = ','
    )]
    pub mounts: Vec<Mount>,
    /// Host directory which holds a directory of each Docker sandbox, with the
    /// Unix socket of its sandbox-init. Clients of sandboxes must run on this
    /// host to dial them.
    #[arg(long = "docker-sandbox-sockets", env = "DOCKER_SANDBOX_SOCKETS")]
    pub sockets: Option<std::path::PathBuf>,

    /// Environment of each container's sandbox-init, which its commands inherit.
    #[arg(skip)]
    pub env: std::collections::BTreeMap<String, String>,
    /// Size limit of each container's `/work`, in bytes.
    #[arg(skip)]
    pub work_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct Mount {
    pub host: std::path::PathBuf,
    pub container: String,
}

/// Parses `HOST_PATH:CONTAINER_PATH`.
impl std::str::FromStr for Mount {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let Some((host, container)) = s.split_once(':') else {
            return Err(format!("expected HOST_PATH:CONTAINER_PATH, not {s:?}"));
        };
        Ok(Self {
            host: host.into(),
            container: container.to_string(),
        })
    }
}

/// How long `prepare` waits for a container's sandbox-init to listen.
const PREPARE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// Persisted identity of a container.
#[derive(serde::Serialize, serde::Deserialize)]
struct Container {
    container: String,
    /// Host path of the socket of its sandbox-init.
    socket: std::path::PathBuf,
}

impl Docker {
    fn socket_dir(&self, handle: &str) -> anyhow::Result<std::path::PathBuf> {
        let sockets = self
            .sockets
            .as_ref()
            .context("--docker-sandbox-sockets is required by Docker sandboxes")?;
        Ok(sockets.join(handle))
    }
}

#[async_trait::async_trait]
impl Provider for Docker {
    fn kind(&self) -> &'static str {
        "docker"
    }

    async fn start(&self, handle: &str) -> anyhow::Result<State> {
        let dir = self.socket_dir(handle)?;
        let state = Container {
            container: handle.to_string(),
            socket: dir.join(SOCKET_NAME),
        };
        let state = serde_json::to_value(state).expect("serializes");

        // A retry finds the container which an earlier call ran. One which
        // isn't running holds nothing yet, so it's removed and run again.
        let output = docker_output(docker_cli().args([
            "ps",
            "--all",
            "--filter",
            &format!("name=^{handle}$"),
            "--format",
            "{{.State}}",
        ]))
        .await?;
        if !output.status.success() {
            return Err(cli_error("docker ps", &output));
        }
        match String::from_utf8_lossy(&output.stdout).trim() {
            "running" => return Ok(state),
            "" => {}
            _ => self.terminate(&state).await?,
        }

        // The container's user creates its socket in the directory.
        std::fs::create_dir_all(&dir)
            .and_then(|()| {
                std::fs::set_permissions(&dir, std::os::unix::fs::PermissionsExt::from_mode(0o777))
            })
            .with_context(|| format!("creating sandbox socket directory {}", dir.display()))?;

        let mut cmd = docker_cli();
        cmd.args(["run", "--detach", "--pull", "never"])
            .args(["--network", "host", "--name", handle])
            .arg(format!("--tmpfs=/work:size={},mode=0777", self.work_bytes))
            .arg(format!(
                "--mount=type=bind,source={},target={SOCKET_DIR}",
                dir.display()
            ));

        for mount in &self.mounts {
            cmd.arg(format!(
                "--mount=type=bind,source={},target={},readonly",
                mount.host.display(),
                mount.container
            ));
        }
        for (name, value) in &self.env {
            cmd.arg(format!("--env={name}={value}"));
        }
        // sandbox-init is PID 1, without `--init`.
        cmd.arg(IMAGE).args([
            FLOWCTL_PATH,
            "raw",
            "sandbox-init",
            "--socket",
            &format!("{SOCKET_DIR}/{SOCKET_NAME}"),
        ]);

        let output = docker_output(&mut cmd).await?;
        if !output.status.success() {
            return Err(cli_error("docker run", &output));
        }
        tracing::info!(handle, "started sandbox container");

        Ok(state)
    }

    async fn prepare(&self, state: &State) -> anyhow::Result<()> {
        let Container { container, socket } = parse(state)?;
        let deadline = tokio::time::Instant::now() + PREPARE_TIMEOUT;

        // `docker run --detach` returns before sandbox-init listens.
        loop {
            let err = match tokio::net::UnixStream::connect(&socket).await {
                Ok(_) => return Ok(()),
                Err(err) => err,
            };
            if tokio::time::Instant::now() >= deadline {
                let logs =
                    docker_output(docker_cli().args(["logs", "--tail=20", &container])).await?;

                anyhow::bail!(
                    "sandbox-init of container {container} isn't listening at {} ({err}). \
                     Rebuild its image with `mise run local:sandbox-image`. Its logs: {}{}",
                    socket.display(),
                    String::from_utf8_lossy(&logs.stdout).trim(),
                    String::from_utf8_lossy(&logs.stderr).trim(),
                );
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    async fn terminate(&self, state: &State) -> anyhow::Result<()> {
        let Container { container, socket } = parse(state)?;
        let output = docker_output(docker_cli().args(["rm", "--force", &container])).await?;

        // `rm --force` succeeds for a missing container.
        if !output.status.success() {
            return Err(cli_error("docker rm", &output));
        }
        // The directory holds only the socket. Neither is removed recursively.
        let dir = socket.parent().unwrap_or(&socket);
        for (path, removed) in [
            (&*socket, std::fs::remove_file(&socket)),
            (dir, std::fs::remove_dir(dir)),
        ] {
            match removed {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(err).with_context(|| format!("removing {}", path.display()));
                }
            }
        }
        Ok(())
    }

    async fn endpoint(&self, state: &State) -> anyhow::Result<Endpoint> {
        let Container { socket, .. } = parse(state)?;

        Ok(Endpoint {
            url: format!("unix://{}", socket.display()),
            metadata: Vec::new(),
            expires_at: None,
        })
    }
}

fn parse(state: &State) -> anyhow::Result<Container> {
    serde_json::from_value(state.clone())
        .with_context(|| format!("invalid docker sandbox state {state}"))
}

fn docker_cli() -> async_process::Command {
    async_process::Command::new(
        std::env::var("DOCKER_CLI").unwrap_or_else(|_| "docker".to_string()),
    )
}

async fn docker_output(cmd: &mut async_process::Command) -> anyhow::Result<std::process::Output> {
    async_process::output(cmd)
        .await
        .context("failed to run the docker CLI")
}

fn cli_error(what: &str, output: &std::process::Output) -> anyhow::Error {
    anyhow::anyhow!(
        "{what} failed ({}): {}",
        output.status,
        String::from_utf8_lossy(&output.stderr).trim()
    )
}
