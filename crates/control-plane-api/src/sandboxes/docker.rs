//! A [`Provider`] of local Docker containers, for development against a local
//! stack. It drives the Docker CLI named by `DOCKER_CLI`, or else `docker`, as
//! connector containers do. Containers use the host's network, so commands
//! reach the stack's services on localhost.
//!
//! Containers run the configured image, built from `local/sandbox.Dockerfile`
//! by `mise run local:sandbox-image`, as its user. The image includes a stack's
//! flowctl at [`FLOWCTL_PATH`] and flow-connector-init beside it, so a sandbox
//! runs the build which its image had when the sandbox last started. Each
//! container's sandbox-init listens on a Unix socket in its own directory of
//! the host, which is bind-mounted into the container. So clients of sandboxes
//! must run on the host.
//!
//! A container is named by its instance's handle (`sbx-...`). Its root
//! filesystem is read-only. Commands may write only `/work`, a tmpfs no larger
//! than a snapshot may be, which holds durable state, and `/tmp` and
//! `/var/tmp`, tmpfs of [`TMP_BYTES`] each which hold temporary state and
//! which snapshots leave out. `TMPDIR` is unset, so temporary files default to
//! `/tmp`. Commands run connectors with rootless Podman, under the AppArmor
//! profile `flow-sandbox` which `mise run local:sandbox-image` loads.
//! Containers have no restart policy. A host reboot or Docker restart ends them,
//! and their sandboxes fail with the loss of `/work` since their last snapshot.
//! Nothing removes the containers of deleted records, as after `supabase db reset`.
//! `docker ps --all --filter name=sbx-` lists the containers of every stack on
//! the daemon.

use super::provider::{Endpoint, Provider, State};
use anyhow::Context;

/// Path of flowctl in each container.
pub const FLOWCTL_PATH: &str = "/usr/local/bin/flowctl";

/// Size limit of each of a container's `/tmp` and `/var/tmp`. `/tmp` holds
/// rootless Podman's images and containers, as well as commands' temporary
/// files and caches, and `/var/tmp` stages Podman's pulls.
pub const TMP_BYTES: u64 = 1 << 31;

/// Directory of each container which holds its sandbox-init socket.
const SOCKET_DIR: &str = "/run/sandbox";
/// Name of the socket in its directory.
const SOCKET_NAME: &str = "init.sock";

/// The provider, whose fields are arguments of an agent which serves a local
/// stack. It's configured when any of them are given.
#[derive(Debug, Default, clap::Args)]
#[group(id = "docker_sandbox", multiple = true)]
pub struct Docker {
    /// Image of Docker sandboxes, as `mise run local:sandbox-image` tags it
    /// for a stack.
    #[arg(long = "docker-sandbox-image", env = "DOCKER_SANDBOX_IMAGE")]
    pub image: Option<String>,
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
    fn image(&self) -> anyhow::Result<&str> {
        self.image
            .as_deref()
            .context("--docker-sandbox-image is required by Docker sandboxes")
    }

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
        let image = self.image()?;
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
        cmd.args(["run", "--detach", "--pull", "never", "--read-only"])
            .args(["--network", "host", "--name", handle])
            // Docker mounts a tmpfs noexec by default, but commands build and
            // run programs in /work, such as Python venvs with native modules.
            .arg(format!(
                "--tmpfs=/work:size={},mode=0777,exec",
                self.work_bytes
            ))
            // Temporary state, including rootless Podman's images and
            // containers, goes in /tmp, which snapshots leave out. /var/tmp is
            // writable as in Cloud Run, whose container filesystems are, and
            // Podman stages pulls in it.
            .arg(format!("--tmpfs=/tmp:size={TMP_BYTES},mode=1777,exec"))
            .arg(format!("--tmpfs=/var/tmp:size={TMP_BYTES},mode=1777"))
            // Commands run connectors in rootless Podman containers, which
            // create user namespaces and mounts (`local/sandbox.apparmor`),
            // write the sysctls of their own network namespaces, and reach the
            // network through pasta's TUN device. The container's user stays
            // unprivileged on the host.
            .args([
                "--security-opt=seccomp=unconfined",
                "--security-opt=apparmor=flow-sandbox",
                "--security-opt=systempaths=unconfined",
                "--device=/dev/net/tun",
            ])
            .arg(format!(
                "--mount=type=bind,source={},target={SOCKET_DIR}",
                dir.display()
            ));

        for (name, value) in &self.env {
            cmd.arg(format!("--env={name}={value}"));
        }
        // sandbox-init is PID 1, without `--init`.
        cmd.arg(image).args([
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
