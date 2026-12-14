//! Run image connectors under bubblewrap, for hosts without Docker such as
//! agent sandboxes. Only a local plane (flowctl) uses it, and only when
//! `DOCKER_CLI` is `bwrap`. It's no security boundary: the host is assumed to
//! be a sandbox already.
//!
//! Images are pulled and flattened into a cache by this crate (`pull`,
//! `flatten`). A connector then runs as a child of `bwrap` (`launch`),
//! served in-process over its stdin and stdout by `connector_init::serve`,
//! as a local connector is. There is no `flow-connector-init` and no TCP
//! port, so concurrent connectors can't collide.
//!
//! Connectors share the host network. Ports they listen on are host ports,
//! and they reach the host's `localhost` services and proxies.

mod flatten;
mod launch;
mod pull;

use anyhow::Context;
use futures::{FutureExt, StreamExt};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Does an image connector run under bwrap rather than Docker? Only a local
/// plane does, and only when `DOCKER_CLI` is exactly `bwrap`. Selection is
/// explicit because the sandbox shares the host's network, `/proc`, and `/dev`.
pub(crate) fn use_bwrap(plane: crate::Plane) -> bool {
    matches!(plane, crate::Plane::Local) && crate::container::docker_cli() == "bwrap"
}

/// Connect an ordinary image endpoint under bwrap, after its reference-only
/// policy has been checked.
pub(crate) async fn connect<P: crate::protocol::Protocol>(
    ctx: &crate::protocol::StartContext,
    image: String,
    policy: &crate::policy::Image,
    runtime_env: BTreeMap<String, String>,
    mount: &Path,
    secrets: &BTreeMap<String, String>,
    requests: tokio_stream::wrappers::ReceiverStream<crate::proto::Request>,
) -> anyhow::Result<crate::Transport> {
    // bwrap is spawned with the connector's environment, so a bare name
    // would be sought on the image's `PATH`.
    let bwrap = locate_bin::locate("bwrap")?;

    // bwrap builds the sandbox's root upon a tmpfs which it mounts at `/tmp`,
    // whatever `TMPDIR` is. Without it, bwrap fails with only "Failed to
    // mount tmpfs".
    if !Path::new("/tmp").is_dir() {
        anyhow::bail!(
            "bubblewrap requires that /tmp is a directory, which it mounts the sandbox's root upon"
        );
    }

    let pull::Pulled {
        rootfs,
        inspection,
        working_dir,
    } = pull::pull(&image, &ctx.log_sink).await?;

    let crate::policy::Admitted {
        advertised_ports,
        usage_rate,
    } = crate::policy::admit(
        policy,
        crate::image::Declarations::parse(&inspection)?,
        P::TASK_TYPE,
        &ctx.task_name,
        secrets,
    )?;
    let argv = inspection.get_argv()?;

    let mounts = mount.parent().expect("mount has a parent").to_owned();
    tokio::task::spawn_blocking(move || sweep_stale_mounts(&mounts))
        .await
        .context("sweep of stale connector mounts panicked")?;

    let tmp = mount.join("tmp");
    std::fs::create_dir(&tmp).context("creating the connector's /tmp")?;
    let lock = lock_run(mount)?;

    let persist = match &ctx.start.volume {
        None => None,
        Some(volume) => {
            let mountpoint = mount.join("persist");
            std::fs::create_dir(&mountpoint).context("creating the connector mount's persist/")?;
            Some(match volume {
                crate::proto::request::start::Volume::HostDir(dir) => PathBuf::from(dir),
                crate::proto::request::start::Volume::Ephemeral(_) => mountpoint,
            })
        }
    };

    let host_files: Vec<&str> = ["/etc/resolv.conf", "/etc/hosts"]
        .into_iter()
        .filter(|path| Path::new(path).exists())
        .collect();

    // Agent sandboxes intercept TLS with a CA they publish through
    // `SSL_CERT_FILE`. The connector trusts that file in place of its image's
    // CA bundle.
    let ca_bundle = match std::env::var_os("SSL_CERT_FILE") {
        None => None,
        Some(host_cert_file) => {
            std::fs::copy(&host_cert_file, mount.join("ca-bundle.crt"))
                .with_context(|| format!("copying SSL_CERT_FILE {host_cert_file:?}"))?;
            Some(format!("{}/ca-bundle.crt", launch::MOUNT))
        }
    };
    // `std::env::vars` panics on a variable which isn't UTF-8.
    let host_env: BTreeMap<String, String> = std::env::vars_os()
        .filter_map(|(key, value)| Some((key.into_string().ok()?, value.into_string().ok()?)))
        .collect();
    let env = launch::environment(
        &inspection.config.env,
        runtime_env,
        &host_env,
        ca_bundle.as_deref(),
    );

    let args = launch::run_args(&launch::Run {
        rootfs: &rootfs,
        mount,
        tmp: &tmp,
        persist: persist.as_deref(),
        host_files: &host_files,
        working_dir: working_dir.as_deref().unwrap_or("/"),
        argv: &argv,
    });
    tracing::debug!(?args, "invoking bwrap");

    let container = crate::Container {
        ip_addr: "127.0.0.1".to_string(),
        advertised_ports,
        mapped_host_ports: BTreeMap::new(),
        usage_rate,
    };
    ctx.log_sink
        .send(crate::build_log(
            ops::LogLevel::Info,
            "started connector sandbox",
            [
                ("image", crate::json_field(&image)),
                ("container", crate::json_field(&container)),
            ],
        ))
        .await;

    let codec = inspection.runtime_codec();
    let spec_alone = inspection.is_frozen_derive();

    // Dropping the response stream drops `serve`, which kills bwrap, and its
    // `--die-with-parent` then kills the connector's PID namespace. `lock`
    // is declared first and so released after the kill.
    let response_rx = crate::protocol::drive(move |response_tx| async move {
        let _lock = lock;
        let command = || {
            let mut command = async_process::Command::new(&bwrap);
            command.args(&args).env_clear().envs(&env);
            command
        };
        connector_init::serve::serve(
            command,
            codec,
            spec_alone,
            None,
            requests.map(Ok),
            &response_tx,
        )
        .await
    });

    Ok(crate::Transport {
        response_rx,
        container: Some(container),
        process: None,
        vmm: None,
        stderr_overflow: futures::future::pending().boxed(),
    })
}

/// Lock file of a bwrap run, within its connector mount. It's held until the
/// run's sandbox is killed.
///
/// The mount's removal doesn't await the sandbox's death. Its processes die
/// shortly after bwrap does, and until then they may still be writing
/// (`uv`), which fails the removal. A process which is killed removes
/// nothing. Either leaves a mount whose lock is released, which the next
/// start removes ([`sweep_stale_mounts`]).
const RUN_LOCK: &str = ".bwrap.lock";

/// Lock a run's `RUN_LOCK`. It's locked before it's renamed into place, so a
/// sweep never finds a live run's lock unlocked.
fn lock_run(mount: &Path) -> anyhow::Result<std::fs::File> {
    let staged = mount.join(".bwrap.lock.tmp");
    let file = std::fs::File::create(&staged).context("creating run lock")?;
    rustix::fs::flock(&file, rustix::fs::FlockOperation::LockExclusive)
        .context("locking run lock")?;
    std::fs::rename(&staged, mount.join(RUN_LOCK)).context("renaming run lock")?;
    Ok(file)
}

/// Remove connector mounts of bwrap runs which ended without their removal,
/// which is every mount having an unlocked `RUN_LOCK`.
fn sweep_stale_mounts(mounts: &Path) {
    let Ok(entries) = std::fs::read_dir(mounts) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(lock) = std::fs::File::open(entry.path().join(RUN_LOCK)) else {
            continue;
        };
        if rustix::fs::flock(&lock, rustix::fs::FlockOperation::NonBlockingLockExclusive).is_ok() {
            tracing::debug!(mount = %entry.path().display(), "removing stale connector mount");
            _ = std::fs::remove_dir_all(entry.path());
        }
    }
}
