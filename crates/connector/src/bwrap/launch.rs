//! bwrap arguments and environment of one connector run.
//!
//! The connector's root is its image's cached root, bound read-only. Within
//! it:
//! - `/connector-mount` is the connector mount, bound read-only, and
//!   `/connector-mount/persist` is its writable volume, if any.
//! - `/tmp` is a writable host directory within the connector mount, so it
//!   is deleted with the mount.
//! - `/etc/resolv.conf` and `/etc/hosts` are the host's, as the connector
//!   shares the host network.
//! - `/proc` and `/dev` are the host's. A nested sandbox, such as an agent
//!   harness, may refuse fresh ones.
//!
//! The connector runs as the host user, whatever the `USER` of its image, in
//! its own user, PID, IPC, and UTS namespaces. Killing bwrap kills the whole
//! PID namespace, as `--die-with-parent` kills its PID 1.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::Path;

/// Path of the connector mount within the sandbox.
pub(crate) const MOUNT: &str = "/connector-mount";

/// Host proxy settings which pass into the sandbox.
const PROXY_VARS: &[&str] = &[
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
];

/// Variables through which TLS libraries locate a CA bundle.
const CA_VARS: &[&str] = &[
    "SSL_CERT_FILE",
    "REQUESTS_CA_BUNDLE",
    "NODE_EXTRA_CA_CERTS",
    "PIP_CERT",
];

/// `PATH` of an image which sets none, as Docker defaults it.
const DEFAULT_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";

/// One connector run, as bwrap must be told it.
#[derive(Debug)]
pub(crate) struct Run<'a> {
    pub rootfs: &'a Path,
    /// Host connector mount, bound at [`MOUNT`].
    pub mount: &'a Path,
    /// Host directory bound at `/tmp`.
    pub tmp: &'a Path,
    /// Host directory bound writable at `<MOUNT>/persist`, if any.
    pub persist: Option<&'a Path>,
    /// Host files bound read-only over the image's files of the same paths.
    pub host_files: &'a [&'a str],
    pub working_dir: &'a str,
    pub argv: &'a [String],
}

/// Arguments of bwrap which run a connector.
pub(crate) fn run_args(run: &Run) -> Vec<OsString> {
    let mut args: Vec<OsString> = [
        "--unshare-user",
        "--unshare-pid",
        "--unshare-ipc",
        "--unshare-uts",
        "--die-with-parent",
    ]
    .map(OsString::from)
    .to_vec();

    let mut bind = |flag: &str, from: &Path, to: &str| {
        args.extend([flag.into(), from.into(), to.into()]);
    };
    bind("--ro-bind", run.rootfs, "/");
    bind("--ro-bind", run.mount, MOUNT);
    bind("--bind", run.tmp, "/tmp");
    if let Some(persist) = run.persist {
        bind("--bind", persist, &format!("{MOUNT}/persist"));
    }
    for file in run.host_files {
        bind("--ro-bind", Path::new(file), file);
    }
    bind("--ro-bind", Path::new("/proc"), "/proc");
    bind("--dev-bind", Path::new("/dev"), "/dev");

    args.extend(["--chdir", run.working_dir, "--"].map(OsString::from));
    args.extend(run.argv.iter().map(OsString::from));
    args
}

/// Build the connector's environment: the image's `Env`, then the runtime's,
/// then the host's proxies and CA bundle.
pub(crate) fn environment(
    image_env: &[String],
    runtime_env: BTreeMap<String, String>,
    host_env: &BTreeMap<String, String>,
    ca_bundle: Option<&str>,
) -> BTreeMap<String, String> {
    let mut env: BTreeMap<String, String> = image_env
        .iter()
        .filter_map(|entry| entry.split_once('='))
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();

    _ = env
        .entry("PATH".to_string())
        .or_insert(DEFAULT_PATH.to_string());
    // The root is read-only, so tools which write under `$HOME` (`uv`'s
    // cache) need it to be writable.
    _ = env.entry("HOME".to_string()).or_insert("/tmp".to_string());

    env.extend(runtime_env);
    env.insert("CONNECTOR_MOUNT".to_string(), MOUNT.to_string());
    env.insert("TMPDIR".to_string(), "/tmp".to_string());

    for var in PROXY_VARS {
        if let Some(value) = host_env.get(*var) {
            env.insert(var.to_string(), value.clone());
        }
    }
    if let Some(bundle) = ca_bundle {
        for var in CA_VARS {
            env.insert(var.to_string(), bundle.to_string());
        }
    }
    env
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn builds_run_arguments() {
        let argv = ["/connector/source-acme".to_string(), "--flag".to_string()];
        let args = run_args(&Run {
            rootfs: Path::new("/cache/images/sha256-abc/rootfs"),
            mount: Path::new("/tmp/connector-mounts-1000/mount-x"),
            tmp: Path::new("/tmp/connector-mounts-1000/mount-x/tmp"),
            persist: Some(Path::new("/home/acme/state")),
            host_files: &["/etc/resolv.conf", "/etc/hosts"],
            working_dir: "/connector",
            argv: &argv,
        });
        let args: Vec<_> = args.iter().map(|arg| arg.to_string_lossy()).collect();

        insta::assert_snapshot!(
            args.join(" "),
            @"--unshare-user --unshare-pid --unshare-ipc --unshare-uts --die-with-parent --ro-bind /cache/images/sha256-abc/rootfs / --ro-bind /tmp/connector-mounts-1000/mount-x /connector-mount --bind /tmp/connector-mounts-1000/mount-x/tmp /tmp --bind /home/acme/state /connector-mount/persist --ro-bind /etc/resolv.conf /etc/resolv.conf --ro-bind /etc/hosts /etc/hosts --ro-bind /proc /proc --dev-bind /dev /dev --chdir /connector -- /connector/source-acme --flag"
        );
    }

    #[test]
    fn builds_the_environment() {
        let image_env = [
            "PATH=/connector:/usr/bin".to_string(),
            "CONNECTOR_NAME=source-acme".to_string(),
            "MALFORMED".to_string(),
        ];
        let host_env = BTreeMap::from([
            (
                "HTTPS_PROXY".to_string(),
                "http://127.0.0.1:3128".to_string(),
            ),
            ("no_proxy".to_string(), "localhost".to_string()),
            (
                "AWS_SECRET_ACCESS_KEY".to_string(),
                "not forwarded".to_string(),
            ),
        ]);
        let runtime_env = BTreeMap::from([(
            "CONNECTOR_MOUNT".to_string(),
            "/tmp/connector-mounts-1000/mount-x".to_string(),
        )]);

        insta::assert_debug_snapshot!(
            environment(&image_env, runtime_env, &host_env, Some("/connector-mount/ca-bundle.crt")),
            @r#"
        {
            "CONNECTOR_MOUNT": "/connector-mount",
            "CONNECTOR_NAME": "source-acme",
            "HOME": "/tmp",
            "HTTPS_PROXY": "http://127.0.0.1:3128",
            "NODE_EXTRA_CA_CERTS": "/connector-mount/ca-bundle.crt",
            "PATH": "/connector:/usr/bin",
            "PIP_CERT": "/connector-mount/ca-bundle.crt",
            "REQUESTS_CA_BUNDLE": "/connector-mount/ca-bundle.crt",
            "SSL_CERT_FILE": "/connector-mount/ca-bundle.crt",
            "TMPDIR": "/tmp",
            "no_proxy": "localhost",
        }
        "#
        );
        insta::assert_debug_snapshot!(
            environment(&["HOME=/home/acme".to_string()], BTreeMap::new(), &BTreeMap::new(), None),
            @r#"
        {
            "CONNECTOR_MOUNT": "/connector-mount",
            "HOME": "/home/acme",
            "PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
            "TMPDIR": "/tmp",
        }
        "#
        );
    }
}
