//! Pull a connector image from its registry into a cached root filesystem.
//!
//! The cache lives under `$XDG_CACHE_HOME/flowctl/bwrap` (see `cache_dir`):
//! - `images/<digest>/` holds an image's `rootfs/` and its OCI `config.json`.
//!   `<digest>` is the digest its tag resolved to.
//! - `tags/<sha256 of image name>` holds the digest a tag last resolved to.
//!   Its mtime is when the registry was last asked.
//!
//! A tag resolved within `TAG_WINDOW` isn't resolved again. Each resolution
//! costs a token fetch and a manifest request, which take seconds behind the
//! egress proxies of agent sandboxes, and a `flowctl preview` starts its
//! connector several times.
//!
//! An image is unpacked into a temporary directory and renamed into place,
//! so concurrent pulls of one image never observe a partial root. Nothing
//! removes a cached image.

use anyhow::Context;
use futures::StreamExt;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// Layers downloading at once.
const CONCURRENT_DOWNLOADS: usize = 3;
/// How long a resolved tag is used without asking its registry.
const TAG_WINDOW: Duration = Duration::from_secs(10 * 60);

/// A pulled image.
pub(crate) struct Pulled {
    pub rootfs: PathBuf,
    /// The image as `docker image inspect` would describe it.
    pub inspection: connector_init::inspect::Image,
    /// `WORKDIR` of the image, if any.
    pub working_dir: Option<String>,
}

/// Fields of an OCI image configuration which a sandbox uses.
#[derive(serde::Deserialize)]
struct OciImage {
    #[serde(default)]
    config: OciConfig,
}

#[derive(Default, serde::Deserialize)]
#[serde(rename_all = "PascalCase", default)]
struct OciConfig {
    env: Option<Vec<String>>,
    entrypoint: Option<Vec<String>>,
    cmd: Option<Vec<String>>,
    working_dir: Option<String>,
    labels: Option<BTreeMap<String, String>>,
    exposed_ports: Option<BTreeMap<String, serde_json::Value>>,
}

/// Pull the `linux/amd64` variant of `image` anonymously, or use its cached
/// copy when its tag's digest is unchanged.
pub(crate) async fn pull(image: &str, log_sink: &crate::LogSink) -> anyhow::Result<Pulled> {
    if image.ends_with(":local") {
        anyhow::bail!(
            "{image} is a locally-built image, which requires Docker. Docker is unavailable, \
             and the bubblewrap connector runtime has no local image store"
        );
    }
    let reference: oci_client::Reference = image
        .parse()
        .with_context(|| format!("parsing image name {image}"))?;
    let cache = cache_dir()?;
    let client = oci_client::Client::new(oci_client::client::ClientConfig {
        platform_resolver: Some(Box::new(oci_client::client::linux_amd64_resolver)),
        ..Default::default()
    });

    let digest = resolve_digest(&client, &reference, &cache, image).await?;
    if !is_sha256_digest(&digest) {
        anyhow::bail!("{image} resolved to digest {digest:?}, which isn't a sha256 digest");
    }
    let entry = cache.join("images").join(digest.replace(':', "-"));
    let config_path = entry.join("config.json");

    if !config_path.exists() {
        log_sink
            .send(crate::build_log(
                ops::LogLevel::Info,
                "pulling connector image",
                [
                    ("image", crate::json_field(&image)),
                    ("digest", crate::json_field(&digest)),
                ],
            ))
            .await;

        let pinned = oci_client::Reference::with_digest(
            reference.registry().to_string(),
            reference.repository().to_string(),
            digest.clone(),
        );
        download(&client, &pinned, &entry)
            .await
            .with_context(|| format!("pulling {image}"))?;
    }

    let config = std::fs::read(&config_path).context("reading cached image config")?;
    inspect(image, &config, entry.join("rootfs"))
}

/// Resolve the digest of `reference` with one HEAD request, unless its tag
/// was resolved within `TAG_WINDOW`.
async fn resolve_digest(
    client: &oci_client::Client,
    reference: &oci_client::Reference,
    cache: &Path,
    image: &str,
) -> anyhow::Result<String> {
    if let Some(digest) = reference.digest() {
        return Ok(digest.to_string());
    }
    let tag_file = cache.join("tags").join(sha256_hex(image.as_bytes()));

    if let Some((digest, age)) = read_recent_tag(&tag_file, SystemTime::now()) {
        tracing::debug!(image, digest, ?age, "using recently resolved image digest");
        return Ok(digest);
    }
    let digest = client
        .fetch_manifest_digest(reference, &oci_client::secrets::RegistryAuth::Anonymous)
        .await
        .with_context(|| format!("resolving {image} in its registry"))?;

    write_atomic(&tag_file, digest.as_bytes()).context("recording image digest")?;
    Ok(digest)
}

/// The digest of `tag_file` and its age, if it was written within
/// `TAG_WINDOW` of `now`. An mtime after `now` counts as expired, and a
/// content which isn't a sha256 digest counts as absent.
fn read_recent_tag(tag_file: &Path, now: SystemTime) -> Option<(String, Duration)> {
    let modified = std::fs::metadata(tag_file).ok()?.modified().ok()?;
    let age = now.duration_since(modified).ok()?;
    if age >= TAG_WINDOW {
        return None;
    }
    let digest = std::fs::read_to_string(tag_file).ok()?;
    is_sha256_digest(&digest).then_some((digest, age))
}

/// Is `digest` a sha256 digest, as `sha256:<64 lowercase hex>`? A digest
/// names a cache directory, so it mustn't carry path components.
fn is_sha256_digest(digest: &str) -> bool {
    digest.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    })
}

/// Download and unpack the image of `pinned` into the cache `entry`.
async fn download(
    client: &oci_client::Client,
    pinned: &oci_client::Reference,
    entry: &Path,
) -> anyhow::Result<()> {
    let (manifest, _digest, config) = client
        .pull_manifest_and_config(pinned, &oci_client::secrets::RegistryAuth::Anonymous)
        .await
        .context("pulling image manifest")?;

    let parent = entry.parent().expect("cache entry has a parent");
    std::fs::create_dir_all(parent)
        .with_context(|| format!("creating image cache {}", parent.display()))?;
    let staged = tempfile::Builder::new()
        .prefix(".pull-")
        .tempdir_in(parent)
        .context("creating staged image directory")?;
    let staged_path = staged.path().to_owned();
    let rootfs = staged_path.join("rootfs");
    std::fs::create_dir(&rootfs)?;

    // Layers download concurrently, and unpack in order as each completes.
    // Downloads proceed while a layer unpacks. Both are this one future, so
    // dropping it cancels them.
    let (downloaded_tx, mut downloaded_rx) = tokio::sync::mpsc::channel(1);

    // Each download owns what it uses. A stream of futures which borrow
    // isn't `Send` in the general way that `tokio::spawn` of a session needs.
    let mut layers = futures::stream::iter(manifest.layers.into_iter().enumerate())
        .map(|(index, layer)| {
            let (client, pinned) = (client.clone(), pinned.clone());
            let path = staged_path.join(format!("layer-{index}"));

            async move {
                let file = tokio::fs::File::create(&path).await?;
                let mut file = tokio::io::BufWriter::new(file);
                client
                    .pull_blob(&pinned, &layer, &mut file)
                    .await
                    .with_context(|| format!("downloading layer {}", layer.digest))?;
                tokio::io::AsyncWriteExt::flush(&mut file).await?;
                anyhow::Ok(path)
            }
        })
        .buffered(CONCURRENT_DOWNLOADS);

    // `downloaded_tx` is moved, so its drop ends `unpacks`.
    let downloads = async move {
        while let Some(path) = layers.next().await {
            downloaded_tx
                .send(path?)
                .await
                .expect("the receiver outlives this future");
        }
        anyhow::Ok(())
    };
    let unpacks = async {
        while let Some(path) = downloaded_rx.recv().await {
            let rootfs = rootfs.clone();

            tokio::task::spawn_blocking(ops::tracing::inherit_subscriber(move || {
                let layer = std::fs::File::open(&path)?;
                super::flatten::apply_layer(&rootfs, layer)?;
                std::fs::remove_file(&path).context("removing unpacked layer")
            }))
            .await
            .context("layer unpack panicked")??;
        }
        anyhow::Ok(())
    };
    futures::try_join!(downloads, unpacks)?;

    super::flatten::prepare_mount_points(&rootfs)?;
    std::fs::write(staged_path.join("config.json"), config.as_bytes())?;

    // A concurrent pull may have won, in which case `staged` is dropped.
    match std::fs::rename(&staged_path, entry) {
        Ok(()) => {
            _ = staged.keep();
            Ok(())
        }
        Err(_) if entry.join("config.json").exists() => Ok(()),
        Err(err) => Err(err).with_context(|| format!("renaming into {}", entry.display())),
    }
}

/// Describe a pulled image as `docker image inspect` would.
fn inspect(image: &str, config: &[u8], rootfs: PathBuf) -> anyhow::Result<Pulled> {
    let OciImage {
        config:
            OciConfig {
                env,
                entrypoint,
                cmd,
                working_dir,
                labels,
                exposed_ports,
            },
    } = serde_json::from_slice(config).context("parsing image config")?;

    let inspection = connector_init::inspect::Image {
        // Docker identifies an image by the digest of its config.
        id: format!("sha256:{}", sha256_hex(config)),
        config: connector_init::inspect::ImageConfig {
            cmd,
            entrypoint,
            labels: labels.unwrap_or_default(),
            env: env.unwrap_or_default(),
            exposed_ports: exposed_ports.unwrap_or_default(),
        },
        repo_tags: vec![image.to_string()],
    };

    Ok(Pulled {
        rootfs,
        inspection,
        working_dir: working_dir.filter(|dir| !dir.is_empty()),
    })
}

fn cache_dir() -> anyhow::Result<PathBuf> {
    if let Some(base) = dirs::cache_dir().filter(|base| base.is_dir()) {
        return Ok(base.join("flowctl").join("bwrap"));
    }
    // ChatGPT compatibility. Its agent sandbox sets `XDG_CACHE_HOME` to a
    // directory which doesn't exist, and runs each shell command in a fresh
    // filesystem. Only the working directory persists across commands, so
    // images cached anywhere else are pulled again by every command.
    // Elsewhere the user's cache directory exists, and this isn't reached.
    Ok(std::env::current_dir()
        .context("resolving the working directory")?
        .join(".bwrap_layers"))
}

fn write_atomic(path: &Path, content: &[u8]) -> anyhow::Result<()> {
    let dir = path.parent().expect("path has a parent");
    std::fs::create_dir_all(dir)?;
    let staged = tempfile::NamedTempFile::new_in(dir)?;
    std::fs::write(staged.path(), content)?;
    staged.persist(path)?;
    Ok(())
}

fn sha256_hex(content: &[u8]) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(content)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[cfg(test)]
mod test {
    use std::time::Duration;

    const DIGEST: &str = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    #[test]
    fn uses_a_recently_resolved_tag() {
        let dir = tempfile::tempdir().unwrap();
        let tag = dir.path().join("tag");
        std::fs::write(&tag, DIGEST).unwrap();
        let modified = std::fs::metadata(&tag).unwrap().modified().unwrap();

        let ages = [
            Duration::ZERO,
            Duration::from_secs(9 * 60),
            Duration::from_secs(10 * 60),
        ];
        let recent = ages.map(|age| super::read_recent_tag(&tag, modified + age));
        // An mtime after now counts as expired.
        let future = super::read_recent_tag(&tag, modified - Duration::from_secs(1));

        insta::assert_debug_snapshot!((recent, future), @r#"
        (
            [
                Some(
                    (
                        "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                        0ns,
                    ),
                ),
                Some(
                    (
                        "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                        540s,
                    ),
                ),
                None,
            ],
            None,
        )
        "#);

        // A tag file which doesn't hold a sha256 digest is resolved again.
        std::fs::write(&tag, "sha256:../../escape").unwrap();
        let modified = std::fs::metadata(&tag).unwrap().modified().unwrap();
        assert_eq!(super::read_recent_tag(&tag, modified), None);
    }

    #[test]
    fn accepts_only_sha256_digests() {
        let upper = DIGEST.to_uppercase().replace("SHA256", "sha256");
        let checked = [
            DIGEST,
            &DIGEST[..DIGEST.len() - 1],
            &format!("{DIGEST}0"),
            &upper,
            &DIGEST.replace("sha256", "sha512"),
            &DIGEST.replace(':', "-"),
            "sha256:../../../../etc",
            "sha256:",
        ]
        .map(|digest| (digest.to_string(), super::is_sha256_digest(digest)));

        insta::assert_debug_snapshot!(checked, @r#"
        [
            (
                "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                true,
            ),
            (
                "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde",
                false,
            ),
            (
                "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0",
                false,
            ),
            (
                "sha256:0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF",
                false,
            ),
            (
                "sha512:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                false,
            ),
            (
                "sha256-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                false,
            ),
            (
                "sha256:../../../../etc",
                false,
            ),
            (
                "sha256:",
                false,
            ),
        ]
        "#);
    }

    #[test]
    fn inspects_an_oci_config() {
        let config = serde_json::json!({
            "architecture": "amd64",
            "os": "linux",
            "config": {
                "User": "nonroot:nonroot",
                "Env": ["PATH=/connector:/usr/bin:/bin"],
                "Entrypoint": ["/connector/source-acme"],
                "WorkingDir": "/connector",
                "Labels": {"FLOW_RUNTIME_PROTOCOL": "capture"},
                "ExposedPorts": {"8080/tcp": {}},
            },
            "rootfs": {"type": "layers", "diff_ids": []},
        })
        .to_string();

        let pulled = super::inspect(
            "ghcr.io/estuary/derive-python:dev",
            config.as_bytes(),
            "/cache/rootfs".into(),
        )
        .unwrap();

        assert_eq!(pulled.working_dir.as_deref(), Some("/connector"));
        assert!(pulled.inspection.is_frozen_derive());
        insta::assert_debug_snapshot!(pulled.inspection.config, @r#"
        ImageConfig {
            cmd: None,
            entrypoint: Some(
                [
                    "/connector/source-acme",
                ],
            ),
            labels: {
                "FLOW_RUNTIME_PROTOCOL": "capture",
            },
            env: [
                "PATH=/connector:/usr/bin:/bin",
            ],
            exposed_ports: {
                "8080/tcp": Object {},
            },
        }
        "#);
    }
}
