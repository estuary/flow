//! Objects named by `gs://` or `file://` URLs.
//!
//! A `gs://` object is reached through the Cloud Storage XML API, with
//! credentials of `gcp_auth::provider`. A `file://` object is a file, as
//! used by local stacks and tests. Its parent directories are created on put.
//!
//! A put is atomic: either the whole body is stored, or the previous object is
//! left as it was. Cloud Storage creates an object only when its upload request
//! completes. A failed body aborts the request before its final chunk is sent.
//! A `file://` put writes a temporary file and renames it.

use anyhow::Context;
use futures::{StreamExt, TryStreamExt};

/// The body of an object, as it's read or written.
pub type Body = futures::stream::BoxStream<'static, anyhow::Result<bytes::Bytes>>;

/// Returns the body of the object at `url`, or None if it doesn't exist.
/// Any other failure is an error.
pub async fn get(url: &url::Url) -> anyhow::Result<Option<Body>> {
    if url.scheme() == "file" {
        let path = file_path(url)?;
        return match tokio::fs::File::open(&path).await {
            Ok(file) => Ok(Some(
                tokio_util::io::ReaderStream::new(file)
                    .map(|chunk| chunk.context("reading object file"))
                    .boxed(),
            )),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(anyhow::Error::new(err).context(format!("opening {url}"))),
        };
    }

    let gcs = gcs().await?;
    let response = gcs
        .send(gcs.request(reqwest::Method::GET, url)?)
        .await
        .with_context(|| format!("fetching {url}"))?;
    let Some(response) = check(response)
        .await
        .with_context(|| format!("fetching {url}"))?
    else {
        return Ok(None);
    };

    Ok(Some(
        response
            .bytes_stream()
            .map_err(|err| anyhow::Error::new(err).context("reading object body"))
            .boxed(),
    ))
}

/// Stores `body` as the object at `url`, replacing any other.
/// An error of `body` fails the put, and stores nothing.
pub async fn put(url: &url::Url, mut body: Body) -> anyhow::Result<()> {
    if url.scheme() == "file" {
        let path = file_path(url)?;
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .with_context(|| format!("creating {}", parent.display()))?;
        }
        let temp = path.with_extension(format!("tmp-{:016x}", rand::random::<u64>()));
        let mut file = tokio::fs::File::create(&temp)
            .await
            .with_context(|| format!("creating {}", temp.display()))?;

        let outcome = async {
            while let Some(chunk) = body.next().await {
                tokio::io::AsyncWriteExt::write_all(&mut file, &chunk?)
                    .await
                    .with_context(|| format!("writing {}", temp.display()))?;
            }
            file.sync_all()
                .await
                .with_context(|| format!("syncing {}", temp.display()))?;
            tokio::fs::rename(&temp, &path)
                .await
                .with_context(|| format!("renaming {} to {}", temp.display(), path.display()))
        }
        .await;

        if outcome.is_err() {
            let _ = tokio::fs::remove_file(&temp).await;
        }
        return outcome;
    }

    // A body with an error ends the request without its terminating chunk,
    // and Cloud Storage discards the partial upload.
    let gcs = gcs().await?;
    let request = gcs
        .request(reqwest::Method::PUT, url)?
        .bearer_auth(gcs.token().await?.as_str())
        .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
        .body(reqwest::Body::wrap_stream(body));

    let response = request
        .send()
        .await
        .with_context(|| format!("uploading {url}"))?;
    check(response)
        .await
        .with_context(|| format!("uploading {url}"))?;

    Ok(())
}

/// Deletes the object at `url`. A missing one is not an error.
pub async fn delete(url: &url::Url) -> anyhow::Result<()> {
    if url.scheme() == "file" {
        let path = file_path(url)?;
        return match tokio::fs::remove_file(&path).await {
            Err(err) if err.kind() != std::io::ErrorKind::NotFound => {
                Err(anyhow::Error::new(err).context(format!("removing {url}")))
            }
            _ => Ok(()),
        };
    }

    let gcs = gcs().await?;
    let response = gcs
        .send(gcs.request(reqwest::Method::DELETE, url)?)
        .await
        .with_context(|| format!("deleting {url}"))?;
    check(response)
        .await
        .with_context(|| format!("deleting {url}"))?;

    Ok(())
}

/// Checks that `url` can name objects: it's a `gs://` URL with a bucket,
/// or a `file://` URL.
pub fn check_url(url: &url::Url) -> anyhow::Result<()> {
    match url.scheme() {
        "gs" if url.host_str().is_some_and(|host| !host.is_empty()) => Ok(()),
        "gs" => anyhow::bail!("{url} has no bucket"),
        "file" => file_path(url).map(|_| ()),
        scheme => anyhow::bail!("{url} has unsupported scheme {scheme}"),
    }
}

fn file_path(url: &url::Url) -> anyhow::Result<std::path::PathBuf> {
    url.to_file_path()
        .map_err(|()| anyhow::anyhow!("{url} is not a local file path"))
}

struct Gcs {
    http: reqwest::Client,
    tokens: std::sync::Arc<dyn gcp_auth::TokenProvider>,
}

/// Credentials are found on first use. A process which uses only `file://`
/// objects, such as a local stack, never needs them.
static GCS: tokio::sync::OnceCell<Gcs> = tokio::sync::OnceCell::const_new();

async fn gcs() -> anyhow::Result<&'static Gcs> {
    GCS.get_or_try_init(|| async {
        let tokens = gcp_auth::provider()
            .await
            .context("finding GCP credentials for Cloud Storage")?;
        let http = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(30))
            .read_timeout(std::time::Duration::from_secs(60))
            .build()
            .context("building Cloud Storage HTTP client")?;
        Ok(Gcs { http, tokens })
    })
    .await
}

const SCOPE: &str = "https://www.googleapis.com/auth/devstorage.read_write";

impl Gcs {
    /// A request of the XML API for the object at `url`, a `gs://` URL.
    /// An object name's `/` are literal in the XML API's path, so `url`'s
    /// percent-encoded path maps onto it as-is.
    fn request(
        &self,
        method: reqwest::Method,
        url: &url::Url,
    ) -> anyhow::Result<reqwest::RequestBuilder> {
        anyhow::ensure!(url.scheme() == "gs", "{url} is not a gs:// URL");
        let bucket = url.host_str().context("gs:// URL has no bucket")?;
        let endpoint = format!("https://storage.googleapis.com/{bucket}{}", url.path());

        Ok(self.http.request(method, endpoint))
    }

    async fn token(&self) -> anyhow::Result<std::sync::Arc<gcp_auth::Token>> {
        self.tokens
            .token(&[SCOPE])
            .await
            .context("fetching GCP access token")
    }

    /// Sends a request without a body, retrying a transient failure.
    async fn send(&self, request: reqwest::RequestBuilder) -> anyhow::Result<reqwest::Response> {
        let mut attempt = 0;
        loop {
            let retry = request
                .try_clone()
                .expect("a request without a body can be cloned")
                .bearer_auth(self.token().await?.as_str())
                .send()
                .await;

            attempt += 1;
            let transient = match &retry {
                Ok(response) => {
                    let status = response.status();
                    status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS
                }
                Err(err) => err.is_connect() || err.is_timeout(),
            };
            if !transient || attempt == RETRIES {
                return Ok(retry?);
            }
            tokio::time::sleep(std::time::Duration::from_millis(250 << attempt)).await;
        }
    }
}

const RETRIES: u32 = 5;

/// Returns `response` if it succeeded, or None if its object doesn't exist.
/// Any other failure is an error with its status and body. A missing bucket
/// is such an error, so that a misconfigured root doesn't read as empty.
async fn check(response: reqwest::Response) -> anyhow::Result<Option<reqwest::Response>> {
    let status = response.status();
    if status.is_success() {
        return Ok(Some(response));
    }
    let body = response.text().await.unwrap_or_default();
    if status == reqwest::StatusCode::NOT_FOUND && body.contains("<Code>NoSuchKey</Code>") {
        return Ok(None);
    }
    anyhow::bail!("Cloud Storage responded {status}: {}", body.trim())
}

#[cfg(test)]
mod test {
    use futures::StreamExt;

    fn body(chunks: Vec<anyhow::Result<&'static [u8]>>) -> super::Body {
        futures::stream::iter(
            chunks
                .into_iter()
                .map(|chunk| chunk.map(bytes::Bytes::from_static)),
        )
        .boxed()
    }

    async fn read(url: &url::Url) -> Option<String> {
        let mut body = super::get(url).await.unwrap()?;
        let mut data = Vec::new();
        while let Some(chunk) = body.next().await {
            data.extend_from_slice(&chunk.unwrap());
        }
        Some(String::from_utf8(data).unwrap())
    }

    /// Exercises get, put, and delete of an object under `root`.
    async fn exercise(root: &url::Url) -> Vec<String> {
        let url = root
            .join(&format!("object-store-test-{:016x}", rand::random::<u64>()))
            .unwrap();

        let mut outcomes = vec![format!("missing: {:?}", read(&url).await)];

        super::put(&url, body(vec![Ok(b"one"), Ok(b"two")]))
            .await
            .unwrap();
        outcomes.push(format!("put: {:?}", read(&url).await));

        // A failed body leaves the previous object.
        let err = super::put(
            &url,
            body(vec![Ok(b"x"), Err(anyhow::anyhow!("tar failed"))]),
        )
        .await
        .unwrap_err();
        outcomes.push(format!(
            "failed put: {:?}",
            (format!("{err:#}").contains("tar failed"), read(&url).await)
        ));

        super::delete(&url).await.unwrap();
        super::delete(&url).await.unwrap();
        outcomes.push(format!("deleted: {:?}", read(&url).await));

        outcomes
    }

    #[tokio::test]
    async fn test_file_objects() {
        let dir = tempfile::tempdir().unwrap();
        // The directory of an object is created on put.
        let root = url::Url::from_directory_path(dir.path().join("nested/root")).unwrap();

        let mut outcomes = exercise(&root).await;

        // No temporary files remain.
        let files = std::fs::read_dir(dir.path().join("nested/root"))
            .unwrap()
            .count();
        outcomes.push(format!("files: {files}"));

        insta::assert_debug_snapshot!(outcomes, @r#"
        [
            "missing: None",
            "put: Some(\"onetwo\")",
            "failed put: (true, Some(\"onetwo\"))",
            "deleted: None",
            "files: 0",
        ]
        "#);
    }

    /// Runs against Cloud Storage when `FLOW_TEST_GCS_ROOT` is a `gs://` URL
    /// of a writable directory, with ambient GCP credentials.
    #[tokio::test]
    async fn test_gcs_objects() {
        let Ok(root) = std::env::var("FLOW_TEST_GCS_ROOT") else {
            return;
        };
        let root = url::Url::parse(&root).unwrap();
        insta::assert_debug_snapshot!(exercise(&root).await, @r#"
        [
            "missing: None",
            "put: Some(\"onetwo\")",
            "failed put: (true, Some(\"onetwo\"))",
            "deleted: None",
        ]
        "#);
    }
}
