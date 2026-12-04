//! Snapshots of the `/work` of sandboxes, as gzipped tarballs in object storage.
//!
//! Each sandbox has at most one snapshot, at `<root>/<sandbox id>.tar.gz`,
//! which each stop replaces. The root is a `gs://` or `file://` URL of
//! `crate::object_store`, whose puts are atomic.

use futures::StreamExt;

pub use crate::object_store::Body;

pub struct Store {
    root: url::Url,
    /// A put of a larger body is refused.
    max_bytes: u64,
}

/// Outcomes of [`Store::put`].
#[derive(Debug, PartialEq)]
pub enum Put {
    Stored,
    /// The body exceeded the maximum size, and nothing was stored.
    TooLarge,
}

impl Store {
    /// A store under `root`, a `gs://` or `file://` URL of a directory.
    pub fn new(root: url::Url, max_bytes: u64) -> anyhow::Result<Self> {
        anyhow::ensure!(
            root.path().ends_with('/'),
            "sandbox snapshots root {root} must end with '/'"
        );
        crate::object_store::check_url(&root)
            .map_err(|err| err.context("invalid sandbox snapshots root"))?;
        Ok(Self { root, max_bytes })
    }

    fn url(&self, id: models::Id) -> url::Url {
        self.root
            .join(&format!("{id}.tar.gz"))
            .expect("a flowid is a valid relative URL")
    }

    /// Returns the snapshot of sandbox `id`, or None if it has none.
    /// Any other failure is an error: callers act on None as final.
    pub async fn get(&self, id: models::Id) -> anyhow::Result<Option<Body>> {
        crate::object_store::get(&self.url(id)).await
    }

    /// Stores `body` as the snapshot of sandbox `id`, replacing any other.
    /// An error of `body` fails the put, and stores nothing.
    pub async fn put(&self, id: models::Id, body: Body) -> anyhow::Result<Put> {
        // A body past the limit fails, which fails the put and stores nothing.
        let too_large = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let max_bytes = self.max_bytes;
        let mut written: u64 = 0;

        let body = body.map({
            let too_large = too_large.clone();
            move |chunk| {
                let chunk = chunk?;
                written += chunk.len() as u64;
                if written > max_bytes {
                    too_large.store(true, std::sync::atomic::Ordering::Relaxed);
                    anyhow::bail!("sandbox snapshot exceeds {max_bytes} bytes");
                }
                Ok(chunk)
            }
        });

        match crate::object_store::put(&self.url(id), body.boxed()).await {
            Ok(()) => Ok(Put::Stored),
            Err(_) if too_large.load(std::sync::atomic::Ordering::Relaxed) => Ok(Put::TooLarge),
            Err(err) => Err(err),
        }
    }

    /// Deletes the snapshot of sandbox `id`. A missing one is not an error.
    pub async fn delete(&self, id: models::Id) -> anyhow::Result<()> {
        crate::object_store::delete(&self.url(id)).await
    }
}

#[cfg(test)]
mod test {
    use super::Store;
    use futures::StreamExt;

    fn body(chunks: Vec<&'static [u8]>) -> super::Body {
        futures::stream::iter(
            chunks
                .into_iter()
                .map(|chunk| Ok(bytes::Bytes::from_static(chunk))),
        )
        .boxed()
    }

    async fn read(store: &Store, id: models::Id) -> Option<String> {
        let mut body = store.get(id).await.unwrap()?;
        let mut data = Vec::new();
        while let Some(chunk) = body.next().await {
            data.extend_from_slice(&chunk.unwrap());
        }
        Some(String::from_utf8(data).unwrap())
    }

    #[tokio::test]
    async fn test_size_limit() {
        let dir = tempfile::tempdir().unwrap();
        let root = url::Url::from_directory_path(dir.path()).unwrap();
        let store = Store::new(root, 8).unwrap();
        let id = models::Id::new([1, 2, 3, 4, 5, 6, 7, 8]);

        let mut outcomes = Vec::new();
        for chunks in [vec![&b"one"[..], b"two"], vec![b"12345", b"6789"]] {
            let put = store.put(id, body(chunks)).await.unwrap();
            outcomes.push(format!("{put:?}: {:?}", read(&store, id).await));
        }

        insta::assert_debug_snapshot!(outcomes, @r#"
        [
            "Stored: Some(\"onetwo\")",
            "TooLarge: Some(\"onetwo\")",
        ]
        "#);
    }
}
