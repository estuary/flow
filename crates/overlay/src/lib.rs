//! An encrypted overlay is an encrypted part of a task log entry.
//! Decrypting it yields a JSON value which merges into the entry's plaintext.
//!
//! A sealed overlay is standard base64 of:
//!
//! ```text
//! version (1 byte, 0x01) | nonce (12 bytes) | AES-256-GCM ciphertext and tag
//! ```
//!
//! The version byte is authenticated as additional data. The plaintext is a JSON
//! object holding `journal`, the log journal which the entry is written to, and
//! `overlay`, the value to merge into the whole entry. Whoever opens an overlay
//! must check that its caller may read `journal`.
//!
//! The entry holds its sealed overlay as the [`FIELD`] property of its `fields`.
//! A reader removes that property once it has merged the overlay.
//!
//! The AES key is derived from a data-plane auth key by HKDF-SHA256, with an
//! empty salt and `KEY_INFO`. The Go package `go/overlay` opens this same format,
//! and both are tested against `testdata/sealed.json`.
use anyhow::Context;
use base64::Engine;
use ring::{aead, hkdf, rand::SecureRandom};

/// Merges an overlay into the entry it's read from.
pub use json::merge;

/// Property of a log entry's `fields` which holds its sealed overlay.
pub const FIELD: &str = "encryptedOverlay";

const VERSION: u8 = 1;
const KEY_INFO: &[u8] = b"estuary.dev/encrypted-overlay/v1";

/// Contents are what a sealed overlay encrypts.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Contents {
    /// Name of the log journal which holds the entry.
    pub journal: String,
    /// Value to merge into the entry's plaintext.
    pub overlay: serde_json::Value,
}

/// Sealer seals overlays under the signing key of a data plane.
#[derive(Clone)]
pub struct Sealer {
    auth_key: Vec<u8>,
}

impl Sealer {
    /// Build a Sealer from the auth keys of a data plane, which are base64 and
    /// separated by whitespace or commas. It uses the first key.
    ///
    /// Returns None if there is no key. "AA==" isn't one: it's a well-known
    /// placeholder which allows for requests without a token.
    pub fn from_base64_keys(base64_keys: &str) -> anyhow::Result<Option<Self>> {
        let Some(first) = base64_keys
            .split(|c: char| c == ',' || c.is_whitespace())
            .find(|key| !key.is_empty() && *key != "AA==")
        else {
            return Ok(None);
        };
        let auth_key = base64::engine::general_purpose::STANDARD
            .decode(first)
            .context("auth key is not base64")?;

        Ok(Some(Self { auth_key }))
    }

    /// Seal `contents`.
    pub fn seal(&self, contents: &Contents) -> anyhow::Result<String> {
        let mut nonce = [0u8; aead::NONCE_LEN];
        ring::rand::SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| anyhow::anyhow!("failed to generate an overlay nonce"))?;

        seal_with_nonce(&self.auth_key, contents, nonce)
    }
}

fn seal_with_nonce(
    auth_key: &[u8],
    contents: &Contents,
    nonce: [u8; aead::NONCE_LEN],
) -> anyhow::Result<String> {
    let mut buf = serde_json::to_vec(contents).context("encoding overlay contents")?;

    derive_key(auth_key)
        .seal_in_place_append_tag(
            aead::Nonce::assume_unique_for_key(nonce),
            aead::Aad::from([VERSION]),
            &mut buf,
        )
        .map_err(|_| anyhow::anyhow!("failed to encrypt overlay"))?;

    let sealed = [&[VERSION], nonce.as_slice(), &buf].concat();
    Ok(base64::engine::general_purpose::STANDARD.encode(sealed))
}

/// Open a sealed overlay using the first of `auth_keys` which decrypts it.
pub fn open<'k>(
    auth_keys: impl IntoIterator<Item = &'k [u8]>,
    sealed: &str,
) -> anyhow::Result<Contents> {
    let sealed = base64::engine::general_purpose::STANDARD
        .decode(sealed)
        .context("overlay is not base64")?;

    let Some((&version, rest)) = sealed.split_first() else {
        anyhow::bail!("overlay is empty");
    };
    if version != VERSION {
        anyhow::bail!("overlay has unknown version {version}");
    }
    let Some((nonce, ciphertext)) = rest.split_first_chunk::<{ aead::NONCE_LEN }>() else {
        anyhow::bail!("overlay is truncated");
    };

    for auth_key in auth_keys {
        let mut buf = ciphertext.to_vec();

        if let Ok(plaintext) = derive_key(auth_key).open_in_place(
            aead::Nonce::assume_unique_for_key(*nonce),
            aead::Aad::from([version]),
            &mut buf,
        ) {
            return serde_json::from_slice(plaintext).context("decoding overlay contents");
        }
    }
    anyhow::bail!("no key decrypts this overlay")
}

fn derive_key(auth_key: &[u8]) -> aead::LessSafeKey {
    let unbound: aead::UnboundKey = hkdf::Salt::new(hkdf::HKDF_SHA256, &[])
        .extract(auth_key)
        .expand(&[KEY_INFO], &aead::AES_256_GCM)
        .expect("an AES-256 key is a valid HKDF-SHA256 output length")
        .into();
    aead::LessSafeKey::new(unbound)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(serde::Deserialize)]
    struct MergeCase {
        name: String,
        base: serde_json::Value,
        overlay: serde_json::Value,
        merged: serde_json::Value,
    }

    #[test]
    fn merge_vectors() {
        let cases: Vec<MergeCase> =
            serde_json::from_str(include_str!("../testdata/merge.json")).unwrap();

        for mut case in cases {
            merge(&mut case.base, case.overlay);
            assert_eq!(case.base, case.merged, "{}", case.name);
        }
    }

    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct SealedVector {
        auth_key: String,
        contents: Contents,
        nonce: String,
        sealed: String,
    }

    #[test]
    fn sealed_vector() {
        let vector: SealedVector =
            serde_json::from_str(include_str!("../testdata/sealed.json")).unwrap();

        let decode = |s: &str| base64::engine::general_purpose::STANDARD.decode(s).unwrap();
        let auth_key = decode(&vector.auth_key);
        let nonce = decode(&vector.nonce).try_into().unwrap();

        assert_eq!(
            seal_with_nonce(&auth_key, &vector.contents, nonce).unwrap(),
            vector.sealed
        );
        assert_eq!(
            open([auth_key.as_slice()], &vector.sealed).unwrap(),
            vector.contents
        );
    }

    #[test]
    fn sealer_uses_the_first_real_key() {
        let first_key = |keys: &str| {
            Sealer::from_base64_keys(keys)
                .unwrap()
                .map(|sealer| sealer.auth_key)
        };
        // "b25l" is base64 of "one", and "dHdv" of "two".
        assert_eq!(first_key("b25l dHdv"), Some(b"one".to_vec()));
        assert_eq!(first_key(" AA==, dHdv,b25l"), Some(b"two".to_vec()));
        assert_eq!(first_key("AA=="), None);
        assert_eq!(first_key(""), None);
        assert!(Sealer::from_base64_keys("!").is_err());
    }

    #[test]
    fn open_cases() {
        let contents = Contents {
            journal: "ops/tasks/logs/name=acmeCo%2Ftask".to_string(),
            overlay: serde_json::json!({"fields": {"document": {"id": 1}}}),
        };
        let (current, prior, other) = (b"current".as_slice(), b"prior".as_slice(), b"other");
        let sealer = Sealer {
            auth_key: prior.to_vec(),
        };
        let sealed = sealer.seal(&contents).unwrap();

        // Any provided key may open an overlay, and nonces are not reused.
        assert_eq!(open([current, prior], &sealed).unwrap(), contents);
        assert_ne!(sealer.seal(&contents).unwrap(), sealed);

        let flip = |index: usize| {
            let engine = &base64::engine::general_purpose::STANDARD;
            let mut raw = engine.decode(&sealed).unwrap();
            raw[index] ^= 0x80;
            engine.encode(raw)
        };
        let errors: Vec<String> = [
            open([current, other], &sealed),
            open([prior], &flip(0)),
            open([prior], &flip(1)),
            open([prior], &flip(20)),
            open([prior], &sealed[..8]),
            open([prior], ""),
            open([prior], "not base64!"),
        ]
        .into_iter()
        .map(|result| result.unwrap_err().to_string())
        .collect();

        insta::assert_debug_snapshot!(errors, @r#"
        [
            "no key decrypts this overlay",
            "overlay has unknown version 129",
            "no key decrypts this overlay",
            "no key decrypts this overlay",
            "overlay is truncated",
            "overlay is empty",
            "overlay is not base64",
        ]
        "#);
    }
}
