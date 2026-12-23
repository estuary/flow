//! CA bundle of an image connector in a local plane.
//!
//! Agent sandboxes and corporate networks intercept TLS with a CA which they
//! publish through `SSL_CERT_FILE`. A connector has its image's CAs and not
//! that one, so it's given a bundle through its connector mount.
//!
//! The variables which name a bundle generally replace the CAs a client would
//! otherwise trust, and the host's file may hold only a private CA: that of an
//! intercepting proxy, or of a local stack. The bundle adds public roots, so
//! that connections which aren't intercepted still verify.

use anyhow::Context;
use base64::Engine;
use std::path::Path;

/// Name of the bundle within the connector mount.
pub(crate) const FILE_NAME: &str = "ca-bundle.crt";

/// Variables through which TLS libraries locate a CA bundle.
const VARS: &[&str] = &[
    "SSL_CERT_FILE",
    "REQUESTS_CA_BUNDLE",
    "NODE_EXTRA_CA_CERTS",
    "PIP_CERT",
];

/// Write the bundle into the connector `mount` if this process has an
/// `SSL_CERT_FILE`, and return whether it does.
pub(crate) fn write(mount: &Path) -> anyhow::Result<bool> {
    let Some(host_file) = std::env::var_os("SSL_CERT_FILE").filter(|path| !path.is_empty()) else {
        return Ok(false);
    };
    let host_pem = std::fs::read(&host_file)
        .with_context(|| format!("reading SSL_CERT_FILE {host_file:?}"))?;

    let path = mount.join(FILE_NAME);
    std::fs::write(&path, build(host_pem)).context("writing the connector's CA bundle")?;
    crate::protocol::set_mount_mode(&path, 0o444)?;

    Ok(true)
}

/// Environment of a connector which sees the bundle at `path`.
pub(crate) fn env(path: &str) -> impl Iterator<Item = (String, String)> {
    VARS.iter()
        .map(move |var| (var.to_string(), path.to_string()))
}

/// Append Mozilla's public roots to the PEM certificates of the host.
fn build(host_pem: Vec<u8>) -> Vec<u8> {
    let mut bundle = host_pem;

    for root in webpki_root_certs::TLS_SERVER_ROOT_CERTS {
        let encoded = base64::engine::general_purpose::STANDARD.encode(root);

        // The host's file may not end in a newline.
        bundle.extend_from_slice(b"\n-----BEGIN CERTIFICATE-----\n");
        for line in encoded.as_bytes().chunks(64) {
            bundle.extend_from_slice(line);
            bundle.push(b'\n');
        }
        bundle.extend_from_slice(b"-----END CERTIFICATE-----\n");
    }
    bundle
}

#[cfg(test)]
mod test {
    use rustls::pki_types::{CertificateDer, pem::PemObject};

    #[test]
    fn bundle_is_the_host_file_and_public_roots() {
        let host = "-----BEGIN CERTIFICATE-----\nAAEC\n-----END CERTIFICATE-----";
        let bundle = super::build(host.as_bytes().to_vec());

        let certs: Vec<CertificateDer> = CertificateDer::pem_slice_iter(&bundle)
            .collect::<Result<_, _>>()
            .unwrap();

        assert_eq!(certs[0].as_ref(), [0, 1, 2]);
        assert_eq!(&certs[1..], webpki_root_certs::TLS_SERVER_ROOT_CERTS);
    }
}
