//! Snapshot and restore of the work root, as gzipped tarballs of GNU tar.

use crate::{Config, TMP_DIR, init, proto};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

// Maximum bytes of one SnapshotResponse.
const CHUNK_SIZE: usize = 1 << 20;
// Bytes of tar's stderr kept for an error.
const STDERR_TAIL: usize = 4096;

type Sender = tokio::sync::mpsc::Sender<Result<proto::SnapshotResponse, tonic::Status>>;
type Receiver = tokio::sync::mpsc::Receiver<Result<proto::SnapshotResponse, tonic::Status>>;

/// Start a snapshot of the work root, returning a channel of its chunks.
/// A failure of tar is the final item of the channel.
pub(crate) fn snapshot(config: &Config) -> Result<Receiver, tonic::Status> {
    let mut cmd = std::process::Command::new("tar");
    cmd.arg("--create")
        .arg("--gzip")
        .arg("--file=-")
        .arg(format!("--directory={}", config.work_root.display()))
        .arg(format!("--exclude=./{TMP_DIR}"))
        // Commands may remove files while tar reads the tree, such as
        // the background processes of commands which have exited.
        .arg("--ignore-failed-read")
        .arg("--warning=no-file-changed")
        .arg("--warning=no-file-removed")
        .arg(".")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());

    let mut child = init::spawn(&mut cmd)
        .map_err(|err| tonic::Status::internal(format!("failed to spawn tar: {err}")))?;

    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tokio::spawn(async move {
        let stdout = child.stdout.take().expect("stdout is piped");
        let stderr = child.stderr.take().expect("stderr is piped");

        let (sent, stderr) = tokio::join!(send_chunks(stdout, &tx), read_tail(stderr));
        if !sent {
            return; // The client hung up. Dropping `child` kills tar.
        }

        // Exit status 1 means a file changed as it was read, which is expected
        // of a live tree.
        match child.wait().await {
            Ok(status) if matches!(status.code(), Some(0 | 1)) => {}
            Ok(status) => {
                _ = tx
                    .send(Err(tonic::Status::internal(format!(
                        "tar failed ({status}): {stderr}"
                    ))))
                    .await
            }
            Err(err) => {
                _ = tx
                    .send(Err(tonic::Status::internal(format!(
                        "failed to wait for tar: {err}"
                    ))))
                    .await
            }
        }
    });

    Ok(rx)
}

// Send chunks of `stdout` until it closes, returning false if the client hung up.
async fn send_chunks(mut stdout: async_process::ChildOutput, tx: &Sender) -> bool {
    loop {
        let mut chunk = bytes::BytesMut::with_capacity(CHUNK_SIZE);

        while chunk.len() < CHUNK_SIZE {
            match stdout.read_buf(&mut chunk).await {
                Ok(0) => break,
                Ok(_) => {}
                Err(err) => {
                    _ = tx
                        .send(Err(tonic::Status::internal(format!(
                            "failed to read tar output: {err}"
                        ))))
                        .await;
                    return false;
                }
            }
        }
        if chunk.is_empty() {
            return true;
        }
        let done = chunk.len() < CHUNK_SIZE;

        if tx
            .send(Ok(proto::SnapshotResponse {
                data: chunk.freeze(),
                ..Default::default()
            }))
            .await
            .is_err()
        {
            return false;
        }
        if done {
            return true;
        }
    }
}

/// Extract the gzipped tarball of `requests` into the work root.
/// Requests without any data restore nothing.
pub(crate) async fn restore(
    config: &Config,
    mut requests: tonic::Streaming<proto::RestoreRequest>,
) -> Result<(), tonic::Status> {
    let first = loop {
        match requests.message().await? {
            Some(request) if request.data.is_empty() => continue,
            Some(request) => break request.data,
            None => return Ok(()),
        }
    };

    let mut cmd = std::process::Command::new("tar");
    // The work root may be a mount owned by another user, whose metadata
    // tar can't restore. `--no-overwrite-dir` leaves it, and every other
    // directory which already exists, as it is. `--preserve-permissions`
    // restores modes as they were, without applying the umask.
    cmd.arg("--extract")
        .arg("--gzip")
        .arg("--preserve-permissions")
        .arg("--no-overwrite-dir")
        .arg("--file=-")
        .arg(format!("--directory={}", config.work_root.display()))
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped());

    let mut child = init::spawn(&mut cmd)
        .map_err(|err| tonic::Status::internal(format!("failed to spawn tar: {err}")))?;
    let stdin = child.stdin.take().expect("stdin is piped");
    let stderr = child.stderr.take().expect("stderr is piped");

    let (fed, stderr) = tokio::join!(feed_tar(stdin, first, &mut requests), read_tail(stderr));
    () = fed?; // On error, dropping `child` kills tar.

    match child.wait().await {
        Ok(status) if status.success() => Ok(()),
        Ok(status) => Err(tonic::Status::internal(format!(
            "tar failed ({status}): {stderr}"
        ))),
        Err(err) => Err(tonic::Status::internal(format!(
            "failed to wait for tar: {err}"
        ))),
    }
}

// Write `first` and the data of later `requests` to tar's `stdin`.
async fn feed_tar(
    mut stdin: async_process::ChildStdin,
    mut data: bytes::Bytes,
    requests: &mut tonic::Streaming<proto::RestoreRequest>,
) -> Result<(), tonic::Status> {
    loop {
        if let Err(err) = stdin.write_all(&data).await {
            // tar exited early. Its exit status says why.
            tracing::debug!(?err, "failed to write tar input");
            return Ok(());
        }
        data = loop {
            match requests.message().await? {
                Some(request) if request.data.is_empty() => continue,
                Some(request) => break request.data,
                None => return Ok(()), // Dropping `stdin` closes it.
            }
        };
    }
}

// Read `stderr` until it closes, returning its last STDERR_TAIL bytes.
async fn read_tail(mut stderr: async_process::ChildOutput) -> String {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];

    loop {
        match stderr.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
        if buf.len() > 2 * STDERR_TAIL {
            buf.drain(..buf.len() - STDERR_TAIL);
        }
    }
    let start = buf.len().saturating_sub(STDERR_TAIL);
    String::from_utf8_lossy(&buf[start..]).trim().to_string()
}
