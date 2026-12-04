//! Integration tests of the Docker provider and the sandbox-init of its
//! containers, against the local Docker daemon. They need the
//! `flow-sandbox:local` image (`mise run local:sandbox-image`) and a debug
//! build of flowctl (`cargo build -p flowctl`), so they're ignored by default.
//! Run them with:
//!
//!   mise exec -- cargo nextest run -p control-plane-api --test sandbox_docker --run-ignored only

use control_plane_api::sandboxes::docker::{Docker, Mount};
use control_plane_api::sandboxes::provider::{Client, Provider, State};
use proto_flow::sandbox as proto;

/// Removes the test's container when dropped, including on a panic.
struct Cleanup {
    handle: String,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        let status = std::process::Command::new("docker")
            .args(["rm", "--force", &self.handle])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("docker rm");
        // Not a panic: this may run while unwinding from one.
        if !status.success() {
            eprintln!("failed to remove test container {}", self.handle);
        }
    }
}

/// Returns a provider whose sockets are under `sockets`, a unique container
/// handle, and its cleanup guard.
fn setup(sockets: &std::path::Path) -> (Docker, Cleanup, String) {
    let handle = format!("sbx-test-{:08x}", rand::random::<u32>());

    // Test binaries are built into `<target>/debug/deps/`.
    let exe = std::env::current_exe().unwrap();
    let bin = exe.parent().unwrap().parent().unwrap();
    assert!(
        bin.join("flowctl").is_file(),
        "{} is missing: run `cargo build -p flowctl`",
        bin.join("flowctl").display()
    );

    let docker = Docker {
        mounts: vec![Mount {
            host: bin.to_path_buf(),
            container: "/opt/estuary/bin".to_string(),
        }],
        sockets: Some(sockets.to_path_buf()),
        env: [(
            "FLOW_AGENT_URL".to_string(),
            "http://agent.test/".to_string(),
        )]
        .into(),
        work_bytes: 1 << 20,
    };
    let cleanup = Cleanup {
        handle: handle.clone(),
    };
    (docker, cleanup, handle)
}

async fn up(docker: &Docker, handle: &str) -> (State, Client) {
    let state = docker.start(handle).await.unwrap();
    docker.prepare(&state).await.unwrap();
    let client = docker.endpoint(&state).await.unwrap().dial().unwrap();
    (state, client)
}

async fn restore(client: &mut Client, tarball: Vec<u8>) {
    let chunks: Vec<_> = tarball
        .chunks(64 << 10)
        .map(|chunk| proto::RestoreRequest {
            data: bytes::Bytes::copy_from_slice(chunk),
        })
        .collect();
    client.restore(futures::stream::iter(chunks)).await.unwrap();
}

async fn snapshot(client: &mut Client) -> Vec<u8> {
    let mut responses = client
        .snapshot(proto::SnapshotRequest::default())
        .await
        .unwrap()
        .into_inner();
    let mut tarball = Vec::new();
    while let Some(response) = responses.message().await.unwrap() {
        tarball.extend_from_slice(&response.data);
    }
    tarball
}

/// Runs `command` in workspace `ws`, returning its stdout, stderr, and exit code.
async fn exec(client: &mut Client, command: &str) -> (String, String, Option<i32>) {
    let start = proto::ExecRequest {
        start: Some(proto::exec_request::Start {
            workspace: "ws".to_string(),
            command: command.to_string(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut responses = client
        .exec(futures::stream::iter([start]))
        .await
        .unwrap()
        .into_inner();

    let (mut stdout, mut stderr, mut code) = (String::new(), String::new(), None);
    while let Some(response) = responses.message().await.unwrap() {
        stdout += &String::from_utf8_lossy(&response.stdout);
        stderr += &String::from_utf8_lossy(&response.stderr);
        if let Some(exit) = response.exit {
            code = exit.code;
        }
    }
    (stdout, stderr, code)
}

#[tokio::test]
#[ignore = "requires Docker, the flow-sandbox:local image, and a debug flowctl build"]
async fn test_lifecycle() {
    let sockets = tempfile::tempdir().unwrap();
    let (docker, _cleanup, handle) = setup(sockets.path());
    let (state, mut client) = up(&docker, &handle).await;

    // Commands are refused until sandbox-init is armed.
    let start = proto::ExecRequest {
        start: Some(proto::exec_request::Start {
            workspace: "ws".to_string(),
            command: "true".to_string(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let unarmed = client
        .exec(futures::stream::iter([start]))
        .await
        .unwrap_err();
    assert_eq!(unarmed.code(), tonic::Code::FailedPrecondition);
    restore(&mut client, Vec::new()).await;

    // Commands run as the image's user, with sandbox-init as PID 1, and with
    // the provider's environment.
    let (stdout, _, code) = exec(
        &mut client,
        r#"id -un; tr '\0' ' ' < /proc/1/cmdline; echo; echo "$FLOW_AGENT_URL $HOME $TMPDIR""#,
    )
    .await;
    assert_eq!(code, Some(0));
    assert_eq!(
        stdout,
        "sandbox\n/opt/estuary/bin/flowctl raw sandbox-init --socket /run/sandbox/init.sock \nhttp://agent.test/ /work/ws /work/.tmp\n"
    );

    // A command can't kill or trace sandbox-init.
    let (_, _, code) = exec(&mut client, "kill -KILL 1; kill -TERM 1; true").await;
    assert_eq!(code, Some(0));
    let (stdout, _, _) = exec(&mut client, "cat /proc/1/environ 2>&1 | head -c 40").await;
    assert!(stdout.contains("Permission denied"), "{stdout}");

    // `/work` is limited in size.
    let (_, stderr, code) = exec(&mut client, "head -c 2000000 /dev/zero > big").await;
    assert_eq!(code, Some(1));
    assert!(stderr.contains("No space left on device"), "{stderr}");

    let (_, _, code) = exec(&mut client, "rm big && echo kept > notes").await;
    assert_eq!(code, Some(0));
    let tarball = snapshot(&mut client).await;

    docker.terminate(&state).await.unwrap();
    docker.terminate(&state).await.unwrap(); // Idempotent.
    assert!(!sockets.path().join(&handle).exists());

    // A new container restores the snapshot.
    let (state, mut client) = up(&docker, &handle).await;
    restore(&mut client, tarball).await;
    let (stdout, _, _) = exec(&mut client, "cat notes").await;
    assert_eq!(stdout, "kept\n");

    docker.terminate(&state).await.unwrap();
}

#[tokio::test]
#[ignore = "requires Docker, the flow-sandbox:local image, and a debug flowctl build"]
async fn test_start_replaces_container() {
    let sockets = tempfile::tempdir().unwrap();
    let (docker, _cleanup, handle) = setup(sockets.path());

    let (_, mut first) = up(&docker, &handle).await;
    restore(&mut first, Vec::new()).await;

    // A start under the same handle replaces the container, whose new
    // sandbox-init isn't armed.
    let (state, mut second) = up(&docker, &handle).await;
    let refused = second
        .snapshot(proto::SnapshotRequest::default())
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);

    docker.terminate(&state).await.unwrap();
}
