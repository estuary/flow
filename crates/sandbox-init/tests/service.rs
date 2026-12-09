use proto_flow::sandbox as proto;
use proto_grpc::sandbox::sandbox_client::SandboxClient;
use std::time::Duration;

type Client = SandboxClient<tonic::transport::Channel>;

struct Server {
    dir: tempfile::TempDir,
    client: Client,
    _shutdown: tokio::sync::oneshot::Sender<()>,
}

impl Server {
    async fn start(config: impl FnOnce(&mut sandbox_init::Config)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("init.sock");
        std::fs::create_dir(dir.path().join("work")).unwrap();

        let mut cfg = sandbox_init::Config {
            work_root: dir.path().join("work"),
            kill_grace: Duration::from_millis(500),
            drain_timeout: Duration::from_millis(300),
            tmp_root: dir.path().to_path_buf(),
            // Tests which don't set it see no heartbeats.
            heartbeat_interval: Duration::from_secs(3600),
            usage_log_interval: Duration::from_secs(3600),
        };
        config(&mut cfg);

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(sandbox_init::serve(
            cfg,
            sandbox_init::Listen::Unix(socket.clone()),
            async move {
                _ = shutdown_rx.await;
            },
        ));
        while !socket.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let channel = proto_grpc::dial_channel(&format!("unix://{}", socket.display())).unwrap();

        Self {
            dir,
            client: SandboxClient::new(channel),
            _shutdown: shutdown_tx,
        }
    }

    async fn armed() -> Self {
        let mut server = Self::start(|_| {}).await;
        server.restore(Vec::new()).await.unwrap();
        server
    }

    fn work(&self) -> std::path::PathBuf {
        self.dir.path().join("work")
    }

    async fn restore(&mut self, chunks: Vec<bytes::Bytes>) -> Result<(), String> {
        let requests = futures::stream::iter(
            chunks
                .into_iter()
                .map(|data| proto::RestoreRequest { data }),
        );
        self.client
            .restore(requests)
            .await
            .map(|_| ())
            .map_err(status_str)
    }

    /// Returns whether the snapshot was `busy`, and its chunks.
    async fn snapshot(
        &mut self,
        if_idle_for_ms: Option<u64>,
    ) -> Result<(bool, Vec<bytes::Bytes>), String> {
        let mut responses = self
            .client
            .snapshot(proto::SnapshotRequest { if_idle_for_ms })
            .await
            .map_err(status_str)?
            .into_inner();

        let first = responses
            .message()
            .await
            .map_err(status_str)?
            .expect("a Snapshot sends a first response");
        assert!(first.data.is_empty());

        let mut chunks = Vec::new();
        while let Some(response) = responses.message().await.map_err(status_str)? {
            chunks.push(response.data);
        }
        Ok((first.busy, chunks))
    }

    // Run a command with `stdin` and a half-close, and collect its outcome.
    async fn exec(&mut self, start: proto::exec_request::Start, stdin: &[&str]) -> Outcome {
        let requests: Vec<_> = std::iter::once(proto::ExecRequest {
            start: Some(start),
            ..Default::default()
        })
        .chain(stdin.iter().map(|s| proto::ExecRequest {
            stdin: bytes::Bytes::copy_from_slice(s.as_bytes()),
            ..Default::default()
        }))
        .collect();

        match self.client.exec(futures::stream::iter(requests)).await {
            Ok(responses) => collect(responses.into_inner()).await,
            Err(status) => Outcome {
                error: Some(status_str(status)),
                ..Default::default()
            },
        }
    }
}

#[derive(Debug, Default)]
struct Outcome {
    stdout: String,
    stderr: String,
    exit: Option<proto::exec_response::Exit>,
    error: Option<String>,
}

async fn collect(mut responses: tonic::Streaming<proto::ExecResponse>) -> Outcome {
    let mut outcome = Outcome::default();
    loop {
        match responses.message().await {
            Ok(Some(response)) => {
                outcome.stdout += &String::from_utf8_lossy(&response.stdout);
                outcome.stderr += &String::from_utf8_lossy(&response.stderr);
                if response.exit.is_some() {
                    outcome.exit = response.exit;
                }
            }
            Ok(None) => return outcome,
            Err(status) => {
                outcome.error = Some(status_str(status));
                return outcome;
            }
        }
    }
}

fn status_str(status: tonic::Status) -> String {
    format!("{:?}: {}", status.code(), status.message())
}

fn start(workspace: &str, command: &str) -> proto::exec_request::Start {
    proto::exec_request::Start {
        workspace: workspace.to_string(),
        command: command.to_string(),
        ..Default::default()
    }
}

#[tokio::test]
async fn test_exec() {
    let mut server = Server::armed().await;
    let root = server.work().display().to_string();
    let mut outcomes = Vec::new();

    outcomes.push(
        server
            .exec(
                start("ws", "echo out; echo err >&2; echo more out; exit 3"),
                &[],
            )
            .await,
    );
    outcomes.push(
        server
            .exec(
                start("ws", "cat; echo ' (after eof)'"),
                &["hello ", "world"],
            )
            .await,
    );
    outcomes.push(
        server
            .exec(
                proto::exec_request::Start {
                    env: [("GREETING".to_string(), "hello there".to_string())].into(),
                    ..start(
                        "my-ws_1",
                        r#"printf '%s|%s|%s\n' "$GREETING" "$HOME" "$PWD""#,
                    )
                },
                &[],
            )
            .await,
    );
    outcomes.push(server.exec(start("ws", "kill -KILL $$"), &[]).await);
    outcomes.push(server.exec(start("../escape", "true"), &[]).await);
    outcomes.push(
        server
            .exec(
                proto::exec_request::Start {
                    max_output_bytes: sandbox_init::MAX_OUTPUT_BYTES + 1,
                    ..start("ws", "true")
                },
                &[],
            )
            .await,
    );

    // A second Start.
    let requests = futures::stream::iter([
        proto::ExecRequest {
            start: Some(start("ws", "sleep 30")),
            ..Default::default()
        },
        proto::ExecRequest {
            start: Some(start("ws", "true")),
            ..Default::default()
        },
    ]);
    let responses = server.client.exec(requests).await.unwrap().into_inner();
    outcomes.push(collect(responses).await);

    for outcome in outcomes.iter_mut() {
        outcome.stdout = outcome.stdout.replace(&root, "<root>");
    }
    insta::assert_debug_snapshot!(outcomes, @r#"
    [
        Outcome {
            stdout: "out\nmore out\n",
            stderr: "err\n",
            exit: Some(
                Exit {
                    code: Some(
                        3,
                    ),
                    signal: None,
                    stdout_dropped: 0,
                    stderr_dropped: 0,
                },
            ),
            error: None,
        },
        Outcome {
            stdout: "hello world (after eof)\n",
            stderr: "",
            exit: Some(
                Exit {
                    code: Some(
                        0,
                    ),
                    signal: None,
                    stdout_dropped: 0,
                    stderr_dropped: 0,
                },
            ),
            error: None,
        },
        Outcome {
            stdout: "hello there|<root>/my-ws_1|<root>/my-ws_1\n",
            stderr: "",
            exit: Some(
                Exit {
                    code: Some(
                        0,
                    ),
                    signal: None,
                    stdout_dropped: 0,
                    stderr_dropped: 0,
                },
            ),
            error: None,
        },
        Outcome {
            stdout: "",
            stderr: "",
            exit: Some(
                Exit {
                    code: None,
                    signal: Some(
                        9,
                    ),
                    stdout_dropped: 0,
                    stderr_dropped: 0,
                },
            ),
            error: None,
        },
        Outcome {
            stdout: "",
            stderr: "",
            exit: None,
            error: Some(
                "InvalidArgument: invalid workspace name \"../escape\": must match ^[a-z0-9][a-z0-9_-]{0,62}$",
            ),
        },
        Outcome {
            stdout: "",
            stderr: "",
            exit: None,
            error: Some(
                "InvalidArgument: max_output_bytes 2097153 exceeds the maximum of 2097152",
            ),
        },
        Outcome {
            stdout: "",
            stderr: "",
            exit: None,
            error: Some(
                "InvalidArgument: Start may be sent only once",
            ),
        },
    ]
    "#);
}

#[tokio::test]
async fn test_unarmed_and_restore_once() {
    let mut server = Server::start(|_| {}).await;

    let exec = server.exec(start("ws", "true"), &[]).await;
    let snapshot = server.snapshot(None).await;
    let restore = server.restore(Vec::new()).await;
    let restore_again = server.restore(Vec::new()).await;

    insta::assert_debug_snapshot!((exec.error, snapshot, restore, restore_again), @r#"
    (
        Some(
            "FailedPrecondition: sandbox-init is not armed: Restore has not completed",
        ),
        Err(
            "FailedPrecondition: sandbox-init is not armed: Restore has not completed",
        ),
        Ok(
            (),
        ),
        Err(
            "AlreadyExists: Restore was already called on this sandbox-init",
        ),
    )
    "#);
}

#[tokio::test]
async fn test_failed_restore() {
    let mut server = Server::start(|_| {}).await;

    let restore = server
        .restore(vec![bytes::Bytes::from_static(b"not a tarball")])
        .await
        .map_err(|err| err.lines().next().unwrap().to_string());
    let exec = server.exec(start("ws", "true"), &[]).await;
    let restore_again = server.restore(Vec::new()).await;

    insta::assert_debug_snapshot!((restore, exec.error, restore_again), @r#"
    (
        Err(
            "Internal: tar failed (exit status: 2): gzip: stdin: not in gzip format",
        ),
        Some(
            "FailedPrecondition: sandbox-init is not armed: Restore failed",
        ),
        Err(
            "AlreadyExists: Restore was already called on this sandbox-init",
        ),
    )
    "#);
}

#[tokio::test]
async fn test_snapshot_and_restore() {
    let mut first = Server::armed().await;

    let outcome = first
        .exec(
            start(
                "ws",
                "mkdir -p sub && echo one > sub/file && echo two > top",
            ),
            &[],
        )
        .await;
    assert_eq!(outcome.exit.unwrap().code, Some(0));

    // The sandbox hasn't been idle for an hour, so this neither snapshots nor fences.
    let busy = first.snapshot(Some(3_600_000)).await;
    let still_runs = first.exec(start("ws", "echo still runs"), &[]).await;

    let (_, chunks) = first.snapshot(Some(0)).await.unwrap();
    let fenced = first.exec(start("ws", "true"), &[]).await;
    let again = first
        .snapshot(None)
        .await
        .map(|(_, chunks)| !chunks.is_empty());

    // Restore in small chunks, to exercise their reassembly.
    let mut second = Server::start(|_| {}).await;
    let tarball: Vec<u8> = chunks.concat();
    let restored = second
        .restore(
            tarball
                .chunks(100)
                .map(bytes::Bytes::copy_from_slice)
                .collect(),
        )
        .await;
    let listing = second
        .exec(
            start(
                "other",
                "cd .. && find . -type f | sort && cat ws/sub/file ws/top",
            ),
            &[],
        )
        .await;

    insta::assert_debug_snapshot!(
        (busy, still_runs.stdout, fenced.error, again, restored, listing),
        @r#"
    (
        Ok(
            (
                true,
                [],
            ),
        ),
        "still runs\n",
        Some(
            "Unavailable: sandbox is stopping",
        ),
        Ok(
            true,
        ),
        Ok(
            (),
        ),
        Outcome {
            stdout: "./ws/sub/file\n./ws/top\none\ntwo\n",
            stderr: "",
            exit: Some(
                Exit {
                    code: Some(
                        0,
                    ),
                    signal: None,
                    stdout_dropped: 0,
                    stderr_dropped: 0,
                },
            ),
            error: None,
        },
    )
    "#
    );
}

#[tokio::test]
async fn test_hang_up_kills_command_which_ignores_sigterm() {
    let mut server = Server::armed().await;

    let (tx, rx) = tokio::sync::mpsc::channel(1);
    tx.send(proto::ExecRequest {
        // SIG_IGN is inherited, so the `sleep` children ignore SIGTERM as well.
        start: Some(start(
            "ws",
            "trap '' TERM; echo $$; while :; do sleep 0.05; done",
        )),
        ..Default::default()
    })
    .await
    .unwrap();

    let mut responses = server
        .client
        .exec(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    let first = responses.message().await.unwrap().unwrap();
    let pid: i32 = String::from_utf8_lossy(&first.stdout)
        .trim()
        .parse()
        .unwrap();

    let hung_up = std::time::Instant::now();
    drop((responses, tx));

    assert_gone(pid).await;
    assert!(hung_up.elapsed() >= Duration::from_millis(500)); // The kill grace.
}

#[tokio::test]
async fn test_background_processes_survive_exit() {
    let mut server = Server::armed().await;

    // A background process which holds stdout open delays Exit only by the
    // drain timeout, and keeps running.
    let started = std::time::Instant::now();
    let held = server.exec(start("ws", "sleep 30 & echo $!"), &[]).await;
    let elapsed = started.elapsed();
    assert!(elapsed >= Duration::from_millis(300) && elapsed < Duration::from_secs(5));

    let pid: i32 = held.stdout.trim().parse().unwrap();
    assert!(is_alive(pid));
    unsafe { libc::kill(pid, libc::SIGKILL) };

    // A detached background process finishes its work after the command exits.
    let detached = server
        .exec(
            start(
                "ws",
                "nohup sh -c 'sleep 0.3; echo done > bg.txt' >/dev/null 2>&1 & echo started",
            ),
            &[],
        )
        .await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    let checked = server.exec(start("ws", "cat bg.txt"), &[]).await;

    insta::assert_debug_snapshot!((detached, checked), @r#"
    (
        Outcome {
            stdout: "started\n",
            stderr: "",
            exit: Some(
                Exit {
                    code: Some(
                        0,
                    ),
                    signal: None,
                    stdout_dropped: 0,
                    stderr_dropped: 0,
                },
            ),
            error: None,
        },
        Outcome {
            stdout: "done\n",
            stderr: "",
            exit: Some(
                Exit {
                    code: Some(
                        0,
                    ),
                    signal: None,
                    stdout_dropped: 0,
                    stderr_dropped: 0,
                },
            ),
            error: None,
        },
    )
    "#);
}

#[tokio::test]
async fn test_output_limit() {
    let mut server = Server::armed().await;

    let outcome = server
        .exec(
            proto::exec_request::Start {
                max_output_bytes: 20,
                ..start("ws", "seq 1 100000; echo short >&2")
            },
            &[],
        )
        .await;

    insta::assert_debug_snapshot!(outcome, @r#"
    Outcome {
        stdout: "1\n2\n3\n4\n5\n99\n100000\n",
        stderr: "short\n",
        exit: Some(
            Exit {
                code: Some(
                    0,
                ),
                signal: None,
                stdout_dropped: 588875,
                stderr_dropped: 0,
            },
        ),
        error: None,
    }
    "#);
}

#[tokio::test]
async fn test_heartbeats() {
    let mut server = Server::start(|cfg| cfg.heartbeat_interval = Duration::from_millis(200)).await;
    server.restore(Vec::new()).await.unwrap();

    let requests = futures::stream::iter([proto::ExecRequest {
        start: Some(start("ws", "sleep 0.7; echo done")),
        ..Default::default()
    }]);
    let mut responses = server.client.exec(requests).await.unwrap().into_inner();

    let mut kinds = Vec::new();
    let mut usages = Vec::new();
    while let Some(response) = responses.message().await.unwrap() {
        if let Some(usage) = response.usage {
            kinds.push("heartbeat");
            usages.push(usage);
        } else if response.exit.is_some() {
            kinds.push("exit");
        } else {
            kinds.push("output");
        }
    }

    // A quiet command still gets heartbeats, and none follows its Exit.
    let heartbeats = kinds.iter().filter(|kind| **kind == "heartbeat").count();
    assert!(heartbeats >= 2, "{kinds:?}");
    assert_eq!(kinds[heartbeats..], ["output", "exit"], "{kinds:?}");

    for usage in usages {
        assert!(usage.memory_used_bytes > 0, "{usage:?}");
        assert!(
            usage.memory_used_bytes <= usage.memory_peak_bytes,
            "{usage:?}"
        );
        assert!(
            usage.memory_peak_bytes <= usage.memory_limit_bytes,
            "{usage:?}"
        );
        for volume in [usage.work.unwrap(), usage.tmp.unwrap()] {
            assert!(volume.size_bytes > 0, "{volume:?}");
            assert!(volume.used_bytes <= volume.size_bytes, "{volume:?}");
        }
    }
}

fn is_alive(pid: i32) -> bool {
    // A zombie still exists, but has exited.
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(stat) => !stat
            .rsplit_once(')')
            .unwrap()
            .1
            .trim_start()
            .starts_with('Z'),
        Err(_) => false,
    }
}

async fn assert_gone(pid: i32) {
    for _ in 0..500 {
        if !is_alive(pid) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("process {pid} is still running");
}
