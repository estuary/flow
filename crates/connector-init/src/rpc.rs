use super::codec::{Codec, reader_to_message_stream};
use anyhow::Context;
use futures::{StreamExt, TryStreamExt};
use prost::Message;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
use tonic::Status;
use tracing::instrument::WithSubscriber;

pub fn new_command<S: AsRef<str>>(entrypoint: &[S]) -> async_process::Command {
    // Split `entrypoint` into the binary and its arguments.
    let entrypoint = entrypoint.iter().map(AsRef::as_ref).collect::<Vec<_>>();
    let (binary, args) = entrypoint.split_first().unwrap();

    let mut cmd = async_process::Command::new(binary);
    cmd.args(args);
    cmd
}

/// Adapt a synchronous `ops::Log` handler into the async handler which
/// [`spawn`] and [`bidi`] take, for callers having nothing to await.
pub fn sync_log_handler<H>(
    handler: H,
) -> impl Fn(ops::Log) -> std::future::Ready<()> + Send + Sync + 'static
where
    H: Fn(&ops::Log) + Send + Sync + 'static,
{
    move |log| {
        handler(&log);
        std::future::ready(())
    }
}

/// V1's [`spawn`], which reports the connector's exit to `tracing`.
/// Remove with V1.
pub fn bidi<In, Out, InStream, H, F>(
    connector: async_process::Command,
    codec: Codec,
    requests: InStream,
    log_handler: H,
) -> tonic::Result<impl futures::Stream<Item = tonic::Result<Out>>>
where
    In: prost::Message + serde::Serialize + 'static,
    Out: prost::Message + for<'de> serde::Deserialize<'de> + Default,
    InStream: futures::Stream<Item = tonic::Result<In>> + Send + 'static,
    H: Fn(ops::Log) -> F + Send + Sync + 'static,
    F: std::future::Future<Output = ()> + Send + 'static,
{
    spawn(connector, codec, requests, log_handler, |status| {
        if status.success() {
            tracing::debug!(%status, "connector exited");
        } else {
            tracing::error!(%status, "connector failed");
        }
        std::future::ready(())
    })
}

/// Spawn the connector process, and return its stream of responses to `requests`.
/// Its stderr logs go to `log_handler`, and its exit status to `exit_handler`.
/// The exit handler is awaited after the last response, and before the stream
/// yields its EOF or terminal status.
pub(crate) fn spawn<In, Out, InStream, L, LF, X, XF>(
    mut connector: async_process::Command,
    codec: Codec,
    requests: InStream,
    log_handler: L,
    exit_handler: X,
) -> tonic::Result<impl futures::Stream<Item = tonic::Result<Out>>>
where
    In: prost::Message + serde::Serialize + 'static,
    Out: prost::Message + for<'de> serde::Deserialize<'de> + Default,
    InStream: futures::Stream<Item = tonic::Result<In>> + Send + 'static,
    L: Fn(ops::Log) -> LF + Send + Sync + 'static,
    LF: std::future::Future<Output = ()> + Send + 'static,
    X: FnOnce(std::process::ExitStatus) -> XF + Send + 'static,
    XF: std::future::Future<Output = ()>,
{
    let args: Vec<String> = std::iter::once(connector.get_program())
        .chain(connector.get_args())
        .map(|s| s.to_string_lossy().to_string())
        .collect();

    let mut connector: async_process::Child = connector
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .with_context(|| format!("running command {args:?}"))
        .map_err(|err| map_status("could not start connector entrypoint", err))?
        .into();

    // Map connector's stdout into a stream of output messages.
    let responses = reader_to_message_stream(
        codec,
        connector.stdout.take().expect("stdout is piped"),
        32 * 1024, // Minimum buffer capacity.
    )
    .map_err(|err| map_status("failed to process connector output", err));
    // Spawn a concurrent task that services the connector and forwards to its stdin.
    let connector = tokio::spawn(
        service_connector(connector, codec, requests, log_handler).with_current_subscriber(),
    );
    // Ensure `connector` is aborted (and the process killed) if our response stream is dropped.
    let connector = AutoAbortHandle(connector);
    // Map to a Stream that awaits `connector`, reports its exit, and returns
    // EOF or its error. It's polled only after `responses`, so the exit is
    // reported after every response.
    let connector = futures::stream::try_unfold(
        (connector, Some(exit_handler)),
        |(connector, exit_handler)| async move {
            let (status, mut last_log) = connector.await.expect("service_connector finishes")?;
            (exit_handler.expect("polled once"))(status).await;

            if status.success() {
                return Ok(None);
            }
            // Bound before the Log reaches the wire: this Status is the sole
            // carrier of the connector's terminal error, and an oversized
            // trailer destroys it outright. See MAX_TERMINAL_LOG_LEN.
            bound_log(&mut last_log);

            let mut status = Status::unknown(&last_log.message);
            status.metadata_mut().insert_bin(
                "last-log-bin",
                tonic::metadata::MetadataValue::from_bytes(&last_log.encode_to_vec()),
            );
            Err(status)
        },
    );
    // Chain `responses` with the final success (empty) or error Status of `connector`.
    Ok(responses.chain(connector))
}

/// [`spawn`] the connector process for exactly one response to one `request`.
pub(crate) async fn spawn_unary<In, Out, L, LF, X, XF>(
    connector: async_process::Command,
    codec: Codec,
    request: In,
    log_handler: L,
    exit_handler: X,
) -> tonic::Result<Out>
where
    In: prost::Message + serde::Serialize + 'static,
    Out: prost::Message + for<'de> serde::Deserialize<'de> + Default + Unpin,
    L: Fn(ops::Log) -> LF + Send + Sync + 'static,
    LF: std::future::Future<Output = ()> + Send + 'static,
    X: FnOnce(std::process::ExitStatus) -> XF + Send + 'static,
    XF: std::future::Future<Output = ()>,
{
    let requests = futures::stream::once(async { Ok(request) });
    let responses = spawn(connector, codec, requests, log_handler, exit_handler)?;
    let mut responses: Vec<Out> = responses.try_collect().await?;

    let response = responses.pop();
    match (response, responses.is_empty()) {
        (Some(response), true) => Ok(response),
        (Some(_), false) => Err(Status::internal("connector sent more than one response")),
        (None, _) => Err(Status::internal(
            "connector closed its output without a response",
        )),
    }
}

/// Service connector by jointly waiting for it to exit, and for its stderr to complete.
/// While waiting, also read from `stream` and forward to the connector's stdin.
///
/// Note that the connector _should_ but is not *obligated* to consume its stdin.
/// As such, an I/O error (e.x. a broken pipe) or unconsumed stream remainder
/// is logged but is not considered an error.
async fn service_connector<M, S, H, F>(
    mut connector: async_process::Child,
    codec: Codec,
    stream: S,
    log_handler: H,
) -> tonic::Result<(std::process::ExitStatus, ops::Log)>
where
    M: prost::Message + serde::Serialize + 'static,
    S: futures::Stream<Item = tonic::Result<M>>,
    H: Fn(ops::Log) -> F + Send + Sync + 'static,
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let mut stdin = connector.stdin.take().expect("connector stdin is a pipe");
    let stderr = connector.stderr.take().expect("connector stderr is a pipe");

    // Task which processes decoded logs from the connector's stderr, forwarding to
    // our `log_handler` and, when stderr closes, resolving to a final Log. It runs
    // apart from our stdin writes below: a connector blocked writing its stderr
    // may stop reading its stdin, and a blocked stdin write must not stop stderr
    // from draining.
    let last_log = AutoAbortHandle(tokio::spawn(
        process_logs(stderr, log_handler, std::time::SystemTime::now).with_current_subscriber(),
    ));

    // Future which awaits the connector's exit and stderr result, and returns
    // its exit status and final log.
    let exit = async {
        let (wait, last_log) = futures::join!(connector.wait(), last_log);
        let status = wait.map_err(|err| map_status("failed to wait for connector", err))?;
        let last_log =
            last_log.map_err(|err| map_status("failed to process connector logs", err))?;
        Ok((status, last_log))
    };

    tokio::pin!(exit, stream);
    let mut buffer = Vec::new();

    loop {
        let message: Option<tonic::Result<M>> = tokio::select! {
            biased;

            // Should we exit?
            exit = &mut exit => {
                tracing::debug!("connector exited with unconsumed input stream remainder");
                return exit;
            }

            // Proxy a next, ready message?
            message = stream.next(), if buffer.len() < 1<<15 => message,

            // No message is ready. Should we flush?
            _ = async {}, if !buffer.is_empty() => {
                write_stdin(&mut stdin, &buffer).await;
                buffer.clear();
                continue;
            }
        };

        let Some(Ok(message)) = message else {
            write_stdin(&mut stdin, &buffer).await;
            if let Some(Err(error)) = message {
                tracing::error!(%error, "failed to read next runtime request");
            }
            std::mem::drop(stdin); // Forward EOF to connector.
            return exit.await;
        };

        codec.encode(&message, &mut buffer);
    }
}

/// Write `buffer` to the connector's stdin, logging but not returning an I/O error.
///
/// A broken pipe means the connector has exited or is not reading its stdin, which the
/// protocol allows and which is routine when a connector fails: the write fails *because*
/// the connector is already gone. Logging it at `warn` puts pure downstream noise beside
/// the causal error, so it's logged at `debug`. Any other error is unexpected and remains
/// a `warn`.
async fn write_stdin(stdin: &mut async_process::ChildStdin, buffer: &[u8]) {
    let Err(error) = stdin.write_all(buffer).await else {
        return;
    };
    if error.kind() == std::io::ErrorKind::BrokenPipe {
        tracing::debug!(%error, "connector is not reading its stdin");
    } else {
        tracing::warn!(%error, "i/o error writing to connector stdin");
    }
}

/// Decode ops::Logs from the AsyncRead, passing each to the given handler,
/// and also accumulate up to `ring_capacity` of final stderr output
/// which is returned upon the first clean EOF or other error of the reader.
///
/// The handler is awaited, so a handler which forwards onto a bounded channel
/// back-pressures the connector on its own stderr rather than buffering it.
async fn process_logs<R, H, F, T>(reader: R, handler: H, timesource: T) -> ops::Log
where
    R: tokio::io::AsyncRead + Unpin,
    H: Fn(ops::Log) -> F,
    F: std::future::Future<Output = ()>,
    T: Fn() -> std::time::SystemTime,
{
    let mut reader = tokio::io::BufReader::new(reader);
    let mut line = String::new();
    let decoder = ops::decode::Decoder::new(timesource);
    let mut last_log = ops::Log {
        level: ops::LogLevel::Warn as i32,
        message: "connector exited with no log output".to_string(),
        ..Default::default()
    };

    loop {
        line.clear();

        match reader.read_line(&mut line).await {
            Err(error) => {
                tracing::error!(%error, "failed to read from connector stderr");
                break;
            }
            Ok(0) => break, // Clean EOF.
            Ok(_) => (),
        }

        // Extract the next log line, passing a look-ahead buffer that allows
        // multiple unstructured lines to map into a single Log instance.
        let (log, consume) = decoder.line_to_log(&line, reader.buffer());
        reader.consume(consume);

        // The handler takes ownership, but clone as a potential final log.
        // TODO(johnny): double-buffer the parsed line to avoid this clone.
        last_log = log.clone();
        handler(log).await;
    }
    last_log
}

fn map_status<E: Into<anyhow::Error>>(message: &'static str, err: E) -> Status {
    Status::internal(format!("{:#}", anyhow::anyhow!(err).context(message)))
}

/// Maximum byte length of the connector's final log message, which is sent
/// both as the terminal Status message and (encoded) as its `last-log-bin`
/// metadata.
///
/// A gRPC status rides entirely in an HTTP/2 trailer. hyper pins
/// `SETTINGS_MAX_HEADER_LIST_SIZE` to 16 KiB, which gives `h2` a budget of five
/// CONTINUATION frames; a trailer that needs more trips `too_many_continuations`,
/// and h2 answers with a *connection*-level GOAWAY(ENHANCE_YOUR_CALM). Every
/// stream on the connection then fails with an opaque
/// `ResourceExhausted: h2 protocol error` — and the connector's real error,
/// which is the whole point of this Status, is lost in transit.
///
/// So the trailer must fit a single 16 KiB frame. The message rides in
/// percent-encoded `grpc-message` (up to 3x) and again in base64
/// `last-log-bin` (4/3x, plus the Log's other fields), so the worst case is
/// ~4.4x this bound: 1.5 KiB raw stays under 7 KiB encoded, with room to spare
/// for the Log's shard, timestamp, and remaining fields.
///
/// `runtime-next` bounds the statuses *it* formats for the same reason; see
/// `runtime_next::MAX_STATUS_MESSAGE_LEN`.
///
/// It's also 512 under Gazette's `MAX_ETCD_ERR_LEN` (2,048 characters). The
/// runtime adds context to the front of this message. Gazette then cuts the
/// result to 2,048 characters and stores it in etcd, where the UI reads it.
/// The 512 leaves room for that context, so the end of the message survives.
const MAX_TERMINAL_LOG_LEN: usize = 1536;

/// Bytes at the end of a too-long terminal log that [`bound_log`] keeps.
/// It fits an exception line and its message.
const TERMINAL_LOG_TAIL_LEN: usize = 768;

/// Truncate `log` so that it fits a single HTTP/2 frame once encoded into a
/// gRPC status trailer. See [`MAX_TERMINAL_LOG_LEN`].
fn bound_log(log: &mut ops::Log) {
    const MARKER: &str = " … [truncated] … ";

    if log.message.len() > MAX_TERMINAL_LOG_LEN {
        let head = log
            .message
            .floor_char_boundary(MAX_TERMINAL_LOG_LEN - MARKER.len() - TERMINAL_LOG_TAIL_LEN);
        let tail = log
            .message
            .ceil_char_boundary(log.message.len() - TERMINAL_LOG_TAIL_LEN);
        log.message.replace_range(head..tail, MARKER);
    }

    // Structured fields are arbitrary connector-supplied JSON and are not
    // individually meaningful enough to be worth a truncation scheme: drop
    // them wholesale if they'd push the trailer over budget.
    let fields_len: usize = log
        .fields_json_map
        .iter()
        .map(|(name, value)| name.len() + value.len())
        .sum();

    if fields_len > MAX_TERMINAL_LOG_LEN {
        log.fields_json_map.clear();
        log.fields_json_map.insert(
            "fieldsElided".to_string(),
            format!("\"{fields_len} bytes of structured fields were elided\"").into(),
        );
    }

    // Spans nest arbitrarily deep and carry no diagnostic value here.
    log.spans.clear();
}

#[cfg(test)]
mod test {
    use super::{
        Codec, MAX_TERMINAL_LOG_LEN, bidi, bound_log, new_command, process_logs, spawn_unary,
        sync_log_handler,
    };
    use futures::{StreamExt, TryStreamExt};
    use prost::Message;
    use proto_flow::flow::TestSpec;

    #[tokio::test]
    async fn test_log_processing() {
        let fixture = [
            "hi",
            r#"{"some_log":"value"}"#,
            "a failed walrus appears\t\r",
            r#"{"msg":"hi","lvl":"debug","other":["thing one","thing two"],"field":"with a long value which overflows the ring"}  "#,
            "to boldly go",
            "   smol(1)",
        ]
        .join("\n") + "\n";

        let seq = std::cell::RefCell::new(0);
        let timesource = || {
            let mut seq = seq.borrow_mut();
            *seq += 10;
            time::OffsetDateTime::from_unix_timestamp(1660000000 + *seq)
                .unwrap()
                .into()
        };

        let logs = std::cell::RefCell::new(Vec::new());
        let last_log = process_logs(
            fixture.as_bytes(),
            |log| {
                logs.borrow_mut().push(log);
                std::future::ready(())
            },
            timesource,
        )
        .await;

        // Expect the last log is returned.
        insta::assert_debug_snapshot!(last_log, @r###"
        Log {
            meta: None,
            shard: None,
            timestamp: Some(
                Timestamp {
                    seconds: 1660000050,
                    nanos: 0,
                },
            ),
            level: Warn,
            message: "to boldly go\n   smol(1)",
            fields_json_map: {},
            spans: [],
        }
        "###);

        // All logs were decoded and mapped into their structured equivalents.
        insta::assert_snapshot!(serde_json::to_string_pretty(&logs).unwrap(), @r###"
        [
          {
            "ts": "2022-08-08T23:06:50+00:00",
            "level": "warn",
            "message": "hi"
          },
          {
            "ts": "2022-08-08T23:07:00+00:00",
            "level": "warn",
            "fields": {
              "some_log": "value"
            }
          },
          {
            "ts": "2022-08-08T23:07:10+00:00",
            "level": "error",
            "message": "a failed walrus appears"
          },
          {
            "ts": "2022-08-08T23:07:20+00:00",
            "level": "debug",
            "message": "hi",
            "fields": {
              "field": "with a long value which overflows the ring",
              "other": ["thing one","thing two"]
            }
          },
          {
            "ts": "2022-08-08T23:07:30+00:00",
            "level": "warn",
            "message": "to boldly go\n   smol(1)"
          }
        ]
        "###);
    }

    #[tokio::test]
    async fn test_bidi_cat() {
        for codec in [Codec::Proto, Codec::Json] {
            let requests = futures::stream::repeat_with(|| {
                Ok(TestSpec {
                    name: "hello world".to_string(),
                    ..Default::default()
                })
            })
            .take(2); // Bounded stream of two inputs.

            // Let "cat" run to completion and collect its output messages.
            // Note that "cat" will only exit if we properly close its stdin after sending all inputs.
            let responses: Vec<Result<TestSpec, _>> = bidi(
                new_command(&["cat".to_string(), "-".to_string()]),
                codec,
                requests,
                sync_log_handler(ops::stderr_log_handler),
            )
            .unwrap()
            .collect()
            .await;

            insta::allow_duplicates! {
            insta::assert_debug_snapshot!(responses, @r###"
            [
                Ok(
                    TestSpec {
                        name: "hello world",
                        steps: [],
                    },
                ),
                Ok(
                    TestSpec {
                        name: "hello world",
                        steps: [],
                    },
                ),
            ]
            "###);
            }
        }
    }

    #[tokio::test]
    async fn test_bidi_drains_stderr_while_stdin_is_full() {
        // A connector which logs heavily before it reads any input, while
        // we send it more input than its stdin pipe holds. Its stderr must
        // keep draining though our write to its stdin is blocked.
        let requests = futures::stream::repeat_with(|| {
            Ok(TestSpec {
                name: "x".repeat(1024),
                ..Default::default()
            })
        })
        .take(2048);

        // Unstructured lines may fold into fewer Logs, so count their bytes.
        let logged = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = logged.clone();

        let responses = bidi::<TestSpec, TestSpec, _, _, _>(
            new_command(&[
                "sh",
                "-c",
                "head -c 4000000 /dev/zero | tr '\\0' x | fold -w 100 >&2; cat >/dev/null",
            ]),
            Codec::Proto,
            requests,
            sync_log_handler(move |log| {
                let xs = log.message.bytes().filter(|b| *b == b'x').count();
                counted.fetch_add(xs, std::sync::atomic::Ordering::Relaxed);
            }),
        )
        .unwrap()
        .collect::<Vec<_>>();

        let responses = tokio::time::timeout(std::time::Duration::from_secs(60), responses)
            .await
            .expect("connector deadlocked on its stderr");

        assert!(responses.is_empty(), "{responses:?}");
        assert_eq!(logged.load(std::sync::atomic::Ordering::Relaxed), 4_000_000);
    }

    #[tokio::test]
    async fn test_bidi_true() {
        let requests = futures::stream::repeat_with(|| {
            Ok(TestSpec {
                name: "hello world".to_string(),
                ..Default::default()
            })
        }); // Unbounded stream.

        // "true" exits immediately with success, without reading our unbounded stream of inputs.
        let responses: Vec<Result<TestSpec, _>> = bidi(
            new_command(&["true".to_string()]),
            Codec::Proto,
            requests,
            sync_log_handler(ops::stderr_log_handler),
        )
        .unwrap()
        .collect()
        .await;

        insta::assert_debug_snapshot!(responses, @r###"
        []
        "###);
    }

    #[tokio::test]
    async fn test_bidi_cat_error() {
        for codec in [Codec::Proto, Codec::Json] {
            let requests = futures::stream::repeat_with(|| {
                Ok(TestSpec {
                    name: "hello world".to_string(),
                    ..Default::default()
                })
            }); // Unbounded stream.

            let responses: Vec<Result<TestSpec, _>> = bidi(
                new_command(&["cat".to_string(), "/this/path/does/not/exist".to_string()]),
                codec,
                requests,
                sync_log_handler(ops::stderr_log_handler),
            )
            .unwrap()
            .map_err(strip_log)
            .collect()
            .await;

            insta::allow_duplicates! {
            insta::assert_debug_snapshot!(responses, @r#"
            [
                Err(
                    Status {
                        code: Unknown,
                        message: "cat: /this/path/does/not/exist: No such file or directory",
                        metadata: MetadataMap {
                            headers: {
                                "last-log-bin": "dmFs",
                            },
                        },
                        source: None,
                    },
                ),
            ]
            "#);
            }
        }
    }

    #[tokio::test]
    async fn test_bidi_cat_bad_output_and_error() {
        let requests = futures::stream::repeat_with(|| {
            Ok(TestSpec {
                name: "hello world".to_string(),
                ..Default::default()
            })
        }); // Unbounded stream.

        // Model a connector that both writes bad output, and also fails with an error.
        // We'll map this into two errors of the response stream, though tonic is only
        // able to log the first of these. We additionally have tracing::error logging
        // which ensures both make it to the ops log collection. Unfortunately there's
        // no reliable way to conjoin these errors, as a connector can write bad output
        // or even close its stdout without actually exiting.
        let responses: Vec<Result<TestSpec, _>> = bidi(
            new_command(&[
                "cat".to_string(),
                "/etc/hosts".to_string(),
                "/this/path/does/not/exist".to_string(),
            ]),
            Codec::Proto,
            requests,
            sync_log_handler(ops::stderr_log_handler),
        )
        .unwrap()
        .map_err(strip_log)
        .collect()
        .await;

        insta::assert_debug_snapshot!(responses, @r#"
        [
            Err(
                Status {
                    code: Internal,
                    message: "failed to process connector output: connector wrote a partial message and then closed its output",
                    source: None,
                },
            ),
            Err(
                Status {
                    code: Unknown,
                    message: "cat: /this/path/does/not/exist: No such file or directory",
                    metadata: MetadataMap {
                        headers: {
                            "last-log-bin": "dmFs",
                        },
                    },
                    source: None,
                },
            ),
        ]
        "#);
    }

    #[tokio::test]
    async fn test_spawn_unary_cat() {
        for codec in [Codec::Proto, Codec::Json] {
            let fixture = TestSpec {
                name: "hello world".to_string(),
                ..Default::default()
            };

            let out: TestSpec = spawn_unary(
                new_command(&["cat".to_string(), "-".to_string()]),
                codec,
                fixture.clone(),
                sync_log_handler(ops::stderr_log_handler),
                |_status| std::future::ready(()),
            )
            .await
            .unwrap();
            assert_eq!(out, fixture);
        }
    }

    #[tokio::test]
    async fn test_spawn_unary_too_few_outputs() {
        for codec in [Codec::Proto, Codec::Json] {
            let fixture = TestSpec {
                name: "hello world".to_string(),
                ..Default::default()
            };

            let out: Result<TestSpec, _> = spawn_unary(
                new_command(&["true".to_string()]),
                codec,
                fixture.clone(),
                sync_log_handler(ops::stderr_log_handler),
                |_status| std::future::ready(()),
            )
            .await;

            insta::allow_duplicates! {
            insta::assert_debug_snapshot!(out, @r###"
            Err(
                Status {
                    code: Internal,
                    message: "connector closed its output without a response",
                    source: None,
                },
            )
            "###);
            }
        }
    }

    #[test]
    fn test_bound_log() {
        // Both cuts land inside a 2-byte "π", and the structured fields are
        // too big on their own.
        let mut log = ops::Log {
            level: ops::LogLevel::Error as i32,
            message: "π".repeat(MAX_TERMINAL_LOG_LEN) + "x",
            fields_json_map: [(
                "detail".to_string(),
                format!("\"{}\"", "x".repeat(MAX_TERMINAL_LOG_LEN)).into(),
            )]
            .into_iter()
            .collect(),
            spans: vec![ops::Log::default()],
            ..Default::default()
        };
        bound_log(&mut log);

        assert!(log.message.len() <= MAX_TERMINAL_LOG_LEN);
        assert!(log.message.starts_with("ππ"));
        assert!(log.message.contains("ππ … [truncated] … ππ"));
        assert!(log.message.ends_with("ππx"));
        assert_eq!(
            log.fields_json_map.keys().collect::<Vec<_>>(),
            vec!["fieldsElided"]
        );
        assert!(log.spans.is_empty());

        // A Log which already fits is passed through untouched.
        let mut log = ops::Log {
            message: "all is well".to_string(),
            fields_json_map: [("k".to_string(), "1".into())].into_iter().collect(),
            ..Default::default()
        };
        let expect = log.clone();
        bound_log(&mut log);
        assert_eq!(log, expect);
    }

    #[test]
    fn test_bound_log_keeps_traceback_exception() {
        let frames: String = (0..40)
            .map(|i| {
                format!("  File \"/opt/workspace/acmeCo/frame_{i:02}.py\", line {i}, in call\n    next_frame()\n")
            })
            .collect();
        let mut log = ops::Log {
            message: format!(
                "Traceback (most recent call last):\n{frames}\
                 estuary_cdk.http.HTTPError: Encountered HTTP error status 400 which cannot be retried.\n\
                 URL: https://example.com/oauth/token\n\
                 Response:\n\
                 {{\"error\": \"invalid_grant\"}}"
            ),
            ..Default::default()
        };
        bound_log(&mut log);

        insta::assert_snapshot!(log.message, @r#"
        Traceback (most recent call last):
          File "/opt/workspace/acmeCo/frame_00.py", line 0, in call
            next_frame()
          File "/opt/workspace/acmeCo/frame_01.py", line 1, in call
            next_frame()
          File "/opt/workspace/acmeCo/frame_02.py", line 2, in call
            next_frame()
          File "/opt/workspace/acmeCo/frame_03.py", line 3, in call
            next_frame()
          File "/opt/workspace/acmeCo/frame_04.py", line 4, in call
            next_frame()
          File "/opt/workspace/acmeCo/frame_05.py", line 5, in call
            next_frame()
          File "/opt/workspace/acmeCo/frame_06.py", line 6, in call
            next_frame()
          File "/opt/workspace/acmeCo/frame_07.py", line 7, in call
            next_frame()
          File "/opt/workspace/acmeCo/frame_08.py", line 8, in call
            next_frame()
          File "/opt/worksp … [truncated] … kspace/acmeCo/frame_32.py", line 32, in call
            next_frame()
          File "/opt/workspace/acmeCo/frame_33.py", line 33, in call
            next_frame()
          File "/opt/workspace/acmeCo/frame_34.py", line 34, in call
            next_frame()
          File "/opt/workspace/acmeCo/frame_35.py", line 35, in call
            next_frame()
          File "/opt/workspace/acmeCo/frame_36.py", line 36, in call
            next_frame()
          File "/opt/workspace/acmeCo/frame_37.py", line 37, in call
            next_frame()
          File "/opt/workspace/acmeCo/frame_38.py", line 38, in call
            next_frame()
          File "/opt/workspace/acmeCo/frame_39.py", line 39, in call
            next_frame()
        estuary_cdk.http.HTTPError: Encountered HTTP error status 400 which cannot be retried.
        URL: https://example.com/oauth/token
        Response:
        {"error": "invalid_grant"}
        "#);
    }

    #[test]
    fn test_bounded_trailer_fits_one_frame() {
        // A gRPC status trailer must fit one 16 KiB HTTP/2 frame, or `h2`
        // tears down the whole connection. Model the worst case: every byte of
        // the message percent-encodes to three bytes in `grpc-message`, and
        // the encoded Log base64s to 4/3 in `last-log-bin`.
        let mut log = ops::Log {
            level: ops::LogLevel::Error as i32,
            // '\n' is percent-encoded by tonic, and is a 1-byte character, so
            // this maximizes both the raw length and the expansion factor.
            message: "\n".repeat(64 * 1024),
            fields_json_map: [("detail".to_string(), "\"boom\"".into())]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        bound_log(&mut log);

        let message_len = 3 * log.message.len();
        let metadata_len = 4 * log.encode_to_vec().len().div_ceil(3);

        assert!(
            message_len + metadata_len < 16 * 1024,
            "encoded trailer is {message_len} + {metadata_len} bytes"
        );
    }

    #[tokio::test]
    async fn test_bidi_bounds_a_large_terminal_log() {
        let requests = futures::stream::repeat_with(|| {
            Ok(TestSpec {
                name: "hello world".to_string(),
                ..Default::default()
            })
        }); // Unbounded stream.

        // Model a connector which writes a large diagnostic to stderr as it fails.
        let responses: Vec<Result<TestSpec, _>> = bidi(
            new_command(&[
                "sh".to_string(),
                "-c".to_string(),
                "i=0; while [ $i -lt 500 ]; do printf 'a failed walrus appears' >&2; \
                 i=$((i+1)); done; exit 1"
                    .to_string(),
            ]),
            Codec::Proto,
            requests,
            sync_log_handler(ops::stderr_log_handler),
        )
        .unwrap()
        .collect()
        .await;

        let [Err(status)] = responses.as_slice() else {
            panic!("expected a single terminal error, got {responses:?}");
        };
        assert!(status.message().starts_with("a failed walrus appears"));
        assert!(status.message().contains(" … [truncated] … "));
        assert!(status.message().ends_with("a failed walrus appears"));
        assert!(status.message().len() <= MAX_TERMINAL_LOG_LEN);

        let metadata = status
            .metadata()
            .get_bin("last-log-bin")
            .expect("last-log-bin is set")
            .to_bytes()
            .unwrap();
        let log = ops::Log::decode(metadata).unwrap();
        assert_eq!(log.message, status.message());
    }

    fn strip_log(mut status: tonic::Status) -> tonic::Status {
        if let Some(m) = status.metadata_mut().get_bin_mut("last-log-bin") {
            *m = tonic::metadata::MetadataValue::from_bytes(b"val");
        }
        status
    }
}

struct AutoAbortHandle<T>(tokio::task::JoinHandle<T>);

impl<T> std::future::Future for AutoAbortHandle<T> {
    type Output = Result<T, tokio::task::JoinError>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::pin::Pin::new(&mut self.0).poll(cx)
    }
}

impl<T> Drop for AutoAbortHandle<T> {
    fn drop(&mut self) {
        self.0.abort()
    }
}
