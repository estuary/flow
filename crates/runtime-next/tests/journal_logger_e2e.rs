//! `JournalLogger` against a real broker: what a session logs is what its
//! task's ops-logs journal holds, and the session fails if that can't be.

use futures::StreamExt;
use proto_gazette::broker;
use runtime_next::{Logger, LoggerFactory};
use std::sync::atomic::{AtomicUsize, Ordering};

const LOGS_JOURNAL: &str = "testing/ops/logs";
const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

struct Fixture {
    data_plane: e2e_support::DataPlane,
    factory: runtime_next::JournalLoggerFactory,
}

impl Fixture {
    async fn start() -> Self {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let data_plane =
            e2e_support::DataPlane::start(e2e_support::DataPlaneArgs { broker_count: 1 })
                .await
                .expect("DataPlane start");

        let client = data_plane.journal_client.clone();
        let factory =
            runtime_next::JournalLoggerFactory::new(std::sync::Arc::new(move |_sub, _obj| {
                client.clone()
            }));

        Self {
            data_plane,
            factory,
        }
    }

    fn open(&self, task_name: &str, log_level: ops::LogLevel) -> runtime_next::JournalLogger {
        let labeling = ops::ShardLabeling {
            build: "0011223344556677".to_string(),
            log_level: log_level as i32,
            logs_journal: LOGS_JOURNAL.to_string(),
            task_name: task_name.to_string(),
            task_type: ops::TaskType::Materialization as i32,
            range: Some(proto_flow::flow::RangeSpec {
                key_end: u32::MAX,
                r_clock_end: u32::MAX,
                ..Default::default()
            }),
            ..Default::default()
        };
        self.factory.open("a/shard", &labeling)
    }

    async fn create_journal(&self) {
        let source = build::arg_source_to_url("./tests/sync_now_e2e.flow.yaml", false).unwrap();
        let build::Output { built, .. } = build::for_local_test(&source, true)
            .await
            .into_result()
            .expect("fixture build");
        let mut spec = built
            .built_collections
            .get_key(&models::Collection::new("testing/source"))
            .and_then(|row| row.spec.as_ref())
            .and_then(|spec| spec.partition_template.clone())
            .expect("partition template");
        spec.name = LOGS_JOURNAL.to_string();
        spec.replication = 1;

        self.data_plane
            .journal_client
            .apply(broker::ApplyRequest {
                changes: vec![broker::apply_request::Change {
                    expect_mod_revision: 0,
                    upsert: Some(spec),
                    delete: String::new(),
                }],
            })
            .await
            .expect("creating the logs journal");
    }

    /// Read all logs of the journal, with their UUIDs and timestamps cleared.
    async fn read(&self) -> Vec<serde_json::Value> {
        let request = broker::ReadRequest {
            journal: LOGS_JOURNAL.to_string(),
            ..Default::default()
        };
        let mut lines = self
            .data_plane
            .journal_client
            .clone()
            .read_json_lines(request, 0);
        let policy = doc::SerPolicy::noop();
        let mut docs = Vec::new();

        while let Some(line) = lines.next().await {
            match line {
                Ok(gazette::journal::ReadJsonLine::Doc { root, .. }) => {
                    let mut doc = serde_json::to_value(policy.on(root.get())).unwrap();
                    assert!(doc["_meta"]["uuid"].is_string());
                    doc.as_object_mut().unwrap().remove("_meta");
                    doc.as_object_mut().unwrap().remove("ts");
                    docs.push(doc);
                }
                Ok(_) => (),
                Err(err) => match err.inner {
                    gazette::Error::BrokerStatus(broker::Status::OffsetNotYetAvailable) => break,
                    inner if inner.is_transient() => (),
                    inner => panic!("{inner:?}"),
                },
            }
        }
        docs
    }

    async fn drained(&self) {
        tokio::time::timeout(TIMEOUT, self.factory.drained())
            .await
            .expect("logs drain")
    }
}

fn log(level: ops::LogLevel, message: &str) -> ops::Log {
    ops::Log {
        level: level as i32,
        message: message.to_string(),
        fields_json_map: [("n".to_string(), "1".into())].into(),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn session_logs_are_appended_before_drained_resolves() {
    let fixture = Fixture::start().await;
    fixture.create_journal().await;

    // Two sessions of one process, each with its own level.
    let a = fixture.open("acmeCo/a", ops::LogLevel::Info);
    let b = fixture.open("acmeCo/b", ops::LogLevel::Debug);
    for logger in [&a, &b] {
        for (level, message) in [
            (ops::LogLevel::Info, "info"),
            (ops::LogLevel::Debug, "debug"),
        ] {
            logger.log(log(level, message)).await.unwrap();
        }
    }
    // A connector provides fields, and may not provide valid JSON.
    let mut invalid = log(ops::LogLevel::Info, "invalid");
    invalid
        .fields_json_map
        .insert("bad".to_string(), "{oops".into());
    b.log(invalid).await.unwrap();

    // Several appends, to show that none are lost or reordered.
    for i in 0..5000 {
        let log = log(ops::LogLevel::Warn, &format!("bulk {i}"));
        a.log(log).await.unwrap();
    }
    drop((a, b));
    fixture.drained().await;

    let (bulk, mut rest): (Vec<_>, Vec<_>) = fixture
        .read()
        .await
        .into_iter()
        .partition(|doc| doc["message"].as_str().unwrap().starts_with("bulk"));

    let bulk: Vec<_> = bulk.iter().map(|doc| doc["message"].clone()).collect();
    let expect: Vec<_> = (0..5000).map(|i| format!("bulk {i}")).collect();
    assert_eq!(bulk, expect);

    rest.sort_by_key(|doc| doc.to_string());
    insta::assert_json_snapshot!(rest);

    fixture.data_plane.graceful_stop().await.unwrap();
}

/// A failed append is terminal. A session learns of it from its next log, or as it
/// flushes in order to stop.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_append_fails_the_logger() {
    let fixture = Fixture::start().await; // Without a logs journal.

    let logger = fixture.open("acmeCo/a", ops::LogLevel::Info);
    logger
        .log(log(ops::LogLevel::Info, "lost"))
        .await
        .expect("a first log doesn't await its append");

    let err = logger.flush().await.unwrap_err();
    insta::assert_snapshot!(format!("{err:#}"), @"publishing task logs: journal testing/ops/logs not found (NotFound)");
    let err = logger
        .log(log(ops::LogLevel::Info, "next"))
        .await
        .unwrap_err();
    insta::assert_snapshot!(format!("{err:#}"), @"publishing task logs: journal testing/ops/logs not found (NotFound)");

    // Its level still discards logs.
    logger
        .log(log(ops::LogLevel::Debug, "discarded"))
        .await
        .unwrap();

    fixture.drained().await; // Though `logger` is open, its writer has ended.
    fixture.data_plane.graceful_stop().await.unwrap();
}

/// A frozen broker neither accepts nor fails an append. Logging must wait for it,
/// which bounds memory, and must then lose nothing.
#[tokio::test(flavor = "multi_thread")]
async fn logging_waits_for_a_stalled_journal() {
    let fixture = Fixture::start().await;
    fixture.create_journal().await;

    let logger = fixture.open("acmeCo/a", ops::LogLevel::Info);
    logger
        .log(log(ops::LogLevel::Info, "before the stall"))
        .await
        .unwrap();
    logger.flush().await.unwrap();

    let pid = fixture.data_plane.gazette.brokers[0].process.id();
    let signal = |signal: &str| {
        let status = std::process::Command::new("kill")
            .args([signal, &pid.to_string()])
            .status()
            .unwrap();
        assert!(status.success());
    };
    signal("-STOP");

    // Together these are four times what a Publisher buffers.
    const TOTAL: usize = 2048;
    let logged = std::sync::Arc::new(AtomicUsize::new(0));
    let session = tokio::spawn({
        let (logger, logged) = (logger.clone(), logged.clone());
        async move {
            let padding = "x".repeat(16 << 10);
            for i in 0..TOTAL {
                let message = format!("{i} {padding}");
                logger.log(log(ops::LogLevel::Info, &message)).await?;
                logged.fetch_add(1, Ordering::SeqCst);
            }
            logger.flush().await
        }
    });

    // Wait for it to stop making progress.
    let mut last = usize::MAX;
    let stalled_at = loop {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let next = logged.load(Ordering::SeqCst);
        if next == last {
            break next;
        }
        last = next;
    };
    signal("-CONT");
    assert!((1..TOTAL).contains(&stalled_at), "{stalled_at}");

    tokio::time::timeout(TIMEOUT, session)
        .await
        .expect("logging resumes")
        .unwrap()
        .unwrap();

    let indices: Vec<String> = fixture
        .read()
        .await
        .iter()
        .skip(1) // From before the stall.
        .map(|doc| {
            let (index, _padding) = doc["message"].as_str().unwrap().split_once(' ').unwrap();
            index.to_string()
        })
        .collect();
    let expect: Vec<String> = (0..TOTAL).map(|i| i.to_string()).collect();
    assert_eq!(indices, expect);

    drop(logger);
    fixture.drained().await;
    fixture.data_plane.graceful_stop().await.unwrap();
}
