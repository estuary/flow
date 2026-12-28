//! `JournalLogger` against a real broker: what a session logs is what its
//! task's ops-logs journal holds.

use futures::StreamExt;
use proto_gazette::broker;
use runtime_next::{JournalLoggerFactory, Logger, LoggerFactory};

const LOGS_JOURNAL: &str = "testing/ops/logs";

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
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let data_plane = e2e_support::DataPlane::start(e2e_support::DataPlaneArgs { broker_count: 1 })
        .await
        .expect("DataPlane start");
    let client = data_plane.journal_client.clone();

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
    client
        .apply(broker::ApplyRequest {
            changes: vec![broker::apply_request::Change {
                expect_mod_revision: 0,
                upsert: Some(spec),
                delete: String::new(),
            }],
        })
        .await
        .expect("creating the logs journal");

    let factory = JournalLoggerFactory::new(std::sync::Arc::new({
        let client = client.clone();
        move |_sub, _obj| client.clone()
    }));
    let labeling = |task_name: &str, log_level: ops::LogLevel| ops::ShardLabeling {
        build: "0011223344556677".to_string(),
        log_level: log_level as i32,
        logs_journal: LOGS_JOURNAL.to_string(),
        task_name: task_name.to_string(),
        task_type: ops::TaskType::Capture as i32,
        range: Some(proto_flow::flow::RangeSpec {
            key_end: u32::MAX,
            r_clock_end: u32::MAX,
            ..Default::default()
        }),
        ..Default::default()
    };

    // Two sessions of one runtime, each with its own level.
    let a = factory.open("capture/a", &labeling("acmeCo/a", ops::LogLevel::Info));
    let b = factory.open("capture/b", &labeling("acmeCo/b", ops::LogLevel::Debug));
    for logger in [&a, &b] {
        logger.log(&log(ops::LogLevel::Info, "info"));
        logger.log(&log(ops::LogLevel::Debug, "debug"));
    }
    // More than fits an append, to show that none are lost or reordered.
    for i in 0..5000 {
        a.log(&log(ops::LogLevel::Warn, &format!("bulk {i}")));
    }
    drop((a, b));
    tokio::time::timeout(std::time::Duration::from_secs(20), factory.drained())
        .await
        .expect("logs drain");

    let mut lines = client.read_json_lines(
        broker::ReadRequest {
            journal: LOGS_JOURNAL.to_string(),
            ..Default::default()
        },
        0,
    );
    let policy = doc::SerPolicy::noop();
    let mut docs = Vec::new();
    while let Some(line) = lines.next().await {
        match line {
            Ok(gazette::journal::ReadJsonLine::Doc { root, .. }) => {
                docs.push(serde_json::to_value(policy.on(root.get())).unwrap())
            }
            Ok(_) => (),
            Err(err)
                if matches!(
                    err.inner,
                    gazette::Error::BrokerStatus(broker::Status::OffsetNotYetAvailable)
                ) =>
            {
                break;
            }
            Err(err) if err.inner.is_transient() => (),
            Err(err) => panic!("{:?}", err.inner),
        }
    }

    let bulk: Vec<_> = docs
        .iter()
        .filter_map(|doc| {
            doc["message"]
                .as_str()?
                .strip_prefix("bulk ")?
                .parse::<i32>()
                .ok()
        })
        .collect();
    assert_eq!(bulk, (0..5000).collect::<Vec<i32>>());

    let mut rest: Vec<_> = docs
        .into_iter()
        .filter(|doc| !doc["message"].as_str().unwrap().starts_with("bulk"))
        .map(|mut doc| {
            assert_ne!(doc["_meta"]["uuid"].take(), serde_json::Value::Null);
            doc.to_string()
        })
        .collect();
    rest.sort();
    insta::assert_debug_snapshot!(rest);

    data_plane.graceful_stop().await.expect("graceful stop");
}
