//! [`Logger`] which publishes a task's log stream to its ops-logs journal.
//!
//! Each [`JournalLogger`] sends to a spawned writer, which appends through a
//! [`publisher::Publisher`]. The writer exists so that the last logs are appended
//! without waiting for a next one. Logging waits once the writer falls behind, and
//! fails once an append has. The Publisher retries transient errors itself.
//!
//! The writer ends when every clone of the Logger has dropped and their logs are
//! appended, or when an append fails. Await [`JournalLoggerFactory::drained`]
//! before the process exits, so that writers can finish. Logs which a killed
//! process hasn't appended are lost.
//!
//! A log with a field `"observable": true` is also written to this process's
//! stderr, for operators. Connectors mark few of their logs this way.

use crate::logger::{Logger, LoggerFactory};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use proto_gazette::uuid;
use std::io::Write;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

/// Logs which may await the writer, beyond those that its Publisher buffers.
/// It must exceed the concurrent webhooks of a Leader. A freed place goes to the
/// `log` which has waited longest, and that of a webhook can't take it while the
/// Leader itself waits.
const QUEUE_LEN: usize = 128;

/// Bound of [`JournalLoggerFactory::drained`].
const DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Field which a connector sets to `true` to have its log also reach operators.
const OBSERVABLE_FIELD: &str = "observable";

/// [`LoggerFactory`] opening [`JournalLogger`]s.
#[derive(Clone)]
pub struct JournalLoggerFactory {
    client_factory: gazette::journal::ClientFactory,
    writers: tokio_util::task::TaskTracker,
}

impl JournalLoggerFactory {
    /// Build a factory whose Loggers append through Clients of `client_factory`.
    pub fn new(client_factory: gazette::journal::ClientFactory) -> Self {
        Self {
            client_factory,
            writers: Default::default(),
        }
    }

    /// Wait for the last logs of sessions which have ended or are ending. A
    /// stopping process awaits this. The wait is bounded, as a journal may be
    /// stalled.
    pub async fn drained(&self) {
        self.writers.close();
        let wait = self.writers.wait();

        if tokio::time::timeout(DRAIN_TIMEOUT, wait).await.is_err() {
            let sessions = self.writers.len();
            tracing::warn!(
                sessions,
                "stopping while sessions are open or have logs to append"
            );
        }
    }
}

impl LoggerFactory for JournalLoggerFactory {
    type Logger = JournalLogger;

    fn open(&self, shard_id: &str, labeling: &ops::ShardLabeling) -> JournalLogger {
        let journal = labeling.logs_journal.clone();
        let publisher = publisher::Publisher::new(
            shard_id.to_string(),
            vec![publisher::Target::for_fixed_journal(&journal)],
            self.client_factory.clone(),
            crate::new_producer(),
            uuid::Clock::zero(),
        );
        let (tx, rx) = mpsc::channel(QUEUE_LEN);
        let written = write(publisher, shard_ref(labeling), rx);

        let writer = self.writers.spawn(async move {
            let result = written.await;
            // The session may have ended already, or may not log again for a while.
            if let Err(status) = &result {
                tracing::warn!(journal, %status, "failed to append task logs");
            }
            result
        });
        let writer = writer.map(|joined| {
            joined.unwrap_or_else(|err| Err(tonic::Status::internal(err.to_string())))
        });

        JournalLogger {
            level: labeling.log_level,
            task_name: labeling.task_name.as_str().into(),
            tx,
            writer: writer.boxed().shared(),
        }
    }
}

/// [`Logger`] of a session, which publishes to its task's ops-logs journal.
/// Records more verbose than the task's log level are discarded.
#[derive(Clone)]
pub struct JournalLogger {
    level: i32,
    task_name: Arc<str>,
    tx: mpsc::Sender<Message>,
    /// Result of the writer.
    writer: Shared<BoxFuture<'static, tonic::Result<()>>>,
}

enum Message {
    Log(ops::Log),
    /// Respond once all prior logs are appended.
    Flush(oneshot::Sender<()>),
}

impl Logger for JournalLogger {
    async fn log(&self, log: ops::Log) -> anyhow::Result<()> {
        if log.level > self.level {
            return Ok(());
        }
        if let Some(mut line) = operator_line(&log, &self.task_name) {
            line.push(b'\n');
            _ = std::io::stderr().write_all(&line); // Best-effort.
        }
        match self.tx.send(Message::Log(log)).await {
            Ok(()) => Ok(()),
            Err(_closed) => Err(self.writer_error().await),
        }
    }

    async fn flush(&self) -> anyhow::Result<()> {
        let (tx, rx) = oneshot::channel();
        _ = self.tx.send(Message::Flush(tx)).await; // If closed, `tx` drops.

        match rx.await {
            Ok(()) => Ok(()),
            Err(_closed) => Err(self.writer_error().await),
        }
    }
}

impl JournalLogger {
    /// Return the error of a writer which stopped receiving. While a Logger is
    /// open, the writer stops only by failing.
    async fn writer_error(&self) -> anyhow::Error {
        let status = self.writer.clone().await.expect_err("writer failed");
        proto_grpc::status_to_anyhow(status).context("publishing task logs")
    }
}

fn shard_ref(labeling: &ops::ShardLabeling) -> ops::ShardRef {
    let range = labeling.range.clone().unwrap_or_default();

    ops::ShardRef {
        kind: labeling.task_type,
        name: labeling.task_name.clone(),
        key_begin: format!("{:08x}", range.key_begin),
        r_clock_begin: format!("{:08x}", range.r_clock_begin),
        build: labeling.build.clone(),
    }
}

/// Map an observable log into a line for operators. It has the shape of
/// the Go reactor's logrus lines, whose field names dashboards and alerts use.
///
/// SECURITY: a connector chooses which of its logs are observable, and their rate
/// isn't limited. That's safe only of trusted connectors, and holds because
/// public data planes restrict which connector images they run.
fn operator_line(log: &ops::Log, task_name: &str) -> Option<Vec<u8>> {
    let observable = log.fields_json_map.get(OBSERVABLE_FIELD);
    if observable.is_none_or(|value| value.as_ref() != b"true") {
        return None;
    }
    // Reactors log at `info`.
    let level = match log.level() {
        ops::LogLevel::Trace | ops::LogLevel::Debug => return None,
        ops::LogLevel::Info => "info",
        ops::LogLevel::Warn => "warning",
        ops::LogLevel::Error | ops::LogLevel::UndefinedLevel => "error",
    };

    let mut line = serde_json::Map::new();
    for (name, value) in &log.fields_json_map {
        // As logrus does, rename a field which conflicts with one of the line's.
        let name = match name.as_str() {
            "level" | "msg" | "time" => format!("fields.{name}"),
            _ => name.clone(),
        };
        line.insert(name, serde_json::from_slice(value).unwrap_or_default());
    }
    line.insert("level".to_string(), level.into());
    line.insert("msg".to_string(), log.message.as_str().into());
    line.entry("task").or_insert_with(|| task_name.into());
    line.insert("time".to_string(), tokens::now().to_rfc3339().into());

    Some(serde_json::to_vec(&line).expect("a JSON map always serializes"))
}

/// Publish logs until every Logger has dropped, flushing whenever none are queued.
async fn write(
    mut publisher: publisher::Publisher,
    shard: ops::ShardRef,
    mut rx: mpsc::Receiver<Message>,
) -> tonic::Result<()> {
    while let Some(message) = rx.recv().await {
        match message {
            Message::Log(log) => {
                let mut log = encode(log, &shard);
                publisher.update_clock();
                publisher
                    .enqueue(
                        |uuid| {
                            log["_meta"]["uuid"] = uuid.to_string().into();
                            Ok((0, log))
                        },
                        uuid::Flags::OUTSIDE_TXN,
                    )
                    .await?;
            }
            Message::Flush(tx) => {
                publisher.flush().await?;
                _ = tx.send(());
            }
        }
        if rx.is_empty() {
            publisher.flush().await?;
        }
    }
    Ok(())
}

/// Encode a log as a document of the ops-logs collection, with a placeholder UUID.
fn encode(mut log: ops::Log, shard: &ops::ShardRef) -> serde_json::Value {
    log.meta = Some(ops::Meta {
        uuid: crate::UUID_PLACEHOLDER.to_string(),
    });
    log.shard = Some(shard.clone());

    // Connectors provide logs, and may provide fields which aren't JSON or a time
    // that's out of range. The log must then lose them rather than fail the task.
    serde_json::to_value(&log).unwrap_or_else(|err| {
        let error = serde_json::Value::from(err.to_string()).to_string();
        let log = ops::Log {
            level: log.level() as i32,
            meta: log.meta,
            shard: log.shard,
            timestamp: Some(proto_flow::as_timestamp(std::time::SystemTime::now())),
            message: log.message,
            fields_json_map: [("invalidLog".to_string(), error.into())].into(),
            spans: Vec::new(),
        };
        serde_json::to_value(&log).expect("log is now valid")
    })
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn operator_lines() {
        let log = |level, observable: &str| ops::Log {
            level: level as i32,
            message: "upstream API rate-limited us".to_string(),
            fields_json_map: [
                ("endpoint", r#"{"path":"/v2/sync"}"#),
                ("level", "3"),
                ("observable", observable),
                ("invalid", "not JSON"),
            ]
            .map(|(name, value)| (name.to_string(), value.to_string().into()))
            .into(),
            ..Default::default()
        };

        let lines: Vec<serde_json::Value> = [
            log(ops::LogLevel::Info, "true"),
            log(ops::LogLevel::Warn, "true"),
            log(ops::LogLevel::Error, "true"),
            // A connector's own `task` field is kept.
            {
                let mut log = log(ops::LogLevel::Info, "true");
                log.fields_json_map
                    .insert("task".to_string(), r#""sync""#.into());
                log
            },
            // None of these are for operators.
            log(ops::LogLevel::Debug, "true"),
            log(ops::LogLevel::Warn, "false"),
            log(ops::LogLevel::Warn, r#""true""#),
        ]
        .iter()
        .filter_map(|log| operator_line(log, "acmeCo/task"))
        .map(|line| {
            let mut line: serde_json::Value = serde_json::from_slice(&line).unwrap();
            assert!(line.as_object_mut().unwrap().remove("time").is_some());
            line
        })
        .collect();

        insta::assert_json_snapshot!(lines);
    }

    #[test]
    fn invalid_logs_are_encoded_without_what_is_invalid() {
        let valid = ops::Log {
            level: ops::LogLevel::Warn as i32,
            message: "hello".to_string(),
            fields_json_map: [("n".to_string(), "1".into())].into(),
            ..Default::default()
        };
        let mut bad_field = valid.clone();
        bad_field
            .fields_json_map
            .insert("bad".to_string(), "{oops".into());
        let mut bad_time = valid.clone();
        bad_time.timestamp = Some(proto_flow::as_timestamp(std::time::UNIX_EPOCH));
        bad_time.timestamp.as_mut().unwrap().seconds = i64::MAX;

        let cases = [
            ("valid", valid.clone()),
            ("field", bad_field.clone()),
            (
                "span",
                ops::Log {
                    spans: vec![bad_field],
                    ..valid.clone()
                },
            ),
            ("time", bad_time),
            ("level", ops::Log { level: -7, ..valid }),
        ];
        let encoded: Vec<_> = cases
            .into_iter()
            .map(|(case, log)| {
                let mut log = encode(log, &Default::default());
                let log = log.as_object_mut().unwrap();
                log.retain(|name, _| ["level", "message", "fields"].contains(&name.as_str()));
                (case, log.clone())
            })
            .collect();
        insta::assert_json_snapshot!(encoded);
    }
}
