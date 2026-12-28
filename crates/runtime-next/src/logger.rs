//! Out-of-band reporting seam: the task's log and event stream.
//!
//! This is the third host-facing seam of the crate, alongside [`Publisher`]
//! (document output) and [`ShuffleSession`] (checkpoint input). It carries the
//! task's *log stream* — everything that is eligible for surfacing to a human.
//! That stream has two sources: the connector's own logs ([`Logger::log`]),
//! and structured runtime [`LogEvent`]s ([`Logger::event`]) which flatten into
//! log records via their canonical [`LogEvent::to_log`] rendering.
//!
//! The membership test for adding a [`LogEvent`] variant is: *would this be a
//! line in the task's ops-log journal in production?* Events are structured
//! ops-log records that haven't been flattened yet — a host may intercept them
//! structurally (with their typed, verbatim payloads) before they degrade into
//! rendered log lines. Host-specific rendering (e.g. `flowctl preview`'s
//! `--output-state` / `--output-apply` lines) lives entirely in the host.
//!
//! The seam is deliberately distinct from two adjacent surfaces:
//!
//! - From `service_kit` (the [`Registry`](service_kit::Registry) + `event!`
//!   macro), which is the *operator/admin* surface — in-flight handler phases,
//!   breadcrumb rings, an admin dashboard. That never reaches user task logs;
//!   this seam is the one that does. Likewise ad-hoc `tracing::*` diagnostics:
//!   anything that need *not* reach the user's task logs stays plain tracing.
//! - From [`Publisher`], which emits the task's *data* (captured / derived
//!   collection documents). A [`Logger`] reports *about* the runtime, not
//!   the data it moves.
//!
//! The seam is generic, not dynamic: each leader / shard `Service` is
//! monomorphized over its concrete [`LoggerFactory`]. Every real installation
//! is an `ops::Log` sink, differing only in where logs go:
//!
//! - Production shards install an [`FnLoggerFactory`] wrapping the task's
//!   encoded-JSON log writer: connector logs and flattened events both land in
//!   the task-log file, which the Go runtime forwards to the task's ops-log
//!   journal.
//! - The sidecar's leaders install a
//!   [`JournalLoggerFactory`](crate::JournalLoggerFactory), which publishes to the
//!   task's ops-log journal. The sidecar's own tracing isn't part of that stream.
//! - Unit tests install [`TracingLoggerFactory`], which renders logs as tracing
//!   events.
//! - `flowctl preview` installs a Logger that intercepts the events it
//!   renders to stdout ([`LogEvent::Persist`], [`LogEvent::Applied`]) and flattens
//!   the rest to its chosen log handler.
//!
//! [`Publisher`]: crate::Publisher
//! [`ShuffleSession`]: crate::ShuffleSession

use crate::proto;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};

/// Per-session logger: the sink for the task's log and event stream. The
/// leader and shards obtain one from a [`LoggerFactory`] at the start of
/// each session. Cheap to clone (the connector log pump holds its own handle).
///
/// Logging waits when its sink can't keep up, which back-pressures the task. An
/// error is terminal, and fails the session. So no log is lost without the
/// session failing.
pub trait Logger: Clone + Send + Sync + 'static {
    /// Sink one log of the task's log stream: a connector log line, or a
    /// runtime [`LogEvent`] flattened through [`LogEvent::to_log`]. Required (no
    /// default) so no installer silently drops the stream.
    fn log(&self, log: ops::Log) -> impl Future<Output = anyhow::Result<()>> + Send;

    /// Report a structured runtime [`LogEvent`]. The default flattens it into its
    /// canonical log record and sinks it through [`log`](Logger::log) —
    /// override only to intercept events structurally, and delegate unhandled
    /// events to [`LogEvent::to_log`] to preserve their log-line rendering.
    fn event(&self, event: LogEvent<'_>) -> impl Future<Output = anyhow::Result<()>> + Send {
        let log = event.to_log();

        async move {
            match log {
                Some(log) => self.log(log).await,
                None => Ok(()),
            }
        }
    }

    /// Wait until everything logged so far is written, or has failed to be. A
    /// session awaits this before it reports a clean stop.
    fn flush(&self) -> impl Future<Output = anyhow::Result<()>> + Send {
        std::future::ready(Ok(()))
    }
}

/// A structured runtime event: an ops-log record that hasn't been flattened
/// yet. Variants carry borrowed, verbatim payloads so a host can intercept
/// them structurally; [`LogEvent::to_log`] is their canonical log rendering.
///
/// The enum and its variants are `#[non_exhaustive]`: new events and new
/// fields of existing events are non-breaking, so hosts must match with a
/// wildcard arm (delegating to [`LogEvent::to_log`]) and bind fields with `..`.
#[derive(Debug)]
#[non_exhaustive]
pub enum LogEvent<'a> {
    /// A connector-state [`proto::Persist`] at the point it's emitted: the
    /// leader's committing transaction and its Apply loop (derive /
    /// materialize), and the capture shard's committing transaction and its
    /// Apply loop.
    #[non_exhaustive]
    Persist { persist: &'a proto::Persist },

    /// A connector Apply action description, once per Apply iteration as the
    /// Apply loop converges (before any session
    /// [`Publisher`](crate::Publisher) exists).
    #[non_exhaustive]
    Applied { action_description: &'a str },

    /// This session's spec differs from the last applied.
    #[non_exhaustive]
    SpecUpdated {
        last_version: &'a str,
        next_version: &'a str,
    },

    /// A collection's inferred write-schema widened this transaction.
    /// `binding` is the most-recently-updated binding index for captures
    /// (multiple bindings may target the same collection, and only the
    /// latest is retained as a diagnostic). For derivations, it's `None`.
    /// `schema` is the representative JSON Schema of the widened write-shape,
    /// as produced by [`doc::shape::schema::to_schema`].
    #[non_exhaustive]
    InferredSchema {
        collection_name: &'a str,
        binding: Option<usize>,
        schema: &'a schemars::Schema,
    },

    /// Delivery of a trigger's webhook failed, and will be attempted again.
    /// `attempt` is the one which failed, counting from one.
    #[non_exhaustive]
    TriggerRetry {
        trigger_index: usize,
        attempt: u32,
        max_attempts: u32,
        error: &'a str,
    },

    /// A capture connector said that it began to backfill a binding.
    #[non_exhaustive]
    BackfillBegin {
        binding: u32,
        collection_name: &'a str,
    },

    /// A capture connector said that it completed its backfill of a binding.
    #[non_exhaustive]
    BackfillComplete {
        binding: u32,
        collection_name: &'a str,
    },

    /// A capture connector emitted more than `limit_bytes` of documents without
    /// a checkpoint. They commit ahead of the connector's state.
    #[non_exhaustive]
    OversizedCheckpoint { limit_bytes: u64 },
}

impl<'a> LogEvent<'a> {
    /// Build a [`LogEvent::SpecUpdated`] if this session's Apply is a genuine
    /// spec update: a prior spec must have been applied (`last_version` is
    /// empty on a task's first Apply, which is not an update), and its version
    /// must differ.
    pub fn spec_update(last_version: &'a str, next_version: &'a str) -> Option<Self> {
        if last_version.is_empty() || last_version == next_version {
            return None;
        }
        Some(LogEvent::SpecUpdated {
            last_version,
            next_version,
        })
    }

    /// Flatten this event into its canonical [`ops::Log`] — the single place
    /// events render as task-log lines.
    /// Returns `None` when the event surfaces nothing: a [`LogEvent::Persist`]
    /// carrying no connector-state delta (idempotent replays, ACK-only
    /// persists, startup checkpoint reconciliation), or a
    /// [`LogEvent::Applied`] which took no action.
    pub fn to_log(&self) -> Option<ops::Log> {
        let mut fields: Vec<(&str, bytes::Bytes)> = Vec::new();

        let (level, message) = match self {
            LogEvent::Persist { persist, .. } => {
                if persist.connector_patches_json.is_empty() {
                    return None;
                }
                // The patch payload is valid JSON (a tab-delimited JSON array;
                // see `crate::patches`), so it embeds verbatim.
                fields.push(("patches", persist.connector_patches_json.clone()));
                (ops::LogLevel::Debug, "persisted connector-state delta")
            }
            LogEvent::Applied {
                action_description, ..
            } => {
                if action_description.is_empty() {
                    return None;
                }
                fields.push((
                    "actionDescription",
                    json_field(&bounded(action_description)),
                ));
                (ops::LogLevel::Info, "connector applied")
            }
            LogEvent::SpecUpdated {
                last_version,
                next_version,
                ..
            } => {
                // These field names are snake_case, against this file's
                // camelCase convention, and the message is verbatim: V1 logs
                // this same line from `runtime::materialize::protocol`, and
                // operator queries over the ops journal must keep working
                // across the V1 -> V2 migration.
                fields.push(("last_version", json_field(last_version)));
                fields.push(("next_version", json_field(next_version)));
                (ops::LogLevel::Info, "applying updated task specification")
            }
            LogEvent::InferredSchema {
                collection_name,
                binding,
                schema,
                ..
            } => {
                // Field name is `collection_name` (not `collection`) because the
                // L1 inferred-schemas rollup keys off `$fields->>'collection_name'`
                // (see ops-catalog/data-plane-template.flow.yaml).
                fields.push(("collection_name", json_field(collection_name)));
                if let Some(binding) = binding {
                    fields.push(("binding", json_field(binding)));
                }
                fields.push(("schema", json_field(schema)));
                (ops::LogLevel::Info, "inferred schema updated")
            }
            LogEvent::TriggerRetry {
                trigger_index,
                attempt,
                max_attempts,
                error,
                ..
            } => {
                fields.push(("triggerIndex", json_field(trigger_index)));
                fields.push(("attempt", json_field(attempt)));
                fields.push(("maxAttempts", json_field(max_attempts)));
                fields.push(("error", json_field(&bounded(error))));
                (
                    ops::LogLevel::Warn,
                    "trigger webhook delivery failed (will retry)",
                )
            }
            LogEvent::BackfillBegin {
                binding,
                collection_name,
                ..
            } => {
                fields.push(("binding", json_field(binding)));
                fields.push(("collection", json_field(collection_name)));
                (ops::LogLevel::Info, "connector began a backfill")
            }
            LogEvent::BackfillComplete {
                binding,
                collection_name,
                ..
            } => {
                fields.push(("binding", json_field(binding)));
                fields.push(("collection", json_field(collection_name)));
                (ops::LogLevel::Info, "connector completed a backfill")
            }
            LogEvent::OversizedCheckpoint { limit_bytes, .. } => {
                fields.push(("limitBytes", json_field(limit_bytes)));
                (
                    ops::LogLevel::Warn,
                    "connector emitted too much data without a checkpoint, so documents \
                     commit ahead of its state and may be captured again if the \
                     task restarts (the connector should checkpoint more often)",
                )
            }
        };

        Some(ops::Log {
            meta: None,
            shard: None,
            timestamp: Some(proto_flow::as_timestamp(std::time::SystemTime::now())),
            level: level as i32,
            message: message.to_string(),
            fields_json_map: fields
                .into_iter()
                .map(|(key, value)| (key.to_string(), value))
                .collect(),
            spans: Vec::new(),
        })
    }
}

/// Bound text of external origin, such as a large DDL or HTTP response, which
/// could otherwise overflow the maximum ops-log line.
fn bounded(text: &str) -> &str {
    match text.char_indices().nth(1 << 18) {
        Some((idx, _)) => &text[..idx],
        None => text,
    }
}

fn json_field(value: &impl serde::Serialize) -> bytes::Bytes {
    serde_json::to_vec(value)
        .expect("event field always serializes")
        .into()
}

/// Opens a [`Logger`] for each leader / shard session. Held by the leader
/// [`Service`](crate::leader::Service) and shard [`Service`](crate::shard::Service),
/// which are monomorphized over it.
pub trait LoggerFactory: Clone + Send + Sync + 'static {
    /// Concrete per-session logger this factory produces.
    type Logger: Logger;

    /// Open a [`Logger`] of a session. `labeling` is of the shard `shard_id`,
    /// and names the task, its log level, and its ops-logs journal. The shard
    /// is authorized to append to that journal.
    fn open(&self, shard_id: &str, labeling: &ops::ShardLabeling) -> Self::Logger;
}

/// [`Logger`] whose [`log`](Logger::log) forwards to a `Fn(&ops::Log)`.
/// Events flatten through the default [`event`](Logger::event) into the same
/// `Fn`. The production shard install: the `Fn` is the task's encoded-JSON
/// log writer, so connector logs and runtime events both reach the task-log
/// file.
///
/// Records more verbose than the shared `log_level` are dropped: this seam
/// bypasses `tracing`, so it re-applies the same threshold (from the same
/// atomic) as [`TokioContext`](crate::TokioContext)'s tracing filter.
#[derive(Clone)]
pub struct FnLogger<F> {
    log_handler: F,
    log_level: Arc<AtomicI32>,
}

impl<F: Fn(&ops::Log) + Clone + Send + Sync + 'static> Logger for FnLogger<F> {
    async fn log(&self, log: ops::Log) -> anyhow::Result<()> {
        if log.level <= self.log_level.load(Ordering::Relaxed) {
            (self.log_handler)(&log)
        }
        Ok(())
    }
}

/// [`LoggerFactory`] producing [`FnLogger`]s. Each session's logger is a
/// clone of the wrapped log handler; the handler is shared, the per-session
/// logger is a cheap clone.
#[derive(Clone)]
pub struct FnLoggerFactory<F> {
    log_handler: F,
    log_level: Arc<AtomicI32>,
}

impl<F: Fn(&ops::Log) + Clone + Send + Sync + 'static> FnLoggerFactory<F> {
    pub fn new(log_handler: F, log_level: Arc<AtomicI32>) -> Self {
        Self {
            log_handler,
            log_level,
        }
    }
}

impl<F: Fn(&ops::Log) + Clone + Send + Sync + 'static> LoggerFactory for FnLoggerFactory<F> {
    type Logger = FnLogger<F>;

    fn open(&self, _shard_id: &str, _labeling: &ops::ShardLabeling) -> FnLogger<F> {
        FnLogger {
            log_handler: self.log_handler.clone(),
            log_level: self.log_level.clone(),
        }
    }
}

/// [`Logger`] rendering the log stream as tracing events
/// ([`ops::tracing_log_handler`]), for tests and local harnesses.
#[derive(Clone)]
pub struct TracingLogger;

impl Logger for TracingLogger {
    async fn log(&self, log: ops::Log) -> anyhow::Result<()> {
        ops::tracing_log_handler(&log);
        Ok(())
    }
}

/// [`LoggerFactory`] opening [`TracingLogger`]s.
#[derive(Clone)]
pub struct TracingLoggerFactory;

impl LoggerFactory for TracingLoggerFactory {
    type Logger = TracingLogger;

    fn open(&self, _shard_id: &str, _labeling: &ops::ShardLabeling) -> TracingLogger {
        TracingLogger
    }
}

/// Test [`Logger`] recording the task's stream at both of its layers, so a test
/// may assert at whichever one it means: every [`ops::Log`] sunk, and each
/// [`LogEvent::InferredSchema`] intercepted structurally as a widened
/// collection's `(name, most-recently-updated binding, rendered JSON Schema)`.
#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct RecordingLogger {
    pub logs: Arc<std::sync::Mutex<Vec<ops::Log>>>,
    pub inferences: Arc<std::sync::Mutex<Vec<(String, Option<usize>, String)>>>,
}

#[cfg(test)]
impl RecordingLogger {
    pub fn take_inferences(&self) -> Vec<(String, Option<usize>, String)> {
        std::mem::take(&mut *self.inferences.lock().unwrap())
    }
}

#[cfg(test)]
impl Logger for RecordingLogger {
    async fn log(&self, log: ops::Log) -> anyhow::Result<()> {
        self.logs.lock().unwrap().push(log);
        Ok(())
    }

    async fn event(&self, event: LogEvent<'_>) -> anyhow::Result<()> {
        if let LogEvent::InferredSchema {
            collection_name,
            binding,
            schema,
            ..
        } = &event
        {
            self.inferences.lock().unwrap().push((
                collection_name.to_string(),
                *binding,
                serde_json::to_string(schema).unwrap(),
            ));
        }
        match event.to_log() {
            Some(log) => self.log(log).await,
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn event_to_log_renderings() {
        // A Persist carrying no connector-state delta surfaces nothing.
        assert!(
            LogEvent::Persist {
                persist: &proto::Persist::default()
            }
            .to_log()
            .is_none()
        );
        // Nor does an Apply which took no action.
        assert!(
            LogEvent::Applied {
                action_description: ""
            }
            .to_log()
            .is_none()
        );

        let persist = proto::Persist {
            connector_patches_json: b"[{\"cursor\":\"abc\"}\t,{\"cursor\":\"def\"}\t]"
                .as_slice()
                .into(),
            ..Default::default()
        };
        let schema: schemars::Schema =
            serde_json::from_value(serde_json::json!({"type": "object"})).unwrap();
        let logs: Vec<serde_json::Value> = [
            LogEvent::Persist { persist: &persist },
            LogEvent::Applied {
                action_description: "create table \"foo\"",
            },
            LogEvent::SpecUpdated {
                last_version: "0000aaaa11112222",
                next_version: "0000bbbb33334444",
            },
            LogEvent::InferredSchema {
                collection_name: "acmeCo/collection",
                binding: Some(2),
                schema: &schema,
            },
            LogEvent::InferredSchema {
                collection_name: "acmeCo/collection",
                binding: None,
                schema: &schema,
            },
            LogEvent::TriggerRetry {
                trigger_index: 1,
                attempt: 2,
                max_attempts: 3,
                error: "HTTP 503 Service Unavailable: try later",
            },
            LogEvent::BackfillBegin {
                binding: 3,
                collection_name: "acmeCo/collection",
            },
            LogEvent::BackfillComplete {
                binding: 3,
                collection_name: "acmeCo/collection",
            },
            LogEvent::OversizedCheckpoint {
                limit_bytes: 536870912,
            },
        ]
        .iter()
        .map(|event| {
            let mut log = event.to_log().unwrap();
            log.timestamp = None; // Stabilize the snapshot.
            serde_json::to_value(&log).unwrap()
        })
        .collect();

        insta::assert_json_snapshot!(logs, @r#"
        [
          {
            "fields": {
              "patches": [
                {
                  "cursor": "abc"
                },
                {
                  "cursor": "def"
                }
              ]
            },
            "level": "debug",
            "message": "persisted connector-state delta"
          },
          {
            "fields": {
              "actionDescription": "create table \"foo\""
            },
            "level": "info",
            "message": "connector applied"
          },
          {
            "fields": {
              "last_version": "0000aaaa11112222",
              "next_version": "0000bbbb33334444"
            },
            "level": "info",
            "message": "applying updated task specification"
          },
          {
            "fields": {
              "binding": 2,
              "collection_name": "acmeCo/collection",
              "schema": {
                "type": "object"
              }
            },
            "level": "info",
            "message": "inferred schema updated"
          },
          {
            "fields": {
              "collection_name": "acmeCo/collection",
              "schema": {
                "type": "object"
              }
            },
            "level": "info",
            "message": "inferred schema updated"
          },
          {
            "fields": {
              "attempt": 2,
              "error": "HTTP 503 Service Unavailable: try later",
              "maxAttempts": 3,
              "triggerIndex": 1
            },
            "level": "warn",
            "message": "trigger webhook delivery failed (will retry)"
          },
          {
            "fields": {
              "binding": 3,
              "collection": "acmeCo/collection"
            },
            "level": "info",
            "message": "connector began a backfill"
          },
          {
            "fields": {
              "binding": 3,
              "collection": "acmeCo/collection"
            },
            "level": "info",
            "message": "connector completed a backfill"
          },
          {
            "fields": {
              "limitBytes": 536870912
            },
            "level": "warn",
            "message": "connector emitted too much data without a checkpoint, so documents commit ahead of its state and may be captured again if the task restarts (the connector should checkpoint more often)"
          }
        ]
        "#);
    }

    #[tokio::test]
    async fn fn_logger_filters_by_level() {
        let sink = Arc::new(std::sync::Mutex::new(Vec::<(i32, String)>::new()));
        let level = Arc::new(AtomicI32::new(ops::LogLevel::Info as i32));

        let factory = {
            let sink = sink.clone();
            FnLoggerFactory::new(
                move |log: &ops::Log| sink.lock().unwrap().push((log.level, log.message.clone())),
                level.clone(),
            )
        };
        let logger = factory.open("", &Default::default());

        let record = |lvl: ops::LogLevel, msg: &str| ops::Log {
            meta: None,
            shard: None,
            timestamp: None,
            level: lvl as i32,
            message: msg.to_string(),
            fields_json_map: Default::default(),
            spans: Vec::new(),
        };

        // At Info: Warn and Info surface; Debug and Trace are dropped.
        logger
            .log(record(ops::LogLevel::Warn, "warn"))
            .await
            .unwrap();
        logger
            .log(record(ops::LogLevel::Info, "info"))
            .await
            .unwrap();
        logger
            .log(record(ops::LogLevel::Debug, "debug"))
            .await
            .unwrap();
        logger
            .log(record(ops::LogLevel::Trace, "trace"))
            .await
            .unwrap();

        // A Debug Persist event flows through `event()`, likewise dropped at Info.
        let persist = proto::Persist {
            connector_patches_json: b"[{\"cursor\":\"abc\"}\t]".as_slice().into(),
            ..Default::default()
        };
        logger
            .event(LogEvent::Persist { persist: &persist })
            .await
            .unwrap();

        // Lowering the level to Debug surfaces the same Persist event.
        level.store(ops::LogLevel::Debug as i32, Ordering::Relaxed);
        logger
            .event(LogEvent::Persist { persist: &persist })
            .await
            .unwrap();

        let got = sink.lock().unwrap().clone();
        assert_eq!(
            got,
            vec![
                (ops::LogLevel::Warn as i32, "warn".to_string()),
                (ops::LogLevel::Info as i32, "info".to_string()),
                (
                    ops::LogLevel::Debug as i32,
                    "persisted connector-state delta".to_string()
                ),
            ]
        );
    }
}
