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
//!   breadcrumb rings, an admin dashboard. Records meant for the user belong
//!   here. Ad-hoc `tracing::*` diagnostics reach a task's logs only where its
//!   [`Logger::subscriber`] sends them there, as a production shard's does.
//! - From [`Publisher`], which emits the task's *data* (captured / derived
//!   collection documents). A [`Logger`] reports *about* the runtime, not
//!   the data it moves.
//!
//! The seam is generic, not dynamic: each leader / shard `Service` is
//! monomorphized over its concrete [`LoggerFactory`]. Every real installation
//! is an `ops::Log` sink, differing only in where logs go:
//!
//! - Production shards install a [`TaskLoggerFactory`] wrapping the task's
//!   encoded-JSON log writer: connector logs, flattened events, and the
//!   `tracing` events of the shard's stream all land in the task-log file,
//!   which the Go runtime forwards to the task's ops-log journal.
//! - Leaders and unit tests install [`TracingLoggerFactory`], which renders
//!   logs as tracing events (sidecar stderr / journald). The leader sidecar's
//!   tracing is *not* yet forwarded to task ops-logs; bridging that gap is an
//!   Logger whose [`log`](Logger::log) publishes to the task's ops journal
//!   asynchronously — a later change that needs only that one method.
//! - `flowctl preview` installs a Logger that intercepts the events it
//!   renders to stdout ([`LogEvent::Persist`], [`LogEvent::Applied`]) and flattens
//!   the rest to its chosen log handler.
//!
//! [`Publisher`]: crate::Publisher
//! [`ShuffleSession`]: crate::ShuffleSession

use crate::proto;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};

/// The sink for a task's log and event stream, obtained from a
/// [`LoggerFactory`]. A leader opens one per session, and a shard opens one per
/// controller stream. Cheap to clone (the connector log pump holds its own handle).
///
/// Every method is synchronous and off the hot path; any async publication is
/// the implementation's internal concern (a background drain), never an `await`
/// at the call site.
pub trait Logger: Clone + Send + Sync + 'static {
    /// Sink one log of the task's log stream: a connector log line, or a
    /// runtime [`LogEvent`] flattened through [`LogEvent::to_log`]. Required (no
    /// default) so no installer silently drops the stream.
    fn log(&self, log: &ops::Log);

    /// Report a structured runtime [`LogEvent`]. The default flattens it into its
    /// canonical log record and sinks it through [`log`](Logger::log) —
    /// override only to intercept events structurally, and delegate unhandled
    /// events to [`LogEvent::to_log`] to preserve their log-line rendering.
    fn event(&self, event: LogEvent<'_>) {
        if let Some(log) = event.to_log() {
            self.log(&log);
        }
    }

    /// Set the most verbose level which this Logger, its clones, and its
    /// [`subscriber`](Logger::subscriber) pass. A shard calls this as each
    /// session Joins, with the level of the task's labels. An undefined level
    /// changes nothing. The default ignores every level, for Loggers which don't
    /// filter by the task's.
    fn set_level(&self, _level: ops::LogLevel) {}

    /// The subscriber of `tracing` events raised while serving this Logger's
    /// stream. The default is the caller's current subscriber.
    fn subscriber(&self) -> tracing::Dispatch {
        tracing::dispatcher::get_default(tracing::Dispatch::clone)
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
    /// Returns `None` when the event surfaces nothing (a [`LogEvent::Persist`]
    /// carrying no connector-state delta: idempotent replays, ACK-only
    /// persists, startup checkpoint reconciliation).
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
                // Action descriptions can be very long (e.g. a large DDL) and
                // could overflow the maximum ops-log line without bounding.
                let action = match action_description.char_indices().nth(1 << 18) {
                    Some((idx, _)) => &action_description[..idx],
                    None => *action_description,
                };
                fields.push(("actionDescription", json_field(&action)));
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

fn json_field(value: &impl serde::Serialize) -> bytes::Bytes {
    serde_json::to_vec(value)
        .expect("event field always serializes")
        .into()
}

/// Opens a [`Logger`] for each leader session or shard stream. Held by the leader
/// [`Service`](crate::leader::Service) and shard [`Service`](crate::shard::Service),
/// which are monomorphized over it.
pub trait LoggerFactory: Clone + Send + Sync + 'static {
    /// Concrete logger this factory produces.
    type Logger: Logger;

    /// Open a [`Logger`] bound to the given task. `task_name` identifies the
    /// task whose logs (and, in the future, ops-log journal) the logger
    /// sinks; the `Fn` and tracing loggers ignore it.
    fn open(&self, task_name: &str) -> Self::Logger;
}

/// [`Logger`] which forwards every record, connector logs and flattened events
/// alike, to a `Fn(&ops::Log)`. It's also the [`LoggerFactory`] of its clones.
#[derive(Clone)]
pub struct FnLogger<F>(pub F);

impl<F: Fn(&ops::Log) + Clone + Send + Sync + 'static> Logger for FnLogger<F> {
    fn log(&self, log: &ops::Log) {
        (self.0)(log)
    }
}

impl<F: Fn(&ops::Log) + Clone + Send + Sync + 'static> LoggerFactory for FnLogger<F> {
    type Logger = Self;

    fn open(&self, _task_name: &str) -> Self {
        self.clone()
    }
}

/// [`Logger`] of a production shard's stream. Connector logs, runtime events,
/// and the stream's `tracing` events all forward to one `Fn(&ops::Log)`, and
/// are filtered by one level. That level belongs to the stream, so streams
/// which share a tokio runtime don't change one another's.
#[derive(Clone)]
pub struct TaskLogger<F> {
    log_handler: F,
    log_level: Arc<AtomicI32>,
    subscriber: tracing::Dispatch,
}

impl<F: Fn(&ops::Log) + Clone + Send + Sync + 'static> Logger for TaskLogger<F> {
    // This path bypasses `tracing`, so it applies the subscriber's threshold itself.
    fn log(&self, log: &ops::Log) {
        if log.level <= self.log_level.load(Ordering::Relaxed) {
            (self.log_handler)(log)
        }
    }

    fn set_level(&self, level: ops::LogLevel) {
        if level != ops::LogLevel::UndefinedLevel {
            self.log_level.store(level as i32, Ordering::Relaxed);
        }
    }

    fn subscriber(&self) -> tracing::Dispatch {
        self.subscriber.clone()
    }
}

/// [`LoggerFactory`] producing [`TaskLogger`]s, which share its log handler.
/// Each begins at `initial_level`, which holds until its first session Joins.
#[derive(Clone)]
pub struct TaskLoggerFactory<F> {
    log_handler: F,
    initial_level: ops::LogLevel,
}

impl<F: Fn(&ops::Log) + Clone + Send + Sync + 'static> TaskLoggerFactory<F> {
    pub fn new(log_handler: F, initial_level: ops::LogLevel) -> Self {
        Self {
            log_handler,
            initial_level,
        }
    }
}

impl<F: Fn(&ops::Log) + Clone + Send + Sync + 'static> LoggerFactory for TaskLoggerFactory<F> {
    type Logger = TaskLogger<F>;

    fn open(&self, _task_name: &str) -> TaskLogger<F> {
        let log_level = Arc::new(AtomicI32::new(self.initial_level as i32));

        TaskLogger {
            subscriber: crate::subscriber::new(self.log_handler.clone(), log_level.clone()),
            log_handler: self.log_handler.clone(),
            log_level,
        }
    }
}

/// [`Logger`] rendering the log stream as tracing events
/// ([`ops::tracing_log_handler`]). Installed by leaders — whose logs surface on
/// sidecar stderr until the async ops-log publishing Logger exists — and by
/// unit tests.
#[derive(Clone)]
pub struct TracingLogger;

impl Logger for TracingLogger {
    fn log(&self, log: &ops::Log) {
        ops::tracing_log_handler(log);
    }
}

/// [`LoggerFactory`] opening [`TracingLogger`]s. The default install for
/// the leader `Service`.
#[derive(Clone)]
pub struct TracingLoggerFactory;

impl LoggerFactory for TracingLoggerFactory {
    type Logger = TracingLogger;

    fn open(&self, _task_name: &str) -> TracingLogger {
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
    fn log(&self, log: &ops::Log) {
        self.logs.lock().unwrap().push(log.clone());
    }

    fn event(&self, event: LogEvent<'_>) {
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
        if let Some(log) = event.to_log() {
            self.log(&log);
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
          }
        ]
        "#);
    }

    #[test]
    fn task_logger_filters_by_level() {
        let sink = Arc::new(std::sync::Mutex::new(Vec::<(i32, String)>::new()));

        let factory = {
            let sink = sink.clone();
            TaskLoggerFactory::new(
                move |log: &ops::Log| sink.lock().unwrap().push((log.level, log.message.clone())),
                ops::LogLevel::Info,
            )
        };
        let logger = factory.open("acmeCo/task");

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
        logger.log(&record(ops::LogLevel::Warn, "warn"));
        logger.log(&record(ops::LogLevel::Info, "info"));
        logger.log(&record(ops::LogLevel::Debug, "debug"));
        logger.log(&record(ops::LogLevel::Trace, "trace"));

        // A Debug Persist event flows through `event()`, likewise dropped at Info.
        let persist = proto::Persist {
            connector_patches_json: b"[{\"cursor\":\"abc\"}\t]".as_slice().into(),
            ..Default::default()
        };
        logger.event(LogEvent::Persist { persist: &persist });

        // Lowering the level to Debug surfaces the same Persist event.
        logger.set_level(ops::LogLevel::Debug);
        logger.event(LogEvent::Persist { persist: &persist });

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

    /// Spans outlive a poll of the stream which made them. A runtime drops an
    /// aborted stream outside of its subscriber, and a transport shared between
    /// streams holds the span of its caller.
    #[test]
    fn span_of_one_logger_closes_under_another() {
        let factory = TaskLoggerFactory::new(|_: &ops::Log| (), ops::LogLevel::Debug);
        let (a, b) = (factory.open("acmeCo/a"), factory.open("acmeCo/b"));

        let child = tracing::dispatcher::with_default(&a.subscriber(), || {
            tracing::info_span!("parent").in_scope(|| tracing::debug_span!("child"))
        });
        assert!(!child.is_none());
        tracing::dispatcher::with_default(&b.subscriber(), || std::mem::drop(child));
    }
}
