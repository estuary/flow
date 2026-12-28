//! Production [`Logger`]: publishes a task's log stream to its ops-logs journal.
//!
//! Each [`JournalLogger`] has a spawned task which drains its queue into a
//! [`publisher::Publisher`] of the one journal. The task ends once every clone
//! of its Logger has dropped and its queue is appended. Await
//! [`JournalLoggerFactory::drained`] before a runtime stops, or the last logs of
//! its sessions are lost.

use crate::logger::{Logger, LoggerFactory};
use proto_gazette::uuid;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use tokio::sync::mpsc;

/// Bytes of logs which a Logger may queue. Further logs are dropped and counted,
/// so that a stalled journal can't hold up the task or exhaust memory.
const MAX_QUEUED_BYTES: usize = 1 << 23; // 8 MB.

/// Value of a shard's `logs_journal` label which directs task logs to this
/// process's own, for contexts that have no ops journals.
const LOCAL_JOURNAL: &str = "local";

/// Field which a connector sets to `true` to also have its log line forwarded
/// to this process's own logs.
const OBSERVABLE_FIELD: &str = "observable";

#[derive(Clone)]
pub struct JournalLoggerFactory {
    client_factory: gazette::journal::ClientFactory,
    drains: tokio_util::task::TaskTracker,
}

impl JournalLoggerFactory {
    pub fn new(client_factory: gazette::journal::ClientFactory) -> Self {
        Self {
            client_factory,
            drains: Default::default(),
        }
    }

    /// Resolve once every opened Logger has dropped and its logs are appended.
    pub async fn drained(&self) {
        self.drains.close();
        self.drains.wait().await
    }
}

impl LoggerFactory for JournalLoggerFactory {
    type Logger = JournalLogger;

    fn open(&self, shard_id: &str, labeling: &ops::ShardLabeling) -> JournalLogger {
        let queue = (labeling.logs_journal != LOCAL_JOURNAL).then(|| {
            let (tx, rx) = mpsc::unbounded_channel();
            let queued_bytes = Arc::new(AtomicUsize::new(0));
            let dropped = Arc::new(AtomicU64::new(0));

            self.drains.spawn(drain(
                self.client_factory.clone(),
                shard_id.to_string(),
                labeling.logs_journal.clone(),
                rx,
                queued_bytes.clone(),
                dropped.clone(),
            ));
            Queue {
                tx,
                queued_bytes,
                dropped,
            }
        });

        JournalLogger {
            level: labeling.log_level,
            shard: Arc::new(shard_ref(labeling)),
            queue,
        }
    }
}

#[derive(Clone)]
pub struct JournalLogger {
    level: i32,
    shard: Arc<ops::ShardRef>,
    queue: Option<Queue>,
}

#[derive(Clone)]
struct Queue {
    tx: mpsc::UnboundedSender<(ops::Log, usize)>,
    queued_bytes: Arc<AtomicUsize>,
    dropped: Arc<AtomicU64>,
}

impl Logger for JournalLogger {
    fn log(&self, log: &ops::Log) {
        if log.level > self.level {
            return;
        }
        let observable = log
            .fields_json_map
            .get(OBSERVABLE_FIELD)
            .is_some_and(|value| value.as_ref() == b"true");

        if observable || self.queue.is_none() {
            let _guard = tracing::info_span!("task", name = self.shard.name).entered();
            ops::tracing_log_handler(log);
        }
        let Some(queue) = &self.queue else { return };

        let size = prost::Message::encoded_len(log);
        if queue.queued_bytes.fetch_add(size, Ordering::Relaxed) + size > MAX_QUEUED_BYTES {
            queue.queued_bytes.fetch_sub(size, Ordering::Relaxed);
            queue.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let log = ops::Log {
            meta: Some(ops::Meta::default()),
            shard: Some(self.shard.as_ref().clone()),
            ..log.clone()
        };
        _ = queue.tx.send((log, size));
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

async fn drain(
    client_factory: gazette::journal::ClientFactory,
    shard_id: String,
    journal: String,
    mut rx: mpsc::UnboundedReceiver<(ops::Log, usize)>,
    queued_bytes: Arc<AtomicUsize>,
    dropped: Arc<AtomicU64>,
) {
    let open = || {
        publisher::Publisher::new(
            shard_id.clone(),
            vec![publisher::Target::for_fixed_journal(&journal)],
            client_factory.clone(),
            crate::new_producer(),
            uuid::Clock::zero(),
        )
    };
    let mut publisher = open();
    let mut backoff = std::time::Duration::from_millis(100);
    let mut batch = Vec::new();

    while rx.recv_many(&mut batch, 1024).await != 0 {
        let bytes: usize = batch.iter().map(|(_, size)| size).sum();

        // A Publisher's failure is terminal, and it retries transient errors
        // itself. Drop this batch, and begin again with a new one.
        if let Err(status) = append(&mut publisher, &mut batch, &dropped).await {
            tracing::warn!(journal, %status, "failed to append task logs");
            publisher = open();
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(std::time::Duration::from_secs(10));
        } else {
            backoff = std::time::Duration::from_millis(100);
        }
        batch.clear();
        queued_bytes.fetch_sub(bytes, Ordering::Relaxed);
    }
}

async fn append(
    publisher: &mut publisher::Publisher,
    batch: &mut Vec<(ops::Log, usize)>,
    dropped: &AtomicU64,
) -> tonic::Result<()> {
    let dropped = dropped.swap(0, Ordering::Relaxed);
    if let Some((last, _)) = batch.last()
        && dropped != 0
    {
        let notice = ops::Log {
            level: ops::LogLevel::Warn as i32,
            message: "task logs were dropped, as they arrived faster than they could be written"
                .to_string(),
            fields_json_map: [("dropped".to_string(), dropped.to_string().into())].into(),
            spans: Vec::new(),
            ..last.clone()
        };
        batch.push((notice, 0));
    }

    publisher.update_clock();
    for (mut log, _) in batch.drain(..) {
        publisher
            .enqueue(
                |uuid| {
                    log.meta = Some(ops::Meta {
                        uuid: uuid.to_string(),
                    });
                    let log = serde_json::to_value(&log)
                        .map_err(|err| tonic::Status::internal(format!("encoding log: {err}")))?;
                    Ok((0, log))
                },
                uuid::Flags::OUTSIDE_TXN,
            )
            .await?;
    }
    publisher.flush().await
}
