use crate::fsm;
use anyhow::Context;
use proto_gazette::{broker, recoverylog};
use std::sync::{Arc, Mutex};

/// Recorder records file operations into a recovery log.
///
/// Its recording methods are called by RocksDB's threads, just after each
/// operation succeeds. They buffer the operation, and a background task appends
/// buffered operations to the log in order. `sync` blocks until all of them
/// have committed.
///
/// A Recorder which can't go on is *faulted*: an operation wasn't consistent
/// with those before it, an append failed (as when another process has fenced
/// the log), or its owner called `fault`. It then starts no further append, and
/// every further call returns the fault, which fails the database. What did
/// commit is a prefix of the recording, from which a Player recovers.
///
/// Appends are retried for as long as the log is unavailable, and operations and
/// syncs may block all the while. An owner which gives up on the database must
/// call `fault`, which ends those waits, and only then close it.
///
/// Methods which block must not be called from an async context. They wait for
/// the background task, which may need the calling thread to make progress.
pub struct Recorder {
    /// Absolute directory of the recorded files.
    dir: std::path::PathBuf,
    shared: Arc<Shared>,
    /// Total bytes of the recording which have committed.
    /// Closed when the append task ends, which is always with a fault.
    committed: tokio::sync::watch::Receiver<u64>,
    append_task: tokio::task::AbortHandle,
}

struct Shared {
    recording: Mutex<Recording>,
    /// Notified when `recording` has pending bytes, or a fault.
    changed: tokio::sync::Notify,
}

struct Recording {
    fsm: fsm::Fsm,
    /// Framed operations which aren't yet handed to the Appender.
    pending: bytes::BytesMut,
    /// Total bytes ever recorded, including `pending`.
    recorded: u64,
    fault: Option<String>,
}

impl Shared {
    /// Lock the recording. A panic while it was locked may have left it
    /// inconsistent, so that's a fault.
    fn lock(&self) -> std::sync::MutexGuard<'_, Recording> {
        self.recording.lock().unwrap_or_else(|poisoned| {
            self.recording.clear_poison();
            let mut recording = poisoned.into_inner();
            recording.set_fault(&anyhow::anyhow!("recorder panicked"));
            recording
        })
    }
}

impl Recording {
    fn check(&self) -> anyhow::Result<()> {
        match &self.fault {
            Some(fault) => Err(anyhow::anyhow!("recorder has faulted: {fault}")),
            None => Ok(()),
        }
    }

    fn set_fault(&mut self, err: &anyhow::Error) {
        // Later errors only follow from the first.
        if self.fault.is_none() {
            self.fault = Some(format!("{err:#}"));
        }
        self.pending = bytes::BytesMut::new();
    }
}

impl Recorder {
    /// Recorded bytes which may be awaiting commit before operations block.
    /// An operation is buffered before it blocks, so each calling thread may
    /// exceed this by one operation.
    const MAX_UNCOMMITTED: u64 = 2 * publisher::Appender::BUFFER_FLUSH_THRESHOLD as u64;

    /// Continue the recording of `state`, of files under the absolute `dir`.
    /// Appends require that the log's registers match `fence`.
    ///
    /// Must be called within the tokio runtime which is to drive appends.
    pub fn new(
        client: gazette::journal::Client,
        dir: std::path::PathBuf,
        fence: broker::LabelSet,
        state: fsm::State,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(dir.is_absolute(), "directory {dir:?} is not absolute");

        let appender = publisher::Appender::new(client, state.hints.log.clone())
            .with_check_registers(broker::LabelSelector {
                include: Some(fence),
                exclude: None,
            });
        let shared = Arc::new(Shared {
            recording: Mutex::new(Recording {
                fsm: fsm::Fsm::new(state)?,
                pending: bytes::BytesMut::new(),
                recorded: 0,
                fault: None,
            }),
            changed: tokio::sync::Notify::new(),
        });
        let (committed_tx, committed) = tokio::sync::watch::channel(0);
        let append_task =
            tokio::spawn(append_loop(shared.clone(), appender, committed_tx)).abort_handle();

        Ok(Self {
            dir,
            shared,
            committed,
            append_task,
        })
    }

    /// Record the creation or truncation of the file at `path`,
    /// and return its Fnode.
    pub fn create(&self, path: &str) -> anyhow::Result<i64> {
        self.record(|fsm, out| fsm.create(self.relative(path)?, out))
    }

    /// Record a write of `data` at `offset` of `fnode`.
    pub fn write(&self, fnode: i64, offset: i64, data: &[u8]) -> anyhow::Result<()> {
        self.record(|fsm, out| fsm.write(fnode, offset, data, out))
    }

    /// Record a hard link of the file at `src` to `target`.
    pub fn link(&self, src: &str, target: &str) -> anyhow::Result<()> {
        self.record(|fsm, out| fsm.link(&self.relative(src)?, self.relative(target)?, out))
    }

    /// Record a rename of the file at `src` to `target`.
    pub fn rename(&self, src: &str, target: &str) -> anyhow::Result<()> {
        self.record(|fsm, out| {
            let relative = self.relative(target)?;
            let property = fsm::is_property(&relative)
                .then(|| std::fs::read_to_string(target))
                .transpose()
                .with_context(|| format!("reading property {target:?}"))?;

            fsm.rename(&self.relative(src)?, relative, property, out)
        })
    }

    /// Record the removal of the file at `path`.
    pub fn remove(&self, path: &str) -> anyhow::Result<()> {
        self.record(|fsm, out| fsm.unlink(&self.relative(path)?, out))
    }

    /// Block until every operation recorded so far has committed to the log.
    /// If they already have, it doesn't check whether the log was since fenced.
    pub fn sync(&self) -> anyhow::Result<()> {
        let recorded = {
            let recording = self.shared.lock();
            recording.check()?;
            recording.recorded
        };
        futures::executor::block_on(self.await_commit(recorded))
    }

    /// Hints from which a Player rebuilds the recorded files, returned once
    /// every operation they reference has committed to the log. As with `sync`,
    /// the log may since have been fenced. Go checks that before it stores them.
    pub async fn hints(&self) -> anyhow::Result<recoverylog::FsmHints> {
        let (hints, recorded) = {
            let recording = self.shared.lock();
            recording.check()?;
            (recording.fsm.hints(), recording.recorded)
        };
        self.await_commit(recorded).await?;
        Ok(hints)
    }

    /// Fault this Recorder with `err`, unless it already has.
    pub fn fault(&self, err: &anyhow::Error) {
        self.shared.lock().set_fault(err);
        self.shared.changed.notify_one();
    }

    fn record<T>(
        &self,
        op: impl FnOnce(&mut fsm::Fsm, &mut bytes::BytesMut) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let (out, recorded) = {
            let mut recording = self.shared.lock();
            recording.check()?;

            let Recording { fsm, pending, .. } = &mut *recording;
            let before = pending.len();
            let result = op(fsm, pending);

            // Notified on success or failure, and while other calls are locked out.
            self.shared.changed.notify_one();
            match result {
                Ok(out) => {
                    recording.recorded += (recording.pending.len() - before) as u64;
                    (out, recording.recorded)
                }
                Err(err) => {
                    recording.set_fault(&err);
                    return Err(err);
                }
            }
        };

        if let Some(target) = recorded.checked_sub(Self::MAX_UNCOMMITTED) {
            futures::executor::block_on(self.await_commit(target))?;
        }
        Ok(out)
    }

    async fn await_commit(&self, target: u64) -> anyhow::Result<()> {
        let mut committed = self.committed.clone();
        let result = committed.wait_for(|committed| *committed >= target).await;

        if result.is_err() {
            self.shared.lock().check()?;
            // The task ends without a fault only if its runtime has shut down.
            anyhow::bail!("recorder's append task was cancelled");
        }
        Ok(())
    }

    /// Map an absolute `path` to one which is relative to the recorded
    /// directory, rooted by "/" and without empty components.
    fn relative(&self, path: &str) -> anyhow::Result<String> {
        let relative = std::path::Path::new(path)
            .strip_prefix(&self.dir)
            .with_context(|| format!("{path:?} is not within directory {:?}", self.dir))?;

        let mut out = String::new();
        for component in relative.components() {
            let std::path::Component::Normal(name) = component else {
                anyhow::bail!("{path:?} is not a normalized path");
            };
            out.push('/');
            out.push_str(name.to_str().expect("path was a str"));
        }
        anyhow::ensure!(!out.is_empty(), "{path:?} is the recorded directory");
        Ok(out)
    }
}

impl Drop for Recorder {
    fn drop(&mut self) {
        self.append_task.abort();
    }
}

/// Append recorded operations until the Recorder faults.
/// Dropping `committed` then wakes everything which awaits a commit.
async fn append_loop(
    shared: Arc<Shared>,
    mut appender: publisher::Appender,
    committed: tokio::sync::watch::Sender<u64>,
) {
    let mut appended = 0;
    loop {
        {
            let mut recording = shared.lock();
            if recording.fault.is_some() {
                return;
            }
            std::mem::swap(&mut appender.buffer, &mut recording.pending);
        }
        if appender.buffer.is_empty() {
            shared.changed.notified().await;
            continue;
        }
        appended += appender.buffer.len() as u64;

        // A stalled append is retried for as long as it takes, but a fault ends it.
        let result = {
            let mut flush = std::pin::pin!(appender.flush());
            loop {
                tokio::select! {
                    result = &mut flush => break result,
                    () = shared.changed.notified() => {
                        let recording = shared.lock();
                        if recording.fault.is_some() {
                            return;
                        }
                    }
                }
            }
        };
        let mut recording = shared.lock();
        match result {
            Ok(response) => {
                let end = response.commit.map(|commit| commit.end).unwrap_or_default();
                recording.fsm.set_write_head(end);
            }
            Err(status) => {
                let err = anyhow::anyhow!(status)
                    .context(format!("appending to recovery log {}", appender.journal()));
                recording.set_fault(&err);
                return;
            }
        }
        committed.send_replace(appended);
    }
}

#[cfg(test)]
pub(crate) mod test {
    use super::*;

    /// A Recorder of an empty log, whose broker can't be reached.
    pub(crate) fn unreachable_recorder() -> Recorder {
        let client = gazette::journal::Client::new(
            "http://127.0.0.1:1".to_string(),
            gazette::journal::Client::new_fragment_client(),
            Default::default(),
            gazette::Router::new("local"),
        );
        let state = fsm::State {
            hints: recoverylog::FsmHints {
                log: "recovery/acmeCo/task".to_string(),
                ..Default::default()
            },
            links: Default::default(),
            next_seq_no: 1,
            next_checksum: 0,
            author: 1234,
            write_head: 0,
        };
        Recorder::new(client, "/files".into(), Default::default(), state).unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_fault_ends_waits_and_further_operations() {
        let recorder = Arc::new(unreachable_recorder());
        recorder.create("/files/one").unwrap();

        // Syncs wait for an append which can't complete.
        let syncs: Vec<_> = (0..4)
            .map(|_| {
                let recorder = recorder.clone();
                std::thread::spawn(move || recorder.sync())
            })
            .collect();
        // Writes block once too much is uncommitted.
        let (written_tx, written_rx) = std::sync::mpsc::channel();
        let writer = {
            let recorder = recorder.clone();
            std::thread::spawn(move || {
                loop {
                    recorder.write(1, 0, &[0; 1 << 20])?;
                    written_tx.send(()).unwrap();
                }
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(syncs.iter().all(|sync| !sync.is_finished()));
        assert_eq!(written_rx.try_iter().count(), 15);

        let mut outcomes = vec![recorder.remove("/files/two").unwrap_err()];
        for sync in syncs.into_iter().chain([writer]) {
            outcomes.push(sync.join().unwrap().unwrap_err());
        }
        outcomes.push(recorder.sync().unwrap_err());
        outcomes.push(recorder.create("/files/three").unwrap_err());
        outcomes.push(recorder.hints().await.unwrap_err());

        let mut outcomes: Vec<_> = outcomes.iter().map(|err| format!("{err:#}")).collect();
        outcomes.dedup();
        insta::assert_debug_snapshot!(outcomes);
    }

    #[tokio::test]
    async fn relative_paths() {
        let recorder = unreachable_recorder();
        let outcomes = [
            "/files/one",
            "/files//nested/./two",
            "/files/../three",
            "/files",
            "/files-other/four",
            "five",
        ]
        .map(|path| {
            (
                path,
                recorder.relative(path).map_err(|err| format!("{err:#}")),
            )
        });

        insta::assert_debug_snapshot!(outcomes);
    }
}
