//! HeadFSM and TailFSM: capture transaction policy.
//!
//! Captures don't have a leader RPC. The shard actor directly presents
//! connector responses and local IO completions to these FSMs, and maps emitted
//! `Action`s into combiner, publisher, persistence, and connector operations.
//!
//! HeadFSM drives the currently-accumulating combiner:
//!   Stop <- Idle <-> Extend
//!
//! TailFSM drives an accumulated transaction towards commit after rotation:
//!   Begin -> Drain -> WriteStats -> Persist -> Recover -> (Acknowledge) -> WriteIntents -> Done
//!
//! Head and Tail are pipelined: while Tail commits transaction K, Head
//! accumulates K+1 into the other combiner. A transaction therefore batches
//! whatever connector output arrives during the prior transaction's Tail. Head
//! can only Rotate (close K+1) once Tail is Done, so at most one transaction is
//! ever in the Tail.
//!
//! The single Persist commits the transaction: it durably records the ACK
//! intents (so a crash before journal-append is recoverable) and the connector
//! state. Documents become visible once WriteIntents appends those ACKs to
//! their journals.
//!
//! Recover is the post-commit handoff: it acknowledges committed checkpoints
//! and hands the ACK intents to WriteIntents. The Tail passes through it after
//! every Persist, and also starts there — seeded with intents recovered from
//! RocksDB — so a prior session that committed but crashed before its
//! WriteIntents completes that interrupted commit before new work begins.
//!
//! Acknowledge is visited only for connectors that requested explicit
//! acknowledgements; others step from Recover straight to WriteIntents.
//!
//! Captured and SourcedSchema messages begin or continue a connector checkpoint
//! sequence, while Checkpoint completes it. Head closes only at sequence
//! boundaries unless it must inject a synthetic checkpoint to enforce the hard
//! transaction byte bound.

use super::Task;
use crate::leader::close_policy;
use crate::proto;
use proto_flow::capture;
use proto_gazette::uuid;
use std::collections::BTreeMap;
use std::time::Duration;

/// A backfill message observed within an isolated connector checkpoint.
#[derive(Debug, Clone, Copy)]
pub enum BackfillMessage {
    /// A backfill is beginning for `binding`.
    BackfillBegin { binding: u32 },
    /// A backfill has completed for `binding`.
    BackfillComplete { binding: u32 },
}

/// Per-transaction aggregated state threaded through Head/Tail FSMs.
#[derive(Debug, Default, Clone)]
pub struct Extents {
    // A backfill message observed in this transaction.
    pub backfill: Option<BackfillMessage>,
    // Are the downstream `backfill` truncation-control effects being suppressed?
    backfill_suppressed: bool,
    // Sparse per-binding map of bindings have changed extents in this transaction.
    bindings: BTreeMap<u32, BindingExtents>,
    // Total number of captured connector document bytes of this transaction.
    captured_bytes: u64,
    // Total number of captured connector documents of this transaction.
    captured_docs: u64,
    // Number of connector checkpoints included in this transaction.
    checkpoints: u32,
    // Clock at which the transaction began to close (set on Rotate).
    close: uuid::Clock,
    // Clock at which the transaction opened (its first connector message).
    open: uuid::Clock,
    // Per-binding shapes folded from transaction SourcedSchema messages.
    // A binding may receive several SourcedSchema; they union.
    sourced_schemas: BTreeMap<u32, doc::Shape>,
    // Was a synthetic checkpoint injected due to hard-bound violation?
    pub synthetic_checkpoint: bool,
}

#[derive(Debug, Default, Clone)]
pub struct BindingExtents {
    // Measures of documents captured by the connector.
    captured: ops::proto::stats::DocsAndBytes,
    // Measures of documents drained from the combiner.
    drained: ops::proto::stats::DocsAndBytes,
}

/// Received but unprocessed connector output.
#[derive(Debug, Default)]
pub enum ConnectorRx {
    /// We're awaiting further connector output.
    #[default]
    Pending,
    /// Connector emitted a Captured document.
    Captured(capture::response::Captured),
    /// Connector emitted a Checkpoint.
    Checkpoint(capture::response::Checkpoint),
    /// Connector emitted a SourcedSchema.
    SourcedSchema { binding: u32, shape: doc::Shape },
    /// Connector signaled a backfill message (begin or complete).
    Backfill(BackfillMessage),
    /// Connector closed its output stream.
    Eof,
}

impl ConnectorRx {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Pending => "Pending",
            Self::Captured(_) => "Captured",
            Self::Checkpoint(_) => "Checkpoint",
            Self::SourcedSchema { .. } => "SourcedSchema",
            Self::Backfill(BackfillMessage::BackfillBegin { .. }) => "BackfillBegin",
            Self::Backfill(BackfillMessage::BackfillComplete { .. }) => "BackfillComplete",
            Self::Eof => "Eof",
        }
    }
}

#[derive(Debug)]
pub enum Head {
    Idle(HeadIdle),
    Extend(HeadExtend),
    Stop,
}

#[derive(Debug)]
pub enum Tail {
    Begin(TailBegin),
    Drain(TailDrain),
    WriteStats(TailWriteStats),
    Persist(TailPersist),
    Recover(TailRecover),
    Acknowledge(TailAcknowledge),
    WriteIntents(TailWriteIntents),
    ApplyLabels(TailApplyLabels),
    Done(TailDone),
}

/// `Action` is the next outgoing IO, or an actor-loop control edge.
#[derive(Debug)]
pub enum Action {
    /// Park until new IO arrives. Sugar for waking after the tick interval.
    Idle,
    /// Immediately re-poll without blocking. Sugar for waking immediately.
    PollAgain,
    /// Sleep for the indicated duration before re-polling.
    Sleep { wake_after: Duration },
    /// Accrue a captured document into the accumulating combiner.
    Captured {
        captured: capture::response::Captured,
    },
    /// Accrue connector state into the accumulating combiner.
    Checkpoint {
        checkpoint: capture::response::Checkpoint,
    },
    /// Drain the just-rotated combiner.
    Drain {
        // Per-binding shapes folded from transaction SourcedSchema messages.
        sourced_schemas: BTreeMap<u32, doc::Shape>,
    },
    /// Publish a stats document as CONTINUE_TXN to the ops stats journal, then
    /// snapshot this transaction's ACK intents. When `backfill` is Some, the
    /// intents are a backfill marker broadcast instead of the ordinary commit
    /// set.
    WriteStats {
        stats: ops::proto::Stats,
        backfill: Option<BackfillMessage>,
    },
    /// Persist one `proto::Persist` WriteBatch to RocksDB.
    /// This is the transaction's single, committing Persist.
    Persist { persist: proto::Persist },
    /// Inform the connector that committed checkpoint sequences are complete.
    Acknowledge { checkpoints: u32 },
    /// Write ACK intents to their journals, making transaction documents visible.
    WriteIntents {
        ack_intents: BTreeMap<String, bytes::Bytes>,
    },
    /// Apply journal truncation labels for the shard's active backfills.
    ApplyTruncatedLabels,
    /// Rotate accumulating and draining combiners.
    Rotate { extents: Extents },
    /// Emit an error.
    Error(anyhow::Error),
}

impl Action {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Idle => "Idle",
            Self::PollAgain => "PollAgain",
            Self::Sleep { .. } => "Sleep",
            Self::Captured { .. } => "Captured",
            Self::Checkpoint { .. } => "Checkpoint",
            Self::Drain { .. } => "Drain",
            Self::WriteStats { .. } => "WriteStats",
            Self::Persist { .. } => "Persist",
            Self::Acknowledge { .. } => "Acknowledge",
            Self::WriteIntents { .. } => "WriteIntents",
            Self::ApplyTruncatedLabels => "ApplyTruncatedLabels",
            Self::Rotate { .. } => "Rotate",
            Self::Error(_) => "Error",
        }
    }
}

impl Head {
    pub fn step(
        self,
        now: uuid::Clock,
        close_requested: &mut bool,
        combiner_bytes: u64,
        ready: &mut ConnectorRx,
        stopping: bool,
        tail: &Tail,
        task: &Task,
    ) -> (Action, Head) {
        match self {
            Self::Idle(s) => s.step(
                now,
                close_requested,
                combiner_bytes,
                ready,
                stopping,
                tail,
                task,
            ),
            Self::Extend(s) => s.step(ready, task),
            Self::Stop => panic!("Capture HeadFSM::Stop observed at step boundary"),
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::Idle(_) => "Idle",
            Self::Extend(_) => "Extend",
            Self::Stop => "Stop",
        }
    }
}

impl Tail {
    pub fn step(
        self,
        acknowledge_done: bool,
        drain_finished: &mut Option<DrainedCapture>,
        intents_write_idle: bool,
        labels_apply_idle: bool,
        now: uuid::Clock,
        persist_done: bool,
        task: &Task,
        stats_write_idle: Option<&mut BTreeMap<String, bytes::Bytes>>,
        active_backfill_change: &mut Option<proto::persist::ActiveBackfillChange>,
    ) -> (Action, Tail) {
        match self {
            Self::Begin(s) => s.step(),
            Self::Drain(s) => s.step(drain_finished, task),
            Self::WriteStats(s) => s.step(now, stats_write_idle, active_backfill_change, task),
            Self::Persist(s) => s.step(persist_done),
            Self::Recover(s) => s.step(task),
            Self::Acknowledge(s) => s.step(acknowledge_done),
            Self::WriteIntents(s) => s.step(intents_write_idle),
            Self::ApplyLabels(s) => s.step(labels_apply_idle),
            Self::Done(_) => (Action::Idle, self),
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::Begin(_) => "Begin",
            Self::Drain(_) => "Drain",
            Self::WriteStats(_) => "WriteStats",
            Self::Persist(_) => "Persist",
            Self::Recover(_) => "Recover",
            Self::Acknowledge(_) => "Acknowledge",
            Self::WriteIntents(_) => "WriteIntents",
            Self::ApplyLabels(_) => "ApplyLabels",
            Self::Done(_) => "Done",
        }
    }
}

/// HeadIdle evaluates the close policy between connector checkpoint sequences.
#[derive(Debug, Default)]
pub struct HeadIdle {
    /// Accumulated extents of this transaction.
    pub extents: Extents,
    /// Clock of the last transaction close.
    pub last_close: uuid::Clock,
}

impl HeadIdle {
    fn step(
        mut self,
        now: uuid::Clock,
        close_requested: &mut bool,
        combiner_bytes: u64,
        ready: &ConnectorRx,
        stopping: bool,
        tail: &Tail,
        task: &Task,
    ) -> (Action, Head) {
        let is_open = self.extents.checkpoints != 0;
        let tail_done = matches!(tail, Tail::Done(_));

        // Termination condition: stay unstarted if `stopping`; let Tail finish.
        if stopping && !is_open {
            if tail_done {
                return (Action::PollAgain, Head::Stop);
            } else {
                return (Action::Idle, Head::Idle(self));
            }
        }
        // Restart condition: once the Tail has drained, hold until `task.restart`
        // and then Stop this session. Under a preview or test harness -- the
        // only setters of `max_transactions` -- stop at EOF instead: the
        // session is done when the connector is, rather than holding through
        // the capture's poll interval.
        if matches!(ready, ConnectorRx::Eof) && !is_open && tail_done {
            if task.max_transactions != 0 {
                return (Action::PollAgain, Head::Stop);
            }
            return match uuid::Clock::delta(task.restart, now) {
                Duration::ZERO => (Action::PollAgain, Head::Stop),
                wake_after => (Action::Sleep { wake_after }, Head::Idle(self)),
            };
        }
        // Clear stale close_requested from after prior transaction close.
        if !is_open {
            *close_requested = false;
        }

        let open_age = if is_open {
            uuid::Clock::delta(now, self.extents.open)
        } else {
            Duration::ZERO
        };

        let ready_is_backfill = matches!(ready, ConnectorRx::Backfill(_));
        // Force a prompt close to keep a backfill message isolated: flush an open
        // data transaction ahead of an incoming backfill message, then close the
        // marker transaction itself (it never reaches the size trigger, so it
        // would otherwise idle to the age timeout).
        if (ready_is_backfill && is_open) || self.extents.backfill.is_some() {
            *close_requested = true;
        }

        let close_policy::Decision {
            may_close,
            may_extend,
            wake_after,
        } = task.close_policy.evaluate(close_policy::Inputs {
            close_requested: *close_requested,
            idempotent_replay: false, // N/A.
            last_age: uuid::Clock::delta(now, self.last_close),
            combiner_bytes,
            open_age,
            read_bytes: self.extents.captured_bytes,
            read_docs: self.extents.captured_docs,
            stopping,
            tail_done,
            unresolved_hints: false, // N/A.
            open_duration: task.close_policy.open_duration.clone(),
        });

        // Should we extend with a ready next connector checkpoint sequence?
        if self.extents.synthetic_checkpoint || self.extents.backfill.is_some() {
            // Don't extend once a synthetic checkpoint was injected or a backfill
            // message isolated this transaction as a hard boundary.
        } else if may_extend
            && matches!(
                ready,
                ConnectorRx::Captured(_)
                    | ConnectorRx::Checkpoint(_)
                    | ConnectorRx::SourcedSchema { .. }
            )
        {
            if !is_open {
                self.extents.open = now;
            }
            return (
                Action::PollAgain,
                Head::Extend(HeadExtend {
                    inner: self,
                    sequence_bytes: 0,
                }),
            );
        }

        // A pending backfill message with no open transaction opens a fresh one
        // (it stands alone). Unlike the data-extend path above this is not gated
        // on `may_extend`: a backfill message is always admitted into its own
        // isolated transaction immediately.
        if ready_is_backfill && !is_open {
            self.extents.open = now;
            return (
                Action::PollAgain,
                Head::Extend(HeadExtend {
                    inner: self,
                    sequence_bytes: 0,
                }),
            );
        }

        // Should we begin to close the transaction?
        if !is_open {
            return (Action::Idle, Head::Idle(self));
        } else if may_close {
            let Self { mut extents, .. } = self;
            extents.close = now;

            return (
                Action::Rotate { extents },
                Head::Idle(HeadIdle {
                    extents: Default::default(),
                    last_close: now,
                }),
            );
        }

        if let Some(wake_after) = wake_after {
            (Action::Sleep { wake_after }, Head::Idle(self))
        } else {
            (Action::Idle, Head::Idle(self))
        }
    }
}

/// HeadExtend waits for a connector sequence to complete, then returns to
/// HeadIdle for close-policy evaluation.
#[derive(Debug, Default)]
pub struct HeadExtend {
    /// HeadIdle state to return to once the checkpoint sequence completes.
    pub inner: HeadIdle,
    /// Captured document bytes of *this* checkpoint sequence (not the txn),
    /// used to enforce an upper bound before synthetic checkpoint.
    pub sequence_bytes: u64,
}

impl HeadExtend {
    pub fn step(mut self, ready: &mut ConnectorRx, task: &Task) -> (Action, Head) {
        if self.sequence_bytes > task.sequence_bytes_limit {
            let Self {
                mut inner,
                sequence_bytes,
            } = self;

            service_kit::event!(
                tracing::Level::WARN,
                "head",
                sequence_bytes,
                sequence_bytes_limit = task.sequence_bytes_limit,
                "connector checkpoint sequence is too large; injecting a \
                synthetic checkpoint. This transaction commits without advancing \
                connector state and so degrades from exactly-once to at-least-once \
                delivery — a connector should checkpoint more frequently to avoid this",
            );

            // HeadIdle refuses to extend a transaction that already injected a
            // synthetic checkpoint, so we reach this at most once per txn.
            assert!(
                !inner.extents.synthetic_checkpoint,
                "a second synthetic checkpoint must never be injected into one transaction",
            );
            inner.extents.checkpoints += 1;
            inner.extents.synthetic_checkpoint = true;

            // The sealed transaction must reach HeadIdle's close evaluation
            // without waiting on further IO.
            return (Action::PollAgain, Head::Idle(inner));
        }

        match std::mem::take(ready) {
            ConnectorRx::Pending => (Action::Idle, Head::Extend(self)),
            ConnectorRx::Captured(captured) => {
                if self.inner.extents.backfill.is_some() {
                    return (
                        Action::Error(anyhow::anyhow!(
                            "capture connector emitted a document after a backfill \
                             message in the same checkpoint; backfill \
                             messages must stand alone"
                        )),
                        Head::Stop,
                    );
                }
                let extents = &mut self.inner.extents;

                let extent = extents.bindings.entry(captured.binding).or_default();
                extent.captured.docs_total += 1;
                extent.captured.bytes_total += captured.doc_json.len() as u64;

                self.sequence_bytes += captured.doc_json.len() as u64;
                extents.captured_bytes += captured.doc_json.len() as u64;
                extents.captured_docs += 1;

                (Action::Captured { captured }, Head::Extend(self))
            }
            ConnectorRx::SourcedSchema { binding, shape } => {
                if self.inner.extents.backfill.is_some() {
                    return (
                        Action::Error(anyhow::anyhow!(
                            "capture connector emitted a SourcedSchema after a backfill \
                             message in the same checkpoint; backfill \
                             messages must stand alone"
                        )),
                        Head::Stop,
                    );
                }
                let extents = &mut self.inner.extents;

                let entry = extents
                    .sourced_schemas
                    .entry(binding)
                    .or_insert(doc::Shape::nothing());
                *entry = doc::Shape::union(std::mem::replace(entry, doc::Shape::nothing()), shape);

                (Action::Idle, Head::Extend(self))
            }
            ConnectorRx::Backfill(ctrl) => {
                let extents = &mut self.inner.extents;
                if extents.captured_docs != 0
                    || !extents.sourced_schemas.is_empty()
                    || extents.backfill.is_some()
                {
                    return (
                        Action::Error(anyhow::anyhow!(
                            "capture connector backfill message must stand \
                             alone in its checkpoint, with no other documents"
                        )),
                        Head::Stop,
                    );
                }
                extents.backfill = Some(ctrl);
                extents.backfill_suppressed = suppress_fan_in(task, ctrl);
                // Await the terminating Checkpoint of this isolated sequence.
                (Action::Idle, Head::Extend(self))
            }
            ConnectorRx::Checkpoint(checkpoint) => {
                let Self {
                    mut inner,
                    sequence_bytes: _,
                } = self;

                inner.extents.checkpoints += 1;

                (Action::Checkpoint { checkpoint }, Head::Idle(inner))
            }
            ConnectorRx::Eof => (
                Action::Error(anyhow::anyhow!(
                    "unexpected connector EOF within a capture checkpoint sequence"
                )),
                Head::Stop,
            ),
        }
    }
}

/// Output of the actor's combiner drain, staged for Tail continuation.
#[derive(Debug, Default)]
pub struct DrainedCapture {
    pub connector_patches: bytes::Bytes,
    pub bindings: BTreeMap<u32, ops::proto::stats::DocsAndBytes>,
}

#[derive(Debug)]
pub struct TailBegin {
    pub extents: Extents,
}

impl TailBegin {
    pub fn step(self) -> (Action, Tail) {
        let Self { mut extents } = self;
        // Sourced shapes belong to the drain, not to stats; lift them out of
        // Extents into the Drain action and let the rest of Extents flow on.
        // Any backfill message stays in `extents` and is lifted at the WriteStats
        // step, where the marker ACK broadcast is built.
        let sourced_schemas = std::mem::take(&mut extents.sourced_schemas);
        (
            Action::Drain { sourced_schemas },
            Tail::Drain(TailDrain { extents }),
        )
    }
}

#[derive(Debug)]
pub struct TailDrain {
    pub extents: Extents,
}

impl TailDrain {
    fn step(self, drain_finished: &mut Option<DrainedCapture>, task: &Task) -> (Action, Tail) {
        let Some(drained) = drain_finished.take() else {
            return (Action::Idle, Tail::Drain(self));
        };

        let Self { mut extents } = self;
        let DrainedCapture {
            connector_patches,
            bindings,
        } = drained;

        // Fold per-binding drained measures into the transaction extents.
        for (binding, drained) in bindings {
            let extent = extents.bindings.entry(binding).or_default();
            extent.drained.docs_total += drained.docs_total;
            extent.drained.bytes_total += drained.bytes_total;
        }
        let stats = build_stats_doc(task, &extents);

        // Lift an unsuppressed backfill message into the WriteStats action:
        // the actor builds ACK metadata alongside ordinary commit intents.
        let backfill = match extents.backfill.take() {
            Some(_) if extents.backfill_suppressed => None,
            backfill => backfill,
        };

        (
            Action::WriteStats { stats, backfill },
            Tail::WriteStats(TailWriteStats {
                connector_patches,
                extents,
            }),
        )
    }
}

#[derive(Debug)]
pub struct TailWriteStats {
    pub connector_patches: bytes::Bytes,
    pub extents: Extents,
}

impl TailWriteStats {
    pub fn step(
        self,
        now: uuid::Clock,
        stats_write_idle: Option<&mut BTreeMap<String, bytes::Bytes>>,
        active_backfill_change: &mut Option<proto::persist::ActiveBackfillChange>,
        task: &Task,
    ) -> (Action, Tail) {
        // The stats write yields this transaction's ACK intents (and, for a
        // marker transaction, its resolved active-backfill change); hold until it
        // completes and they're available.
        let Some(ack_intents) = stats_write_idle else {
            return (Action::Idle, Tail::WriteStats(self));
        };

        let Self {
            connector_patches,
            extents,
        } = self;
        let ack_intents = std::mem::take(ack_intents);
        // The change was resolved at intent-build time (it needs the marker's
        // commit clock), and is staged alongside the ACK intents.
        let active_backfill_change = active_backfill_change.take();
        let seq_no = now.as_u64();

        // The transaction's single, committing Persist. It records the ACK
        // intents (so a crash before WriteIntents is recoverable) and the
        // connector-state patches. `delete_ack_intents` first clears the prior
        // transaction's per-journal intents — a journal written last transaction
        // but not this one would otherwise leave a stale entry.
        // `active_backfill_change` stages the binding's change atomically with
        // the commit (and with the marker ACKs those intents carry).
        let persist = proto::Persist {
            seq_no,
            ack_intents: ack_intents.clone(),
            connector_patches_json: connector_patches,
            delete_ack_intents: true,
            delete_disk_ack_intents: task.has_disk,
            active_backfill_change,
            ..Default::default()
        };

        // Acknowledge all transaction Checkpoints sent by the connector.
        let checkpoints = extents
            .checkpoints
            .saturating_sub(u32::from(extents.synthetic_checkpoint));

        // Persist -> Recover (a no-op hop) -> Acknowledge.
        let recover_state = TailRecover {
            checkpoints,
            ack_intents,
        };
        let persist_state = TailPersist {
            next_action: Action::PollAgain,
            next_state: Box::new(Tail::Recover(recover_state)),
        };

        (Action::Persist { persist }, Tail::Persist(persist_state))
    }
}

/// TailPersist awaits the in-flight Persist to complete, then chains the
/// contained action and state. A generic "persist, then resume" trampoline,
/// mirroring the materialize TailFSM.
#[derive(Debug)]
pub struct TailPersist {
    pub next_action: Action,
    pub next_state: Box<Tail>,
}

impl TailPersist {
    pub fn step(self, persist_done: bool) -> (Action, Tail) {
        if !persist_done {
            return (Action::Idle, Tail::Persist(self));
        }
        let Self {
            next_action,
            next_state,
        } = self;

        (next_action, *next_state)
    }
}

/// Recover is the post-commit handoff. It follows Persist each transaction,
/// and is also the Tail's initial state after recovery.
#[derive(Debug)]
pub struct TailRecover {
    /// Connector checkpoints to acknowledge — zero at session start.
    pub checkpoints: u32,
    /// ACK intents to publish: recovered from RocksDB at session start, or
    /// the just-committed transaction's own intents after a Persist.
    pub ack_intents: BTreeMap<String, bytes::Bytes>,
}

impl TailRecover {
    pub fn step(self, task: &Task) -> (Action, Tail) {
        let Self {
            checkpoints,
            ack_intents,
        } = self;

        // Acknowledge only when the connector requested explicit ACKs, and
        // only when there are actually committed checkpoints to acknowledge.
        if task.explicit_acknowledgements && checkpoints != 0 {
            (
                Action::Acknowledge { checkpoints },
                Tail::Acknowledge(TailAcknowledge { ack_intents }),
            )
        } else {
            (
                Action::WriteIntents { ack_intents },
                Tail::WriteIntents(TailWriteIntents {}),
            )
        }
    }
}

#[derive(Debug)]
pub struct TailAcknowledge {
    pub ack_intents: BTreeMap<String, bytes::Bytes>,
}

impl TailAcknowledge {
    pub fn step(self, acknowledge_done: bool) -> (Action, Tail) {
        if !acknowledge_done {
            return (Action::Idle, Tail::Acknowledge(self));
        }

        let Self { ack_intents } = self;

        // Append ACK intents to journals, making this transaction's documents
        // visible. The commit already durably recorded them, so this also
        // re-runs (harmlessly) on recovery if the process crashed here.
        (
            Action::WriteIntents { ack_intents },
            Tail::WriteIntents(TailWriteIntents {}),
        )
    }
}

#[derive(Debug)]
pub struct TailWriteIntents {}

impl TailWriteIntents {
    pub fn step(self, intents_write_idle: bool) -> (Action, Tail) {
        if !intents_write_idle {
            return (Action::Idle, Tail::WriteIntents(self));
        }
        // ACK intents are appended and committed. Unlike materialize, no
        // follow-up Persist clears them from RocksDB: the next transaction's
        // commit Persist overwrites them, and an idle capture simply re-writes
        // the same idempotent intents on its next recovery.
        //
        // Post-commit, re-apply truncated-at journal labels for the shard's
        // active backfills. The actor skips the IO when no labels are dirty,
        // so this hop is cheap for ordinary transactions.
        (
            Action::ApplyTruncatedLabels,
            Tail::ApplyLabels(TailApplyLabels {}),
        )
    }
}

/// TailApplyLabels awaits the post-commit truncated-at journal-label apply,
/// then completes the transaction.
#[derive(Debug)]
pub struct TailApplyLabels {}

impl TailApplyLabels {
    pub fn step(self, labels_apply_idle: bool) -> (Action, Tail) {
        if !labels_apply_idle {
            return (Action::Idle, Tail::ApplyLabels(self));
        }
        (Action::Idle, Tail::Done(TailDone {}))
    }
}

#[derive(Debug, Default)]
pub struct TailDone {}

/// Does this backfill message's truncation get suppressed?
///
/// A `BackfillBegin` is suppressed when its binding's target journals are also
/// written by other active bindings of the task ([`super::task::Target::fan_in`]).
/// The backfill itself proceeds -- the connector re-captures, documents are
/// written, and they merge on key into the existing collection -- but we suppress
/// the control markers that tell downstream consumers of its truncation boundaries
/// (a `TRUNCATE` of one source table among many does not imply the shared
/// logical collection should be truncated).
///
/// A suppressed Begin is never lifted into `Action::WriteStats`, so no boundary
/// clock, marker intent, `truncated-at` label, or `ActiveBackfillChange::Begin`
/// is ever built for it.
///
/// `BackfillComplete` is never suppressed: a backfill begun while its binding
/// was sole must complete even if a later spec update made the binding fan-in
/// (a suppressed backfill's Complete takes the existing orphaned-complete no-op path).
fn suppress_fan_in(task: &Task, backfill: BackfillMessage) -> bool {
    let BackfillMessage::BackfillBegin { binding } = backfill else {
        return false;
    };
    let Some(spec) = task.bindings.get(binding as usize) else {
        return false;
    };
    let target = &task.targets[spec.target as usize];
    if !target.fan_in {
        return false;
    }
    let bindings = task
        .bindings
        .iter()
        .filter(|peer| peer.target == spec.target)
        .count();

    service_kit::event!(
        tracing::Level::INFO,
        "head",
        binding,
        collection = target.collection_name.clone(),
        bindings,
        "suppressed truncation of a collection written by multiple task bindings",
    );
    true
}

/// Build an `ops::Stats` document snapshotting this transaction's extents.
fn build_stats_doc(task: &Task, extents: &Extents) -> ops::proto::Stats {
    let mut capture = BTreeMap::<String, ops::proto::stats::CaptureBinding>::new();
    let last_published_at = extents.close.to_pb_json_timestamp();

    for (binding_index, extents) in &extents.bindings {
        let Some(binding) = task.bindings.get(*binding_index as usize) else {
            continue;
        };
        let entry = capture
            .entry(
                task.targets[binding.target as usize]
                    .collection_name
                    .clone(),
            )
            .or_default();
        entry.last_published_at = last_published_at;

        ops::merge_docs_and_bytes(&extents.captured, &mut entry.right);
        ops::merge_docs_and_bytes(&extents.drained, &mut entry.out);
    }

    let open_seconds_total = uuid::Clock::delta(extents.close, extents.open).as_secs_f64();

    ops::proto::Stats {
        meta: Some(ops::proto::Meta {
            uuid: String::new(), // Stamped by publisher::Publisher::enqueue()
        }),
        shard: Some(task.shard_ref.clone()),
        timestamp: extents.open.to_pb_json_timestamp(),
        open_seconds_total,
        txn_count: 1,
        capture,
        derive: None,                    // N/A.
        interval: None,                  // N/A.
        materialize: Default::default(), // N/A.
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    /// Aggregates the capture Actor's per-iteration locals so `step_head` /
    /// `step_tail` can be driven without recreating the actor's IO scaffolding.
    ///
    /// Each boolean mirrors an actor field that is `true`/idle when no IO future
    /// is in flight — e.g. the actor passes `persist_done = self.persist_fut
    /// .is_none()`. Tests flip the flag to `false` to model an operation that's
    /// been dispatched but hasn't completed, then back to `true` on completion.
    /// `drain_finished` and `pending_ack_intents` carry the actual hand-off
    /// payloads the actor stages between FSM steps.
    struct Ctx {
        acknowledge_done: bool,
        close_requested: bool,
        combiner_bytes: u64,
        drain_finished: Option<DrainedCapture>,
        intents_idle: bool,
        labels_idle: bool,
        now: uuid::Clock,
        pending_ack_intents: BTreeMap<String, Bytes>,
        pending_active_backfill_change: Option<proto::persist::ActiveBackfillChange>,
        persist_done: bool,
        ready: ConnectorRx,
        stats_idle: bool,
        stopping: bool,
        task: Task,
    }

    impl Ctx {
        fn step_head(&mut self, head: Head, tail: &Tail) -> (Action, Head) {
            self.now.tick();
            head.step(
                self.now,
                &mut self.close_requested,
                self.combiner_bytes,
                &mut self.ready,
                self.stopping,
                tail,
                &self.task,
            )
        }

        fn step_tail(&mut self, tail: Tail) -> (Action, Tail) {
            self.now.tick();
            tail.step(
                self.acknowledge_done,
                &mut self.drain_finished,
                self.intents_idle,
                self.labels_idle,
                self.now,
                self.persist_done,
                &self.task,
                self.stats_idle.then_some(&mut self.pending_ack_intents),
                &mut self.pending_active_backfill_change,
            )
        }
    }

    /// A Ctx with no IO in flight and a Pending connector, at a fixed wall clock.
    fn mk_ctx(task: Task) -> Ctx {
        Ctx {
            acknowledge_done: true,
            close_requested: false,
            combiner_bytes: 0,
            drain_finished: None,
            intents_idle: true,
            labels_idle: true,
            now: uuid::Clock::from_unix(1_700_000_000, 0),
            pending_ack_intents: BTreeMap::new(),
            pending_active_backfill_change: None,
            persist_done: true,
            ready: ConnectorRx::Pending,
            stats_idle: true,
            stopping: false,
            task,
        }
    }

    fn mk_task(explicit_acknowledgements: bool) -> Task {
        let (bindings, targets) = crate::leader::capture::task::fixture::bindings(
            &[
                ("test/collectionA", "stateA", ""),
                ("test/collectionB", "stateB", ""),
            ],
            b"{}",
        );

        Task {
            bindings,
            targets,
            // Wide thresholds: `policy_extend` is always true and `policy_close`
            // is always satisfiable, so a close is driven only by
            // `close_requested` / `stopping` or by `ready` going Pending — which
            // keeps the test free of policy-driven close timing.
            close_policy: close_policy::Policy::new(Duration::ZERO, Duration::MAX),
            explicit_acknowledgements,
            has_disk: false,
            max_transactions: 0,
            redact_salt: Bytes::new(),
            // In the past, so an EOF in HeadIdle resolves to an immediate Stop.
            restart: uuid::Clock::zero(),
            sequence_bytes_limit: 1024,
            shard_ref: ops::ShardRef::default(),
        }
    }

    fn captured(binding: u32, doc_json: &'static [u8]) -> ConnectorRx {
        ConnectorRx::Captured(capture::response::Captured {
            binding,
            doc_json: Bytes::from_static(doc_json),
        })
    }

    fn checkpoint() -> ConnectorRx {
        ConnectorRx::Checkpoint(capture::response::Checkpoint { state: None })
    }

    /// Walks Head and Tail through a recovery replay, two pipelined
    /// transactions, and a graceful stop. No IO; each step mutates Ctx fields
    /// and reads back the (Action, State) tuple.
    ///
    /// Phase 0: the Tail starts in Recover seeded with ACK intents recovered
    ///          from RocksDB. With no committed checkpoints it skips Acknowledge
    ///          and replays the intents through WriteIntents to Done.
    /// Phase 1: txn 1 opens on a SourcedSchema, accrues two Captured documents
    ///          across two bindings and a Checkpoint, then a second sequence of
    ///          one Captured and a Checkpoint, and closes on `close_requested`.
    /// Phase 2: rotation hands the extents to Tail::Begin. Head opens txn 2
    ///          (pipelined) while Tail's full commit sequence runs interleaved:
    ///          Drain → WriteStats → Persist → Recover → Acknowledge (explicit
    ///          ACKs, two checkpoints) → WriteIntents → Done. While Tail is
    ///          mid-commit, Head is shown unable to rotate txn 2.
    /// Phase 3: `stopping` is set; Head rotates txn 2, Tail commits it, and Head
    ///          then steps to Stop rather than opening a third transaction.
    #[test]
    fn happy_path_recovery_two_transactions_then_stop() {
        let mut ctx = mk_ctx(mk_task(true));
        let mut head = Head::Idle(HeadIdle::default());

        // ===== Phase 0: replay recovered ACK intents at session start =====

        let recovered: BTreeMap<String, Bytes> =
            BTreeMap::from([("ops/recovered".to_string(), Bytes::from_static(b"replay"))]);
        let mut tail = Tail::Recover(TailRecover {
            checkpoints: 0,
            ack_intents: recovered.clone(),
        });

        // Recover with zero committed checkpoints skips Acknowledge (despite
        // explicit_acknowledgements) and writes the recovered intents directly.
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        match action {
            Action::WriteIntents { ack_intents } => assert_eq!(ack_intents, recovered),
            other => panic!("expected WriteIntents, got {other:?}"),
        }
        assert!(matches!(tail, Tail::WriteIntents(_)));

        // The intents write is in flight, then completes → Done.
        ctx.intents_idle = false;
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::Idle));
        assert!(matches!(tail, Tail::WriteIntents(_)));

        ctx.intents_idle = true;
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        // Post-commit: a no-op ApplyLabels hop (no active backfills), then Done.
        assert!(matches!(action, Action::ApplyTruncatedLabels));
        assert!(matches!(tail, Tail::ApplyLabels(_)));
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::Idle));
        assert!(matches!(tail, Tail::Done(_)));

        // ===== Phase 1: txn 1 accumulates two checkpoint sequences =====

        // A SourcedSchema opens the transaction.
        ctx.ready = ConnectorRx::SourcedSchema {
            binding: 0,
            shape: doc::Shape::nothing(),
        };
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::PollAgain));
        assert!(matches!(head, Head::Extend(_)));

        // HeadExtend folds the SourcedSchema and rests (no combiner write).
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::Idle));
        assert!(matches!(head, Head::Extend(_)));

        // Two Captured documents into distinct bindings.
        ctx.ready = captured(0, b"{\"id\":\"a0\"}");
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::Captured { .. }));

        ctx.ready = captured(1, b"{\"id\":\"b0\"}");
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::Captured { .. }));

        // First Checkpoint completes the sequence; Head returns to Idle.
        ctx.ready = checkpoint();
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::Checkpoint { .. }));
        assert!(matches!(head, Head::Idle(_)));

        // A second sequence: one more Captured into binding 0, then a Checkpoint.
        ctx.ready = captured(0, b"{\"id\":\"a1\"}");
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::PollAgain)); // Idle → Extend.
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::Captured { .. }));

        ctx.ready = checkpoint();
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::Checkpoint { .. }));
        assert!(matches!(head, Head::Idle(_)));

        // Close on request. `ready` is Pending and Tail is Done, so Head rotates.
        // The now-stale close request is cleared when the next idle Head is evaluated.
        ctx.close_requested = true;
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        let extents = match action {
            Action::Rotate { extents } => extents,
            other => panic!("expected Rotate, got {other:?}"),
        };
        assert!(matches!(head, Head::Idle(_)));
        tail = Tail::Begin(TailBegin { extents });

        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::Idle));
        assert!(matches!(head, Head::Idle(_)));
        assert!(!ctx.close_requested);

        // ===== Phase 2: commit txn 1 while Head pipelines txn 2 =====

        // Begin lifts the folded SourcedSchema (binding 0) into the Drain action.
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        match action {
            Action::Drain { sourced_schemas } => assert!(sourced_schemas.contains_key(&0)),
            other => panic!("expected Drain, got {other:?}"),
        }
        assert!(matches!(tail, Tail::Drain(_)));

        // Drain holds until the actor stages its output.
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::Idle));
        assert!(matches!(tail, Tail::Drain(_)));

        // Meanwhile Head opens txn 2 (Captured + Checkpoint) — pipelined with the
        // still-committing Tail.
        ctx.ready = captured(0, b"{\"id\":\"a2\"}");
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::PollAgain));
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::Captured { .. }));
        ctx.ready = checkpoint();
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::Checkpoint { .. }));
        assert!(matches!(head, Head::Idle(_)));

        // Head wants to close txn 2, but Tail is mid-commit (not Done): `may_close`
        // is false, so Head sleeps and `close_requested` is NOT cleared.
        ctx.close_requested = true;
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::Sleep { .. }));
        assert!(matches!(head, Head::Idle(_)));
        assert!(ctx.close_requested);

        // Resume txn 1's Tail. The staged drain output drives WriteStats.
        ctx.drain_finished = Some(DrainedCapture {
            connector_patches: Bytes::from_static(b"[{\"cursor\":\"lsn-1\"}\t]"),
            bindings: BTreeMap::from([
                (
                    0,
                    ops::proto::stats::DocsAndBytes {
                        docs_total: 2,
                        bytes_total: 50,
                    },
                ),
                (
                    1,
                    ops::proto::stats::DocsAndBytes {
                        docs_total: 1,
                        bytes_total: 25,
                    },
                ),
            ]),
        });
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        let stats = match action {
            Action::WriteStats { stats, .. } => stats,
            other => panic!("expected WriteStats, got {other:?}"),
        };
        assert!(matches!(tail, Tail::WriteStats(_)));
        insta::assert_json_snapshot!(stats, @r#"
        {
          "_meta": {},
          "shard": {},
          "ts": "2023-11-14T22:13:20.000005+00:00",
          "openSecondsTotal": 0.000008,
          "txnCount": 1,
          "capture": {
            "test/collectionA": {
              "right": {
                "docsTotal": 2,
                "bytesTotal": 22
              },
              "out": {
                "docsTotal": 2,
                "bytesTotal": 50
              },
              "lastPublishedAt": "2023-11-14T22:13:20.000013+00:00"
            },
            "test/collectionB": {
              "right": {
                "docsTotal": 1,
                "bytesTotal": 11
              },
              "out": {
                "docsTotal": 1,
                "bytesTotal": 25
              },
              "lastPublishedAt": "2023-11-14T22:13:20.000013+00:00"
            }
          }
        }
        "#);

        // The stats write is in flight, then completes and yields ACK intents.
        ctx.stats_idle = false;
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::Idle));
        assert!(matches!(tail, Tail::WriteStats(_)));

        ctx.pending_ack_intents = BTreeMap::from([(
            "ops/journal".to_string(),
            Bytes::from_static(b"intent-txn1"),
        )]);
        ctx.stats_idle = true;
        // A task with a disk also replaces its disk's intent.
        ctx.task.has_disk = true;
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        let persist = match action {
            Action::Persist { persist } => persist,
            other => panic!("expected Persist, got {other:?}"),
        };
        assert!(matches!(tail, Tail::Persist(_)));
        insta::assert_debug_snapshot!(
            (
                &persist.connector_patches_json,
                persist.delete_ack_intents,
                &persist.ack_intents,
                persist.delete_disk_ack_intents,
            ),
            @r#"
        (
            b"[{\"cursor\":\"lsn-1\"}\t]",
            true,
            {
                "ops/journal": b"intent-txn1",
            },
            true,
        )
        "#
        );

        // Persist is in flight, then completes → Recover.
        ctx.persist_done = false;
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::Idle));
        assert!(matches!(tail, Tail::Persist(_)));

        ctx.persist_done = true;
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::PollAgain));
        assert!(matches!(tail, Tail::Recover(_)));

        // Recover acknowledges the two committed checkpoints (explicit ACKs).
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        match action {
            Action::Acknowledge { checkpoints } => assert_eq!(checkpoints, 2),
            other => panic!("expected Acknowledge, got {other:?}"),
        }
        assert!(matches!(tail, Tail::Acknowledge(_)));

        // Acknowledge is in flight, then completes → WriteIntents carrying txn 1's
        // own intents.
        ctx.acknowledge_done = false;
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::Idle));
        assert!(matches!(tail, Tail::Acknowledge(_)));

        ctx.acknowledge_done = true;
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        match action {
            Action::WriteIntents { ack_intents } => {
                assert_eq!(
                    ack_intents.get("ops/journal").map(Bytes::as_ref),
                    Some(b"intent-txn1".as_slice())
                );
            }
            other => panic!("expected WriteIntents, got {other:?}"),
        }

        // Intents write is in flight, then completes → Done.
        ctx.intents_idle = false;
        let (_action, t) = ctx.step_tail(tail);
        tail = t;
        ctx.intents_idle = true;
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        // Post-commit ApplyLabels hop (no active backfills), then Done.
        assert!(matches!(action, Action::ApplyTruncatedLabels));
        assert!(matches!(tail, Tail::ApplyLabels(_)));
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::Idle));
        assert!(matches!(tail, Tail::Done(_)));

        // ===== Phase 3: stop; commit txn 2, then Head stops =====

        // With Tail now Done and `stopping` set, Head rotates txn 2 promptly.
        ctx.stopping = true;
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        let extents = match action {
            Action::Rotate { extents } => extents,
            other => panic!("expected Rotate, got {other:?}"),
        };
        assert!(matches!(head, Head::Idle(_)));
        tail = Tail::Begin(TailBegin { extents });

        // Commit txn 2 with all IO completing immediately (holds were covered
        // above). It still acknowledges its single checkpoint.
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::Drain { .. }));
        ctx.drain_finished = Some(DrainedCapture::default());
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::WriteStats { .. }));
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::Persist { .. }));
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::PollAgain)); // Persist → Recover.
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        match action {
            Action::Acknowledge { checkpoints } => assert_eq!(checkpoints, 1),
            other => panic!("expected Acknowledge, got {other:?}"),
        }
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::WriteIntents { .. }));
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        // Post-commit ApplyLabels hop (no active backfills), then Done.
        assert!(matches!(action, Action::ApplyTruncatedLabels));
        assert!(matches!(tail, Tail::ApplyLabels(_)));
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::Idle));
        assert!(matches!(tail, Tail::Done(_)));

        // Head is Idle with no open transaction; `stopping` and a Done Tail step
        // it to Stop instead of opening txn 3.
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::PollAgain));
        assert!(matches!(head, Head::Stop));
    }

    /// An oversized connector checkpoint sequence forces a synthetic checkpoint,
    /// which commits the buffered documents but does NOT advance connector state.
    /// The transaction therefore degrades to at-least-once: with its lone
    /// checkpoint synthetic, the count nets out so Recover skips Acknowledge
    /// entirely (despite explicit acknowledgements).
    #[test]
    fn synthetic_checkpoint_is_not_acknowledged() {
        let mut ctx = mk_ctx(mk_task(true));
        ctx.task.sequence_bytes_limit = 8; // Tiny, to trip the hard bound at once.
        let mut head = Head::Idle(HeadIdle::default());
        let tail = Tail::Done(TailDone::default());

        // Open the transaction with one oversized Captured document.
        ctx.ready = captured(0, b"{\"big\":\"xxxxxxxxxxxxxxxx\"}");
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::PollAgain)); // Idle → Extend.

        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::Captured { .. }));

        // `sequence_bytes` now exceeds the limit, and the connector has already
        // offered a second oversized document. HeadExtend injects a synthetic
        // checkpoint without consuming it, and asks HeadIdle to reevaluate the
        // close policy.
        ctx.ready = captured(0, b"{\"big\":\"zzzzzzzzzzzzzzzz\"}");
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::PollAgain));
        assert!(matches!(head, Head::Idle(_)));
        assert!(matches!(ctx.ready, ConnectorRx::Captured(_)));

        // A transaction that already injected a synthetic checkpoint must NOT
        // extend: Head closes instead, leaving the document queued for the next
        // transaction.
        let (action, _h) = ctx.step_head(head, &tail);
        let extents = match action {
            Action::Rotate { extents } => extents,
            other => panic!("expected Rotate, got {other:?}"),
        };
        assert_eq!(extents.checkpoints, 1);
        assert!(extents.synthetic_checkpoint);
        assert_eq!(extents.captured_docs, 1); // The second document was not folded in.
        assert!(matches!(ctx.ready, ConnectorRx::Captured(_))); // It waits for txn 2.

        // Drive the Tail commit far enough to observe the Recover decision.
        let mut tail = Tail::Begin(TailBegin { extents });
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::Drain { .. }));
        ctx.drain_finished = Some(DrainedCapture::default());
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::WriteStats { .. }));
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::Persist { .. }));
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::PollAgain)); // Persist → Recover.

        // The lone checkpoint was synthetic, so the effective count is zero:
        // Recover goes straight to WriteIntents, not Acknowledge.
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::WriteIntents { .. }));
        assert!(matches!(tail, Tail::WriteIntents(_)));
    }

    /// Regression: a connector EOF must not step Head to Stop while the Tail is
    /// still committing the just-rotated final transaction. This mirrors a
    /// source-s3 sweep that finishes and exits (EOF) after the poll `interval`
    /// has already elapsed — so `restart` is in the past and the EOF branch is
    /// immediately stop-eligible. Head must hold at Idle until the Tail reaches
    /// Done; otherwise the actor loop (`while !Head::Stop`) exits with the final
    /// transaction's documents and connector checkpoint abandoned uncommitted.
    #[test]
    fn eof_waits_for_tail_to_finish_before_stopping() {
        let mut ctx = mk_ctx(mk_task(true));
        // The connector has exited: its output stream is at EOF.
        ctx.ready = ConnectorRx::Eof;

        // Head sits Idle with no open transaction — the state immediately after
        // rotating the sweep's final transaction into the Tail.
        let head = Head::Idle(HeadIdle::default());

        // The Tail is still committing that final transaction (not yet Done).
        let tail = Tail::Begin(TailBegin {
            extents: Extents::default(),
        });

        // With the Tail mid-commit, Head must NOT stop: it holds Idle so the
        // actor loop keeps stepping the Tail through to its commit.
        let (action, head) = ctx.step_head(head, &tail);
        assert!(
            matches!(head, Head::Idle(_)),
            "Head must hold Idle while the Tail commits the final transaction, got {head:?}",
        );
        assert!(matches!(action, Action::Idle));

        // Once the Tail is Done, the EOF branch stops the session — immediately,
        // since `restart` is in the past (rather than sleeping until it).
        let tail = Tail::Done(TailDone::default());
        let (action, head) = ctx.step_head(head, &tail);
        assert!(
            matches!(head, Head::Stop),
            "Head must stop once the Tail is Done, got {head:?}",
        );
        assert!(matches!(action, Action::PollAgain));
    }

    /// On connector EOF with the Tail drained, a production session (zero
    /// `max_transactions`) holds through the poll interval: it sleeps until
    /// `task.restart` and stops only once that clock elapses. A preview or
    /// test-harness session (non-zero `max_transactions`) stops at EOF
    /// immediately -- the session is done when the connector is.
    #[test]
    fn eof_sleeps_until_restart_in_production_and_stops_preview_immediately() {
        let interval = Duration::from_secs(300);
        let mk = |max_transactions: u32| {
            let mut task = mk_task(true);
            task.max_transactions = max_transactions;
            // `restart` is one poll interval past the Ctx clock.
            task.restart = uuid::Clock::from_unix(1_700_000_300, 0);
            let mut ctx = mk_ctx(task);
            ctx.ready = ConnectorRx::Eof;
            ctx
        };
        let tail = Tail::Done(TailDone::default());

        // Production: Head sleeps until `restart` ...
        let mut ctx = mk(0);
        let (action, head) = ctx.step_head(Head::Idle(HeadIdle::default()), &tail);
        assert!(matches!(head, Head::Idle(_)));
        let Action::Sleep { wake_after } = action else {
            panic!("expected Sleep until restart, got {action:?}");
        };
        assert!(
            wake_after <= interval && wake_after > interval - Duration::from_secs(1),
            "wake_after {wake_after:?} is not about one interval {interval:?}",
        );

        // ... and stops once it has elapsed.
        ctx.now = ctx.task.restart;
        let (action, head) = ctx.step_head(head, &tail);
        assert!(matches!(head, Head::Stop));
        assert!(matches!(action, Action::PollAgain));

        // Preview / test harness: stops at EOF immediately, `restart`
        // notwithstanding.
        let mut ctx = mk(u32::MAX);
        let (action, head) = ctx.step_head(Head::Idle(HeadIdle::default()), &tail);
        assert!(matches!(head, Head::Stop));
        assert!(matches!(action, Action::PollAgain));
    }

    /// Fuzz Head and Tail by perturbing every Ctx field at each step. Random
    /// connector messages, IO completions, and idle/stopping flags drive
    /// arbitrary transitions; the test asserts no panics. The FSMs are expected
    /// to handle out-of-order or unexpected inputs gracefully (hold their
    /// current state, ignore stray completions) rather than crashing — so most
    /// random sequences never reach commit, but none trips an `unwrap` /
    /// `unreachable!` / index / overflow panic.
    #[test]
    fn fuzz_head_tail_no_panics() {
        use rand::{Rng, SeedableRng, rngs::SmallRng};

        // A random connector message. Never `Pending` (callers gate injection on
        // the connector already being Pending) and only rarely `Eof`, so traces
        // spend their time accumulating and committing rather than stopping early.
        fn random_connector_rx(rng: &mut SmallRng) -> ConnectorRx {
            match rng.random_range(0..13) {
                0..=4 => captured(rng.random_range(0..3), b"{\"v\":1}"),
                5..=8 => checkpoint(),
                9..=10 => ConnectorRx::SourcedSchema {
                    binding: rng.random_range(0..3),
                    shape: doc::Shape::nothing(),
                },
                11 if rng.random_bool(0.5) => {
                    ConnectorRx::Backfill(BackfillMessage::BackfillBegin {
                        binding: rng.random_range(0..3),
                    })
                }
                11 => ConnectorRx::Backfill(BackfillMessage::BackfillComplete {
                    binding: rng.random_range(0..3),
                }),
                _ => ConnectorRx::Eof,
            }
        }

        fn perturb(ctx: &mut Ctx, rng: &mut SmallRng) {
            ctx.now.tick();

            // Flip Boolean knobs with low probability so a run spans many
            // distinct combinations. `stopping` is stickier so traces can settle
            // into Stop rather than toggling straight back out.
            if rng.random_bool(0.20) {
                ctx.close_requested = !ctx.close_requested;
            }
            if rng.random_bool(0.05) {
                ctx.stopping = !ctx.stopping;
            }
            if rng.random_bool(0.30) {
                ctx.acknowledge_done = rng.random_bool(0.5);
            }
            if rng.random_bool(0.30) {
                ctx.intents_idle = rng.random_bool(0.5);
            }
            if rng.random_bool(0.30) {
                ctx.persist_done = rng.random_bool(0.5);
            }
            if rng.random_bool(0.30) {
                ctx.stats_idle = rng.random_bool(0.5);
            }
            ctx.combiner_bytes = rng.random_range(0..1_000_000);

            // Inject a connector message only when the connector is Pending,
            // mirroring the actor which reads a new message only then. HeadIdle
            // leaves a queued message in place across its Idle → Extend hop, so
            // forcing one here would race that contract.
            if matches!(ctx.ready, ConnectorRx::Pending) && rng.random_bool(0.6) {
                ctx.ready = random_connector_rx(rng);
            }

            // Stage a drain completion for the Tail.
            if rng.random_bool(0.30) {
                ctx.drain_finished = Some(DrainedCapture {
                    connector_patches: Bytes::from_static(b"[{\"c\":1}\t]"),
                    bindings: BTreeMap::from([(
                        rng.random_range(0..3),
                        ops::proto::stats::DocsAndBytes {
                            docs_total: 1,
                            bytes_total: 10,
                        },
                    )]),
                });
            }

            // Independently of the trace's actual control flow, sometimes stage an
            // active-backfill change so it threads WriteStats → Persist.
            if rng.random_bool(0.20) {
                ctx.pending_active_backfill_change = match rng.random_range(0..2) {
                    0 => Some(proto::persist::ActiveBackfillChange::Begin(
                        proto::ActiveBackfillBegin {
                            binding: rng.random_range(0..3),
                            truncated_at: rng.random_range(1..1_000_000),
                        },
                    )),
                    _ => Some(proto::persist::ActiveBackfillChange::CompleteBinding(
                        rng.random_range(0..3),
                    )),
                };
            }

            // Occasionally add an ACK intent; WriteStats drains them into Persist.
            if rng.random_bool(0.10) {
                ctx.pending_ack_intents.insert(
                    format!("ops/journal-{}", rng.random_range(0..4)),
                    Bytes::from_static(b"intent"),
                );
            }
        }

        fn prop(seed: u64) -> bool {
            let mut rng = SmallRng::seed_from_u64(seed);

            // Narrow the close-policy thresholds (vs `mk_task`'s wide ranges) so
            // `policy_extend` flips false after a few Captured documents, letting
            // `policy_close` trip frequently and driving traces through Rotate and
            // the full Tail commit. Without this, Head spends the trace in Extend.
            let mut task = mk_task(rng.random_bool(0.5));
            task.close_policy.combiner_usage_bytes = 0..10_000;
            task.close_policy.read_bytes = 0..50;
            task.close_policy.read_docs = 0..5;
            task.sequence_bytes_limit = 256; // Trip synthetic checkpoints too.

            let mut ctx = mk_ctx(task);
            let mut head = Head::Idle(HeadIdle::default());
            // Start where a real session does: Tail replaying recovered intents.
            let mut tail = Tail::Recover(TailRecover {
                checkpoints: 0,
                ack_intents: BTreeMap::new(),
            });

            for _ in 0..256 {
                perturb(&mut ctx, &mut rng);

                if rng.random_bool(0.5) {
                    // Head::Stop panics at the step boundary by contract, so skip
                    // stepping it — the Actor likewise stops dispatching there.
                    if !matches!(head, Head::Stop) {
                        let (action, h) = ctx.step_head(head, &tail);
                        head = h;
                        // Mirror the Actor's Rotate dispatch so traces exercise
                        // Tail's Drain / Persist / Acknowledge / WriteIntents path
                        // instead of leaving Tail wedged in Done.
                        if let Action::Rotate { extents } = action {
                            tail = Tail::Begin(TailBegin { extents });
                        }
                    }
                } else {
                    let (_action, t) = ctx.step_tail(tail);
                    tail = t;
                }
            }
            true
        }

        quickcheck::QuickCheck::new()
            .tests(200)
            .max_tests(400)
            .quickcheck(prop as fn(u64) -> bool);
    }

    /// A backfill marker transaction, end to end.
    #[test]
    fn marker_transaction_commits_active_backfill() {
        let mut ctx = mk_ctx(mk_task(false));
        let mut head = Head::Idle(HeadIdle::default());
        // Tail is Done, so Head may rotate the moment the marker txn seals.
        let tail = Tail::Done(TailDone::default());

        // A BackfillBegin with no open transaction opens its own isolated one.
        ctx.ready = ConnectorRx::Backfill(BackfillMessage::BackfillBegin { binding: 0 });
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::PollAgain));
        assert!(matches!(head, Head::Extend(_)));

        // HeadExtend folds the backfill message into `extents.backfill`.
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::Idle));
        let Head::Extend(extend) = &head else {
            panic!("expected Extend, got {}", head.kind());
        };
        assert!(matches!(
            extend.inner.extents.backfill,
            Some(BackfillMessage::BackfillBegin { binding: 0 }),
        ));

        // The terminating Checkpoint completes the isolated sequence.
        ctx.ready = checkpoint();
        let (action, h) = ctx.step_head(head, &tail);
        head = h;
        assert!(matches!(action, Action::Checkpoint { .. }));
        assert!(matches!(head, Head::Idle(_)));

        // A document now waits behind the sealed marker transaction. It can
        // neither extend the (refuse-extend) marker txn nor open its own.
        ctx.ready = captured(0, b"{}");
        let (action, _head) = ctx.step_head(head, &tail);
        assert!(
            ctx.close_requested,
            "the sealed marker transaction requests a prompt close",
        );
        let extents = match action {
            Action::Rotate { extents } => extents,
            other => panic!("expected Rotate, got {other:?}"),
        };

        // Begin no longer lifts the backfill message — the drain publishes no marker.
        let mut tail = Tail::Begin(TailBegin { extents });
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::Drain { .. }));

        // The (empty) drain completes; TailDrain lifts the backfill message into
        // the WriteStats action, where the actor builds the marker ACK broadcast.
        ctx.drain_finished = Some(DrainedCapture {
            connector_patches: Bytes::new(),
            bindings: BTreeMap::new(),
        });
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        match action {
            Action::WriteStats { backfill, .. } => assert!(matches!(
                backfill,
                Some(BackfillMessage::BackfillBegin { binding: 0 }),
            )),
            other => panic!("expected WriteStats, got {other:?}"),
        }

        // The stats write resolves the marker's broadcast clock into the
        // active-backfill change (staged directly here); WriteStats folds it into
        // the committing Persist verbatim.
        ctx.pending_active_backfill_change = Some(proto::persist::ActiveBackfillChange::Begin(
            proto::ActiveBackfillBegin {
                binding: 0,
                truncated_at: 0xABCD,
            },
        ));
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        let persist = match action {
            Action::Persist { persist } => persist,
            other => panic!("expected Persist, got {other:?}"),
        };
        assert_eq!(
            persist.active_backfill_change,
            Some(proto::persist::ActiveBackfillChange::Begin(
                proto::ActiveBackfillBegin {
                    binding: 0,
                    truncated_at: 0xABCD,
                },
            )),
        );

        // The remaining commit drains to Done: Persist → Recover → WriteIntents
        // (no explicit acks) → ApplyLabels → Done.
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::PollAgain));
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::WriteIntents { .. }));
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::ApplyTruncatedLabels));
        assert!(matches!(tail, Tail::ApplyLabels(_)));

        // A marker transaction makes the active-backfill set dirty, so the
        // post-commit label apply actually runs: hold in ApplyLabels while that
        // IO is in flight, then complete to Done once it lands.
        ctx.labels_idle = false;
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::Idle));
        assert!(matches!(tail, Tail::ApplyLabels(_)));

        ctx.labels_idle = true;
        let (action, t) = ctx.step_tail(tail);
        tail = t;
        assert!(matches!(action, Action::Idle));
        assert!(matches!(tail, Tail::Done(_)));
    }

    /// A BackfillBegin of a fan-in binding is admitted and isolated exactly as
    /// any other, but the Tail suppresses it from WriteStats.
    #[test]
    fn fan_in_backfill_lifts_no_marker() {
        let mut task = mk_task(false);
        // Both bindings now write the journals of one collection.
        let (bindings, targets) = crate::leader::capture::task::fixture::bindings(
            &[
                ("test/collectionA", "stateA", ""),
                ("test/collectionA", "stateB", ""),
            ],
            b"{}",
        );
        (task.bindings, task.targets) = (bindings, targets);
        assert!(task.targets.iter().all(|target| target.fan_in));

        let mut ctx = mk_ctx(task);
        let tail = Tail::Done(TailDone::default());

        ctx.ready = ConnectorRx::Backfill(BackfillMessage::BackfillBegin { binding: 1 });
        let (_action, head) = ctx.step_head(Head::Idle(HeadIdle::default()), &tail);
        let (_action, head) = ctx.step_head(head, &tail);

        let Head::Extend(extend) = &head else {
            panic!("expected Extend, got {}", head.kind());
        };
        assert!(
            extend.inner.extents.backfill.is_some() && extend.inner.extents.backfill_suppressed,
            "the message still isolates its transaction, but is classified as suppressed",
        );

        // Seal the marker transaction and rotate it into the Tail.
        ctx.ready = checkpoint();
        let (_action, head) = ctx.step_head(head, &tail);
        ctx.close_requested = true;
        let extents = match ctx.step_head(head, &tail).0 {
            Action::Rotate { extents } => extents,
            other => panic!("expected Rotate, got {other:?}"),
        };

        let (_action, tail) = ctx.step_tail(Tail::Begin(TailBegin { extents }));
        ctx.drain_finished = Some(DrainedCapture {
            connector_patches: Bytes::new(),
            bindings: BTreeMap::new(),
        });
        match ctx.step_tail(tail).0 {
            Action::WriteStats { backfill, .. } => assert!(
                backfill.is_none(),
                "a suppressed Begin is never lifted, got {backfill:?}",
            ),
            other => panic!("expected WriteStats, got {other:?}"),
        }
    }

    /// A backfill message opens its own transaction immediately, ungated by the
    /// close policy: even when `may_extend` is false (so a data message would not
    /// open one), a BackfillBegin is admitted into its own isolated transaction.
    #[test]
    fn backfill_message_opens_transaction_ignoring_close_policy() {
        let mut ctx = mk_ctx(mk_task(false));
        // Narrow the policy and load the combiner so `may_extend` is false.
        ctx.task.close_policy.combiner_usage_bytes = 0..10_000;
        ctx.combiner_bytes = 1_000_000;
        let tail = Tail::Done(TailDone::default());

        // A Captured into a closed Head does NOT open a transaction.
        ctx.ready = captured(0, b"{}");
        let (action, head) = ctx.step_head(Head::Idle(HeadIdle::default()), &tail);
        assert!(
            !matches!(action, Action::PollAgain) && matches!(head, Head::Idle(_)),
            "a data message must not open while may_extend is false, got {action:?}",
        );

        // A BackfillBegin DOES open its own isolated transaction.
        ctx.ready = ConnectorRx::Backfill(BackfillMessage::BackfillBegin { binding: 1 });
        let (action, head) = ctx.step_head(Head::Idle(HeadIdle::default()), &tail);
        assert!(matches!(action, Action::PollAgain));
        assert!(matches!(head, Head::Extend(_)));
    }

    /// A backfill message arriving while a *data* transaction is open forces that
    /// transaction to close first, so the backfill message lands in its own isolated
    /// transaction rather than mixing into the open one.
    #[test]
    fn incoming_backfill_message_closes_open_data_transaction() {
        let mut ctx = mk_ctx(mk_task(false));
        let head = Head::Idle(HeadIdle {
            extents: Extents {
                checkpoints: 1, // is_open
                captured_docs: 3,
                ..Default::default()
            },
            last_close: ctx.now,
        });
        // A BackfillBegin waits behind the open data transaction.
        ctx.ready = ConnectorRx::Backfill(BackfillMessage::BackfillBegin { binding: 0 });

        let (action, head) = ctx.step_head(head, &Tail::Done(TailDone::default()));
        assert!(
            ctx.close_requested,
            "an incoming backfill message requests the open transaction's close",
        );
        let extents = match action {
            Action::Rotate { extents } => extents,
            other => panic!("expected Rotate, got {other:?}"),
        };
        // The rotated transaction carries the data; the backfill message is still queued in
        // `ready`, to stand alone in the next transaction.
        assert!(extents.backfill.is_none());
        assert!(matches!(head, Head::Idle(_)));
    }

    /// The "a backfill message stands alone in its checkpoint" invariant: mixing a
    /// backfill message with documents or schemas in the same checkpoint sequence,
    /// in either order, fails the task.
    #[test]
    fn backfill_message_must_stand_alone() {
        // (label, pre-accrued extents, the violating ready message)
        let cases: Vec<(&str, Extents, ConnectorRx)> = vec![
            (
                "captured after backfill message",
                Extents {
                    backfill: Some(BackfillMessage::BackfillBegin { binding: 0 }),
                    ..Default::default()
                },
                captured(0, b"{}"),
            ),
            (
                "sourced_schema after backfill message",
                Extents {
                    backfill: Some(BackfillMessage::BackfillBegin { binding: 0 }),
                    ..Default::default()
                },
                ConnectorRx::SourcedSchema {
                    binding: 0,
                    shape: doc::Shape::nothing(),
                },
            ),
            (
                "backfill message after captured",
                Extents {
                    captured_docs: 1,
                    ..Default::default()
                },
                ConnectorRx::Backfill(BackfillMessage::BackfillBegin { binding: 0 }),
            ),
            (
                "backfill message after sourced_schema",
                Extents {
                    sourced_schemas: BTreeMap::from([(0, doc::Shape::nothing())]),
                    ..Default::default()
                },
                ConnectorRx::Backfill(BackfillMessage::BackfillBegin { binding: 0 }),
            ),
            (
                "backfill message after backfill message",
                Extents {
                    backfill: Some(BackfillMessage::BackfillBegin { binding: 0 }),
                    ..Default::default()
                },
                ConnectorRx::Backfill(BackfillMessage::BackfillComplete { binding: 1 }),
            ),
        ];

        for (label, extents, ready) in cases {
            let mut ctx = mk_ctx(mk_task(false));
            ctx.ready = ready;
            let head = Head::Extend(HeadExtend {
                inner: HeadIdle {
                    extents,
                    last_close: ctx.now,
                },
                sequence_bytes: 0,
            });

            let (action, head) = ctx.step_head(head, &Tail::Done(TailDone::default()));
            let Action::Error(error) = action else {
                panic!("{label}: expected Error, got {action:?}");
            };
            assert!(
                format!("{error:?}").contains("stand alone"),
                "{label}: {error:?}",
            );
            assert!(matches!(head, Head::Stop), "{label}");
        }
    }
}
