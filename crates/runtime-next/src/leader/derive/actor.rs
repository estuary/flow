use super::{Task, fsm};
use crate::proto;
use anyhow::Context;
use bytes::Bytes;
use futures::stream::{BoxStream, FuturesUnordered};
use futures::{FutureExt, StreamExt, future::BoxFuture};
use proto_gazette::{consumer, uuid};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::sync::mpsc;

/// Actor leads transactions of an established derivation task session.
pub struct Actor<P: crate::Publisher, L: crate::Logger> {
    // Per-binding gap floor, cumulative across the session, and a "dirty" bit.
    gap_floors: BTreeMap<u16, (uuid::Clock, bool)>,
    // Future for an in-flight ACK intents write, if any.
    intents_write_fut: Option<BoxFuture<'static, tonic::Result<P>>>,
    // Optional full Frontier and Checkpoint, used for V1 rollback support.
    legacy_checkpoint: Option<(shuffle::Frontier, consumer::Checkpoint)>,
    // Per-task metrics counters.
    metrics: super::Metrics,
    // Logger of task-centric state changes and events.
    logger: L,
    // Publisher for stats and ACK intents, parked while no async operation is in-flight.
    parked_publisher: Option<P>,
    // ACK intents to persist and append at later transaction stages.
    pending_ack_intents: BTreeMap<String, Bytes>,
    // One channel to each shard for synchronously sending it messages.
    shard_tx: Vec<mpsc::UnboundedSender<tonic::Result<proto::Derive>>>,
    // Future for an in-flight stats flush, if any, yielding ACK intents.
    stats_write_fut: Option<BoxFuture<'static, tonic::Result<(P, BTreeMap<String, Bytes>)>>>,
    // Task being executed by this actor.
    task: Task,
}

impl<P: crate::Publisher, L: crate::Logger> Actor<P, L> {
    pub fn new(
        gap_floors: BTreeMap<u16, uuid::Clock>,
        legacy_checkpoint: Option<shuffle::Frontier>,
        metrics: super::Metrics,
        logger: L,
        publisher: P,
        shard_tx: Vec<mpsc::UnboundedSender<tonic::Result<proto::Derive>>>,
        task: Task,
    ) -> Self {
        Self {
            gap_floors: gap_floors
                .into_iter()
                .map(|(binding, clock)| (binding, (clock, false)))
                .collect(),
            intents_write_fut: None,
            legacy_checkpoint: legacy_checkpoint.map(|f| (f, consumer::Checkpoint::default())),
            metrics,
            logger,
            parked_publisher: Some(publisher),
            pending_ack_intents: BTreeMap::new(),
            shard_tx,
            stats_write_fut: None,
            task,
        }
    }

    #[tracing::instrument(level = "debug", err(Debug, level = "warn"), skip_all)]
    pub async fn serve<S: crate::leader::ShuffleSession>(
        &mut self,
        mut head: fsm::Head,
        mut tail: fsm::Tail,
        mut session: S,
        shard_rx: Vec<BoxStream<'static, tonic::Result<proto::Derive>>>,
    ) -> anyhow::Result<()> {
        service_kit::event!(
            tracing::Level::INFO,
            "leader",
            n_shards = self.task.n_shards,
            "derive Actor::serve started",
        );
        assert_eq!(self.task.n_shards, shard_rx.len());
        assert_eq!(self.task.n_shards, self.shard_tx.len());

        // Build a stream of receive futures for each shard.
        let mut shard_rx: FuturesUnordered<_> = shard_rx
            .into_iter()
            .enumerate()
            .map(next_shard_rx)
            .collect();

        // Per-binding absolute measure, into which deltas are reduced.
        let mut binding_bytes_behind = vec![0; self.task.binding_collection_names.len()];
        // We keep exactly one NextCheckpoint request in flight while idle.
        let mut checkpoint_requested = false;
        // When true, Head should close its current open transaction ASAP.
        let mut close_requested = false;
        // Iteration counter for the per-loop trace event.
        let mut loop_count: u64 = 0;
        // Monotonic Clock which is ticked on loop iterations, and updated on IO.
        let mut now = now_clock();
        // When Some, a Frontier that's ready to extend a transaction.
        let mut ready_frontier: Option<shuffle::Frontier> = None;
        // When Some, a message from a shard that's ready to consume.
        let mut ready_shard_rx = None;
        // When true, the topology should gracefully exit.
        let mut stopping = false;
        // Transactions completed in this task session, for preview harness limits.
        let mut transactions_completed = 0usize;
        // Timer for the lowest-priority arm; `sleep_unless_zero` resets it
        // before each await, so this initial deadline is never observed.
        let mut wake_sleep = std::pin::pin!(tokio::time::sleep(Duration::ZERO));

        while !matches!(head, fsm::Head::Stop) {
            loop_count += 1;
            now.tick(); // Strictly increasing iteration values.

            tracing::trace!(
                loop_count,
                close_requested,
                head = ?head,
                intents_in_flight = self.intents_write_fut.is_some(),
                pending_ack_intents = self.pending_ack_intents.len(),
                ready_frontier = ready_frontier.is_some(),
                ready_shard_rx = ready_shard_rx.is_some(),
                stats_in_flight = self.stats_write_fut.is_some(),
                stopping,
                tail = ?tail,
                "leader derive Actor::serve iteration"
            );

            let mut action: fsm::Action;
            let prev_kind = tail.kind();
            (action, tail) = tail.step(
                &mut binding_bytes_behind,
                self.intents_write_fut.is_none(),
                &mut self.legacy_checkpoint,
                now,
                &mut ready_shard_rx,
                self.stats_write_fut
                    .is_none()
                    .then_some(&mut self.pending_ack_intents),
                &self.task,
            );
            if prev_kind != tail.kind() {
                service_kit::event!(
                    tracing::Level::DEBUG,
                    "tail",
                    prev = prev_kind,
                    action = action.kind(),
                    next = tail.kind(),
                    "transition",
                );
            }
            self.merge_binding_clocks(&mut action);
            let tail_wake_after = self.dispatch(action).await?;

            let action: fsm::Action;
            let prev_kind = head.kind();
            (action, head) = head.step(
                &mut close_requested,
                now,
                &mut ready_frontier,
                &mut ready_shard_rx,
                stopping,
                &mut tail,
                &self.task,
            );
            if prev_kind != head.kind() {
                service_kit::event!(
                    tracing::Level::DEBUG,
                    "head",
                    prev = prev_kind,
                    action = action.kind(),
                    next = head.kind(),
                    "transition",
                );
            }
            let head_wake_after = match action {
                fsm::Action::Rotate { extents } => {
                    assert!(matches!(tail, fsm::Tail::Done(_)));
                    self.metrics.transactions.increment(1);
                    transactions_completed += 1;

                    if self.task.max_transactions == 0 || stopping {
                        // Pass
                    } else if transactions_completed >= self.task.max_transactions as usize {
                        service_kit::event!(
                            tracing::Level::INFO,
                            "head",
                            transactions_completed = transactions_completed,
                            max_transactions = self.task.max_transactions,
                            "derive transaction limit reached; stopping gracefully",
                        );
                        stopping = true;
                    }
                    tail = fsm::Tail::Begin(fsm::TailBegin { extents });

                    Duration::ZERO
                }
                mut action => {
                    self.merge_binding_clocks(&mut action);
                    self.dispatch(action).await?
                }
            };
            let wake_after = std::cmp::min(head_wake_after, tail_wake_after);

            // If `head` and `tail` are awaiting IO and `ready_shard_rx` was not
            // consumed by either, then it was unexpected and is a protocol error.
            if let Some((shard_index, msg)) = ready_shard_rx.as_ref()
                && !wake_after.is_zero()
            {
                anyhow::bail!(
                    "unexpected message {msg:?} from {} (index {shard_index})",
                    self.task.peers[*shard_index],
                );
            }

            // Keep one NextCheckpoint in flight whenever we can accept a frontier.
            if ready_frontier.is_none() && !checkpoint_requested {
                session.request_checkpoint();
                checkpoint_requested = true;
            }

            tokio::select! {
                biased;

                // Prioritize completions of leader IO first.
                Some(result) = maybe_fut(&mut self.stats_write_fut) => {
                    let (publisher, intents) = result.map_err(crate::status_to_anyhow)
                        .context("writing ops stats document")?;

                    self.parked_publisher = Some(publisher);
                    self.pending_ack_intents = intents;
                    self.stats_write_fut = None;

                    service_kit::event!(
                        tracing::Level::DEBUG,
                        "leader",
                        "completed ops stats publish",
                    );
                    // Having just written stats, we know this measure is fresh.
                    let total: i64 = binding_bytes_behind.iter().copied().sum();
                    self.metrics.bytes_behind.set(total as f64);
                }
                Some(result) = maybe_fut(&mut self.intents_write_fut) => {
                    let publisher = result.map_err(crate::status_to_anyhow)
                        .context("writing ACK intents")?;

                    self.parked_publisher = Some(publisher);
                    self.intents_write_fut = None;

                    service_kit::event!(
                        tracing::Level::DEBUG,
                        "leader",
                        "completed ACK intents write",
                    );
                }
                // Process shard messages next.
                Some((shard_index, msg, rx)) = shard_rx.next() => {
                    if let Some(msg) = self.on_shard_rx(
                        &mut close_requested,
                        &mut stopping,
                        shard_index,
                        msg,
                    )? {
                        ready_shard_rx = Some((shard_index, msg));
                    }
                    shard_rx.push(next_shard_rx((shard_index, rx)));
                }
                // Receive a requested NextCheckpoint frontier.
                result = session.recv_checkpoint(), if checkpoint_requested => {
                    let frontier = result?;
                    let (journals, journal_producers, bytes_read_delta, bytes_behind_delta) = frontier.measures();
                    let unresolved_hints = frontier.unresolved_hints;

                    ready_frontier = Some(frontier);
                    checkpoint_requested = false;

                    service_kit::event!(
                        tracing::Level::DEBUG,
                        "leader",
                        bytes_behind_delta,
                        bytes_read_delta,
                        journal_producers,
                        journals,
                        unresolved_hints,
                        "received Frontier from shuffle Session",
                    );
                }

                // Lowest priority.
                _ = crate::sleep_unless_zero(wake_sleep.as_mut(), wake_after) => {}
            }

            if !wake_after.is_zero() {
                now.update(now_clock()); // Resync after blocking IO.
            }
        }

        crate::leader::log_while_connected(self.logger.flush(), &self.shard_tx).await?;

        service_kit::event!(
            tracing::Level::INFO,
            "leader",
            "derive Actor::serve exiting; broadcasting Stopped",
        );

        // Broadcast L:Stopped, which each shard awaits before our EOF.
        for tx in &self.shard_tx {
            let _ = tx.send(Ok(proto::Derive {
                stopped: Some(proto::Stopped::default()),
                ..Default::default()
            }));
        }

        // Close the shuffle Session, blocking until the entire
        // Session→Slice→Log topology has drained to EOF and exited.
        () = session
            .close()
            .await
            .context("closing shuffle Session on Stop")?;

        Ok(())
    }

    /// Fold the gap floors of every `Load` frontier into the session-cumulative
    /// map, and stamp floors which rose since the last `Persist` onto the next.
    fn merge_binding_clocks(&mut self, action: &mut fsm::Action) {
        match action {
            fsm::Action::Load { frontier } => {
                for jf in &frontier.journals {
                    let (floor, dirty) = self
                        .gap_floors
                        .entry(jf.binding)
                        .or_insert((uuid::Clock::zero(), false));

                    if jf.gap_floor > *floor {
                        *floor = jf.gap_floor;
                        *dirty = true;
                    }
                }
            }
            fsm::Action::Persist { persist } => {
                persist.gap_floors = self
                    .gap_floors
                    .iter_mut()
                    .filter_map(|(binding, (floor, dirty))| {
                        std::mem::take(dirty).then(|| (*binding as u32, floor.as_u64()))
                    })
                    .collect();
            }
            _ => {}
        }
    }

    /// Execute the outgoing-IO primitive for an Action.
    #[tracing::instrument(level = "trace", fields(action = ?action), skip_all)]
    async fn dispatch(&mut self, action: fsm::Action) -> anyhow::Result<Duration> {
        match action {
            fsm::Action::Rotate { .. } => unreachable!("never dispatched"),
            fsm::Action::Error { error } => return Err(error),

            fsm::Action::Idle => (),
            fsm::Action::PollAgain => return Ok(Duration::ZERO),
            fsm::Action::Sleep { wake_after } => return Ok(wake_after),

            fsm::Action::Load { frontier } => {
                service_kit::event!(tracing::Level::DEBUG, "shard", "broadcasting L:Load");
                self.broadcast(proto::Derive {
                    load: Some(proto::derive::Load {
                        frontier: Some(frontier.encode()),
                    }),
                    ..Default::default()
                });
            }

            fsm::Action::Flush { state_patches } => {
                service_kit::event!(tracing::Level::DEBUG, "shard", "broadcasting L:Flush");
                self.broadcast(proto::Derive {
                    flush: Some(proto::derive::Flush {
                        connector_patches_json: state_patches,
                    }),
                    ..Default::default()
                });
            }

            fsm::Action::Store => {
                service_kit::event!(tracing::Level::DEBUG, "shard", "broadcasting L:Store");
                self.broadcast(proto::Derive {
                    store: Some(proto::derive::Store {}),
                    ..Default::default()
                });
            }

            fsm::Action::StartCommit {
                connector_checkpoint,
            } => {
                service_kit::event!(tracing::Level::DEBUG, "shard", "broadcasting L:StartCommit");
                self.broadcast(proto::Derive {
                    start_commit: Some(proto::derive::StartCommit {
                        connector_checkpoint: Some(connector_checkpoint),
                    }),
                    ..Default::default()
                });
            }

            fsm::Action::Acknowledge => {
                service_kit::event!(tracing::Level::DEBUG, "shard", "broadcasting L:Acknowledge");
                self.broadcast(proto::Derive {
                    acknowledge: Some(proto::derive::Acknowledge {}),
                    ..Default::default()
                });
                // Shards don't reply to `L:Acknowledge`, so re-poll for `TailRecover`.
                return Ok(Duration::ZERO);
            }

            fsm::Action::Persist { persist } => {
                let event = crate::LogEvent::Persist { persist: &persist };
                crate::leader::log_while_connected(self.logger.event(event), &self.shard_tx)
                    .await?;

                service_kit::event!(tracing::Level::DEBUG, "shard", "sending L:Persist");
                let _ = self.shard_tx[0].send(Ok(proto::Derive {
                    persist: Some(persist),
                    ..Default::default()
                }));
            }

            fsm::Action::WriteStats {
                stats,
                publisher_commits,
            } => {
                service_kit::event!(
                    tracing::Level::DEBUG,
                    "leader",
                    "starting ops stats publish"
                );
                let mut publisher = self
                    .parked_publisher
                    .take()
                    .expect("publisher owned at WriteOpsStats dispatch");

                self.stats_write_fut = Some(
                    async move {
                        // Resync the leader publisher clock to wall-clock at the
                        // start of this transaction's stats + ACK publish stream.
                        publisher.update_clock();

                        () = publisher.publish_stats(stats).await?;

                        // Build ACK intents from all shard publisher_commits
                        // plus the leader's own stats-publisher commit.
                        let mut all_commits: Vec<(uuid::Producer, uuid::Clock, Vec<String>)> =
                            publisher_commits
                                .into_iter()
                                .map(|c| {
                                    let producer: [u8; 6] =
                                        c.producer.as_ref().try_into().map_err(|_| {
                                            tonic::Status::internal(format!(
                                                "publisher commit producer is {} bytes, want 6",
                                                c.producer.len(),
                                            ))
                                        })?;
                                    Ok((
                                        uuid::Producer::from_bytes(producer),
                                        uuid::Clock::from_u64(c.clock),
                                        c.journals,
                                    ))
                                })
                                .collect::<tonic::Result<_>>()?;

                        if let Some(leader_commit) = publisher.commit_intents() {
                            all_commits.push(leader_commit);
                        }

                        let intents =
                            publisher::intents::build_transaction_intents(&all_commits, None);

                        Ok((publisher, intents))
                    }
                    .boxed(),
                );
            }

            fsm::Action::WriteIntents { ack_intents } => {
                service_kit::event!(
                    tracing::Level::DEBUG,
                    "leader",
                    "starting ACK intents write"
                );
                let mut publisher = self
                    .parked_publisher
                    .take()
                    .expect("publisher owned at WriteIntents dispatch");

                self.intents_write_fut = Some(
                    async move {
                        () = publisher.write_intents(ack_intents).await?;
                        Ok(publisher)
                    }
                    .boxed(),
                );
            }
        }

        // All actions except for Sleep are blocking (they start IO we must
        // await before usefully re-polling the FSMs).
        Ok(crate::ACTOR_TICK_INTERVAL)
    }

    /// Receive a message from a shard. Returns the message for the
    /// FSM to consume, or `None` if this was a control message (Stop)
    /// the Actor handled itself.
    fn on_shard_rx(
        &self,
        close_requested: &mut bool,
        stopping: &mut bool,
        shard_index: usize,
        result: Option<tonic::Result<proto::Derive>>,
    ) -> anyhow::Result<Option<proto::Derive>> {
        let verify = crate::verify("Derive", "actor message", &self.task.peers[shard_index]);
        let msg = verify.not_eof(result)?;

        if matches!(msg.stop, Some(proto::Stop {})) {
            *stopping = true;
            return Ok(None);
        } else if matches!(msg.close_now, Some(proto::CloseNow { .. })) {
            *close_requested = true;
            return Ok(None);
        }

        let kind = if msg.loaded.is_some() {
            "L:Loaded"
        } else if msg.flushed.is_some() {
            "L:Flushed"
        } else if msg.stored.is_some() {
            "L:Stored"
        } else if msg.started_commit.is_some() {
            "L:StartedCommit"
        } else if msg.persisted.is_some() {
            "L:Persisted"
        } else if msg.opened.is_some() {
            "L:Opened"
        } else if msg.recover.is_some() {
            "L:Recover"
        } else if msg.stopped.is_some() {
            "L:Stopped"
        } else {
            "(other)"
        };
        service_kit::event!(
            tracing::Level::DEBUG,
            "shard",
            shard_index,
            kind,
            "received from shard",
        );

        Ok(Some(msg))
    }

    /// Synchronously fan out a single leader message to every shard.
    fn broadcast(&self, msg: proto::Derive) {
        let (head, tail) = self.shard_tx.split_first().unwrap();

        for tx in tail {
            let _ = tx.send(Ok(msg.clone()));
        }
        let _ = head.send(Ok(msg)); // Avoid a clone (single-shard common case).
    }
}

fn now_clock() -> uuid::Clock {
    let now = tokens::now();
    uuid::Clock::from_unix(now.timestamp() as u64, now.timestamp_subsec_nanos())
}

async fn maybe_fut<T>(opt: &mut Option<BoxFuture<'static, T>>) -> Option<T> {
    match opt.as_mut() {
        Some(fut) => Some(fut.await),
        None => std::future::pending().await,
    }
}

async fn next_shard_rx(
    (shard_index, mut rx): (usize, BoxStream<'static, tonic::Result<proto::Derive>>),
) -> (
    usize,
    Option<tonic::Result<proto::Derive>>,
    BoxStream<'static, tonic::Result<proto::Derive>>,
) {
    let msg = rx.next().await;
    (shard_index, msg, rx)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_actor(
        n_shards: usize,
    ) -> (
        Actor<crate::publish::RecordingPublisher, crate::TracingLogger>,
        Vec<mpsc::UnboundedReceiver<tonic::Result<proto::Derive>>>,
    ) {
        mk_logging_actor(n_shards, crate::TracingLogger)
    }

    fn mk_logging_actor<L: crate::Logger>(
        n_shards: usize,
        logger: L,
    ) -> (
        Actor<crate::publish::RecordingPublisher, L>,
        Vec<mpsc::UnboundedReceiver<tonic::Result<proto::Derive>>>,
    ) {
        let mut shard_tx = Vec::with_capacity(n_shards);
        let mut rxs = Vec::with_capacity(n_shards);
        for _ in 0..n_shards {
            let (tx, rx) = mpsc::unbounded_channel();
            shard_tx.push(tx);
            rxs.push(rx);
        }
        let task = Task {
            binding_collection_names: vec!["source/collection".to_string()],
            binding_journal_read_suffixes: vec!["pivot=00".to_string()],
            binding_transform_names: vec!["my-transform".to_string()],
            close_policy: super::super::close_policy::Policy::new(Duration::ZERO, Duration::MAX),
            max_transactions: 0,
            n_shards,
            peers: (0..n_shards).map(|i| format!("shard-{i}")).collect(),
            remote_authoritative: false,
            has_disk: false,
            shard_ref: proto_flow::ops::ShardRef::default(),
        };
        let actor = Actor::new(
            BTreeMap::new(),
            None,
            super::super::Metrics::new("test/task/shard"),
            logger,
            crate::publish::RecordingPublisher::default(),
            shard_tx,
            task,
        );
        (actor, rxs)
    }

    /// Shards must not see a clean stop of a session which lost its last logs.
    #[tokio::test]
    async fn a_failed_flush_is_not_reported_as_stopped() {
        let logger = crate::leader::fixtures::FailingFlushLogger;
        let (mut actor, mut rxs) = mk_logging_actor(1, logger);

        let err = actor
            .serve(
                fsm::Head::Stop,
                fsm::Tail::Done(Default::default()),
                crate::leader::fixtures::UnreadSession,
                vec![futures::stream::pending().boxed()],
            )
            .await
            .unwrap_err();

        assert_eq!(err.to_string(), "journal not found");
        assert!(rxs[0].try_recv().is_err());
    }

    /// A journal of `binding` carrying only a gap floor at `clock`.
    fn floor(journal: &str, binding: u16, clock: u64) -> shuffle::JournalFrontier {
        shuffle::JournalFrontier {
            journal: journal.into(),
            binding,
            gap_floor: uuid::Clock::from_u64(clock),
            ..Default::default()
        }
    }

    #[test]
    fn merge_binding_clocks_folds_and_stamps_gap_floors() {
        let (mut actor, _rxs) = mk_actor(1);
        // A floor recovered at startup is already durable, and clean.
        actor.gap_floors = BTreeMap::from([(0, (uuid::Clock::from_u64(700), false))]);

        // An eager peek's floor folds like any other.
        let mut eager = fsm::Action::Load {
            frontier: shuffle::Frontier {
                journals: vec![floor("j/a", 0, 900)],
                unresolved_hints: 1,
                ..Default::default()
            },
        };
        actor.merge_binding_clocks(&mut eager);
        assert_eq!(
            actor.gap_floors,
            BTreeMap::from([(0, (uuid::Clock::from_u64(900), true))]),
            "an eager floor advances the cumulative map",
        );

        // A resolved Load delta: older journals of binding 0 (which must not
        // regress) and a fresh binding 1, flattened to the largest floor of
        // each binding's journals.
        let mut resolved = fsm::Action::Load {
            frontier: shuffle::Frontier {
                journals: vec![
                    floor("j/a", 0, 300),
                    floor("j/b", 0, 500),
                    floor("j/b", 1, 800),
                    floor("j/c", 1, 900),
                ],
                ..Default::default()
            },
        };
        actor.merge_binding_clocks(&mut resolved);
        assert_eq!(
            actor.gap_floors,
            BTreeMap::from([
                (0, (uuid::Clock::from_u64(900), true)),
                (1, (uuid::Clock::from_u64(900), true))
            ]),
        );

        let mut action = fsm::Action::Persist {
            persist: proto::Persist {
                committed_frontier: Some(shuffle::proto::Frontier::default()),
                ..Default::default()
            },
        };
        actor.merge_binding_clocks(&mut action);

        let fsm::Action::Persist { persist } = &action else {
            panic!("expected Persist");
        };
        assert_eq!(persist.gap_floors, BTreeMap::from([(0, 900), (1, 900)]));

        // Binding 0 holds and binding 1 rises: the next Persist writes only
        // binding 1, and the one after that writes nothing.
        let mut load = fsm::Action::Load {
            frontier: shuffle::Frontier {
                journals: vec![floor("j/a", 0, 900), floor("j/c", 1, 1_000)],
                ..Default::default()
            },
        };
        actor.merge_binding_clocks(&mut load);

        for want in [BTreeMap::from([(1, 1_000)]), BTreeMap::new()] {
            let mut action = fsm::Action::Persist {
                persist: proto::Persist::default(),
            };
            actor.merge_binding_clocks(&mut action);
            let fsm::Action::Persist { persist } = &action else {
                panic!("expected Persist");
            };
            assert_eq!(persist.gap_floors, want);
        }
    }
}
