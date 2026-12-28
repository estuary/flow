use super::{LoadKeys, Task, boundaries::Boundaries, drain, scan};
use crate::shard::connector;
use crate::{patches, proto};
use anyhow::Context;
use bytes::Bytes;
use futures::{FutureExt, StreamExt, future, future::BoxFuture};
use proto_flow::materialize;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::mpsc;

use crate::proto::materialize::flushed::Binding as FlushedBinding;

/// Phase of the shard transaction which are incrementally driven by Actor.
pub(super) enum Phase {
    Idle {
        accumulator: crate::Accumulator,
        shuffle_reader: shuffle::log::Reader,
        shuffle_remainders: VecDeque<shuffle::log::Remainder>,
    },
    Scanning(scan::Scanner),
    Draining(drain::Drainer),
}

/// Shard-side materialization reactor for one joined leader session.
pub(super) struct Actor {
    // Per-binding backfill-truncation boundaries. Both the scanner and
    // asynchronous Loaded handling classify ingress documents against them,
    // and an advancing boundary truncates the accumulator at L:Load receipt.
    boundaries: Boundaries,
    // FIFO of outbound connector requests, drained head-first into
    // `connector_tx` as channel capacity permits.
    connector_pending: VecDeque<materialize::Request>,
    // Bounded channel out to the connector subprocess.
    connector_tx: mpsc::Sender<connector::proto::Request>,
    // RocksDB, when a Persist is not in flight.
    db: Option<crate::shard::RocksDB>,
    // RocksDB future when a Persist is in flight. Resolves to the reply the
    // leader awaits: a `Persisted` echo, or (when `rescan`) a fresh
    // `Recover` reflecting the just-written on-disk state.
    db_persist_fut:
        Option<BoxFuture<'static, anyhow::Result<(crate::shard::RocksDB, proto::Materialize)>>>,
    // When true, don't suppress C:Load for keys less-than `max_keys`.
    disable_load_optimization: bool,
    // This shard's disk, if it has one; parked while a prepare borrows it, and
    // until its prepared delta is acknowledged.
    disk: Option<Option<crate::shard::disk::Attached>>,
    // The disk, while its prepared delta awaits `L:Acknowledge`.
    disk_prepared: Option<crate::shard::disk::Attached>,
    // The disk's prepare. Resolves to the disk, and the `L:StartedCommit` which
    // carries its delta's ACK intents.
    disk_prepare_fut: Option<
        BoxFuture<'static, anyhow::Result<(crate::shard::disk::Attached, proto::Materialize)>>,
    >,
    // Wire codec negotiated with the connector.
    codec: connector_init::Codec,
    // Channel for sending to the controller. Used only to relay the leader's
    // Synced, which the controller (not this actor) acts upon.
    controller_tx: mpsc::UnboundedSender<tonic::Result<proto::Materialize>>,
    // Aggregate active bindings of a pending Flushed response.
    flushed: HashMap<u32, FlushedBinding>,
    // Error of the transaction's first invalid source document.
    validation_error: Option<anyhow::Error>,
    // Channel for sending to the leader.
    leader_tx: mpsc::UnboundedSender<proto::Materialize>,
    // Keys for which we've sent C:Load in the current transaction.
    load_keys: LoadKeys,
    // Running maximum observed key (committed, current), one entry per binding.
    // The current key ratchets up during frontier scans, and is rotated into
    // committed at transaction close (and not before; this lets us filter keys
    // above "committed" but below "current" during scans).
    max_keys: Vec<(Bytes, Bytes)>,
    // Per-session metrics counters.
    metrics: super::Metrics,
    // Task being executed.
    task: Arc<Task>,
    // When Some, a deadline at which we ask the leader for a graceful session
    // stop, ahead of the expiry of IAM credentials injected into the connector
    // config. The session's restart re-runs the connector with fresh tokens.
    // Consumed once at `serve` entry into a hoisted timer.
    token_restart_at: Option<tokio::time::Instant>,
}

impl Actor {
    pub fn new(
        codec: connector_init::Codec,
        connector_tx: mpsc::Sender<connector::proto::Request>,
        controller_tx: mpsc::UnboundedSender<tonic::Result<proto::Materialize>>,
        db: crate::shard::RocksDB,
        disable_load_optimization: bool,
        disk: Option<crate::shard::disk::Attached>,
        leader_tx: mpsc::UnboundedSender<proto::Materialize>,
        max_keys: Vec<(Bytes, Bytes)>,
        metrics: super::Metrics,
        task: Arc<Task>,
        token_restart_at: Option<std::time::SystemTime>,
    ) -> Self {
        // Map the wall-clock deadline onto the monotonic clock driving `serve`.
        let token_restart_at = token_restart_at.map(|at| {
            let delay = at
                .duration_since(std::time::SystemTime::now())
                .unwrap_or_default();
            tokio::time::Instant::now() + delay
        });

        Self {
            boundaries: Boundaries::new(task.bindings.len()),
            connector_pending: VecDeque::new(),
            connector_tx,
            controller_tx,
            db: Some(db),
            db_persist_fut: None,
            disable_load_optimization,
            disk: Some(disk),
            disk_prepared: None,
            disk_prepare_fut: None,
            codec,
            flushed: HashMap::new(),
            validation_error: None,
            leader_tx,
            load_keys: Default::default(),
            max_keys,
            metrics,
            task,
            token_restart_at,
        }
    }

    // An error is traced at `debug`. The controller logs it to the task.
    #[tracing::instrument(level = "debug", err(Debug, level = "debug"), skip_all)]
    pub async fn serve<Ctrl, Ldr>(
        mut self,
        accumulator: crate::Accumulator,
        connector_rx: &mut connector::Responses,
        controller_rx: &mut Ctrl,
        leader_rx: &mut Ldr,
        logger: &impl crate::Logger,
        max_pinned_segments: usize,
        shuffle_reader: shuffle::log::Reader,
    ) -> anyhow::Result<(crate::shard::RocksDB, Option<crate::shard::disk::Attached>)>
    where
        Ctrl: futures::Stream<Item = tonic::Result<proto::Materialize>> + Send + Unpin + 'static,
        Ldr: futures::Stream<Item = tonic::Result<proto::Materialize>> + Send + Unpin + 'static,
    {
        let mut phase = Phase::Idle {
            accumulator,
            shuffle_reader,
            shuffle_remainders: VecDeque::new(),
        };
        let mut loop_count: u64 = 0;
        let mut pinned_stop_sent = false;

        let mut ticker = tokio::time::interval(crate::ACTOR_TICK_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        // IAM token-restart deadline, consumed once at loop entry and hoisted out
        // of the `select!` (which rebuilds its arms every iteration).
        // `far_future` stands in for "no injected credentials, never restart".
        let mut token_restart = std::pin::pin!(tokio::time::sleep_until(
            self.token_restart_at.unwrap_or_else(crate::far_future)
        ));

        loop {
            loop_count += 1;

            let phase_kind = match &phase {
                Phase::Idle { .. } => "idle",
                Phase::Scanning(_) => "scanning",
                Phase::Draining(_) => "draining",
            };
            tracing::trace!(
                loop_count,
                connector_pending_len = self.connector_pending.len(),
                loaded_bindings = self.flushed.len(),
                persist_in_flight = self.db_persist_fut.is_some(),
                phase = phase_kind,
                "shard materialize Actor::serve iteration"
            );

            // Scanning and Draining `continue` below without awaiting, and a
            // scan of an append-only binding emits no C:Load at all, so a large
            // transaction would otherwise monopolize the single-threaded runtime
            // and starve the connector's h2 keep-alive, killing the connection.
            if loop_count % 64 == 0 {
                tokio::task::yield_now().await;
            }

            // Perform non-blocking sends of pending connector requests.
            let wake_connector_tx = self.try_connector_tx();

            // Attempt to drive `phase` forward. On success we loop to
            // immediately start IO, falling through to the select below only
            // if we can't immediately send to `connector_tx`.
            if !self.connector_pending.is_empty() {
                // Channel is stuffed -- don't allow further requests to queue.
            } else if let Phase::Scanning(mut scanner) = phase {
                if scanner.step(
                    &self.task,
                    &mut self.validation_error,
                    &self.boundaries,
                    &mut self.load_keys,
                    &mut self.max_keys,
                    self.disable_load_optimization,
                    self.codec,
                    &mut self.connector_pending,
                )? {
                    phase = Phase::Scanning(scanner);
                } else {
                    let (accumulator, shuffle_reader, shuffle_remainders, active) =
                        scanner.into_parts();

                    let combiner_bytes = accumulator.combiner_byte_usage();
                    service_kit::event!(
                        tracing::Level::DEBUG,
                        "leader",
                        active_bindings = active.len(),
                        combiner_bytes,
                        "sending L:Loaded after frontier scan",
                    );
                    self.metrics.scans_completed.increment(1);

                    _ = self.leader_tx.send(proto::Materialize {
                        loaded: Some(proto::materialize::Loaded {
                            bindings: active.into_values().collect(),
                            combiner_usage_bytes: combiner_bytes,
                        }),
                        ..Default::default()
                    });

                    // Don't hold open a transaction which will fail.
                    if self.validation_error.is_some() {
                        _ = self.leader_tx.send(proto::Materialize {
                            close_now: Some(proto::CloseNow { seq: 0 }),
                            ..Default::default()
                        });
                    }

                    if crate::shard::stop_for_pinned_segments(
                        &mut pinned_stop_sent,
                        shuffle::log::pinned_segments(&shuffle_remainders),
                        max_pinned_segments,
                    ) {
                        _ = self.leader_tx.send(proto::Materialize {
                            stop: Some(proto::Stop {}),
                            ..Default::default()
                        });
                    }

                    phase = Phase::Idle {
                        accumulator,
                        shuffle_reader,
                        shuffle_remainders,
                    };
                }
                continue;
            } else if let Phase::Draining(mut drainer) = phase {
                if let Some(request) = drainer.step(&self.task.bindings, self.codec)? {
                    self.connector_pending.push_back(request);
                    phase = Phase::Draining(drainer);
                } else {
                    let (accumulator, shuffle_reader, shuffle_remainders, active) =
                        drainer.into_parts()?;

                    service_kit::event!(
                        tracing::Level::DEBUG,
                        "leader",
                        active_bindings = active.len(),
                        "sending L:Stored after memtable drain",
                    );
                    self.metrics.drains_completed.increment(1);

                    _ = self.leader_tx.send(proto::Materialize {
                        stored: Some(proto::materialize::Stored { bindings: active }),
                        ..Default::default()
                    });
                    phase = Phase::Idle {
                        accumulator,
                        shuffle_reader,
                        shuffle_remainders,
                    };
                }
                continue;
            }

            tokio::select! {
                biased;

                // Prioritize moving connector messages and logs (high volume).
                msg = connector::next(connector_rx, logger, connector::unwrap_materialize) => {
                    self.on_connector_response(&mut phase, msg)?;
                }
                // Next, a leader message.
                msg = leader_rx.next() => {
                    let (next, stopped) = match self.on_leader_message(phase, msg) {
                        Ok(ok) => ok,
                        Err(err) => return Err(connector::prefer_error(connector_rx, logger, &self.controller_tx, "Materialize", err).await),
                    };
                    phase = next;

                    if stopped {
                        break;
                    }
                }
                // Next, a controller message.
                msg = controller_rx.next() => {
                    self.on_controller_request(msg)?;
                }
                // Next, a Persist completion. `response` is a `Persisted` echo,
                // or a fresh `Recover` when the Persist requested a rescan.
                result = maybe_fut(&mut self.db_persist_fut) => {
                    let (db, response) = result?;
                    self.db = Some(db);

                    service_kit::event!(
                        tracing::Level::DEBUG,
                        "leader",
                        rescan = response.recover.is_some(),
                        "RocksDB persist completed; replying to leader",
                    );
                    self.metrics.persists.increment(1);

                    _ = self.leader_tx.send(response);
                }
                // Next, a disk's prepare. `response` is the `L:StartedCommit` which
                // carries its delta's ACK intents.
                result = maybe_fut(&mut self.disk_prepare_fut) => {
                    let (disk, response) = result?;
                    self.disk_prepared = Some(disk);

                    _ = self.leader_tx.send(response);
                }
                // Next, wait for capacity to send to the connector.
                true = wake_connector_tx => {}
                // Next, a graceful session restart ahead of IAM token expiry.
                // The leader Stops at the next transaction boundary, and the
                // restarted session mints fresh tokens for the connector.
                _ = token_restart.as_mut() => {
                    service_kit::event!(
                        tracing::Level::INFO,
                        "leader",
                        "injected IAM credentials expire soon; requesting graceful session stop",
                    );
                    _ = self.leader_tx.send(proto::Materialize {
                        stop: Some(proto::Stop {}),
                        ..Default::default()
                    });
                    // A fired `Sleep` stays Ready, so disarm to keep this arm
                    // from winning every later iteration.
                    token_restart.as_mut().reset(crate::far_future());
                }
                // Periodic tick ensures the iteration trace fires even when otherwise idle.
                _ = ticker.tick() => {}
            }
        }

        // We observed L:Stopped, which the leader sends only at a transaction
        // boundary. The leader is concurrently closing its shuffle
        // SessionClient, and drops our channel once the shuffle topology has
        // drained, delivering the EOF we await next.
        if !matches!(phase, Phase::Idle { .. }) {
            anyhow::bail!("leader sent Stopped while shard was not idle");
        }

        // The leader can stop right after a commit lands, without `L:Acknowledge`.
        let disk = match self.disk_prepared.take() {
            Some(mut disk) => {
                () = disk.acknowledge();
                Some(disk)
            }
            None => self
                .disk
                .take()
                .context("leader Stopped while a disk prepare is in flight")?,
        };

        // After Stopped and shuffle session drain, the leader's stream must EOF.
        let verify = crate::verify("Materialize", "leader EOF after Stopped", "leader");
        verify.eof(leader_rx.next().await)?;

        // Leader-protocol invariant: the leader does not send L:Stopped while a
        // Persist is outstanding — every L:Persist is acknowledged with
        // L:Persisted before L:Stopped.
        let Some(db) = self.db.take() else {
            anyhow::bail!("leader Stopped while a Persist is in flight");
        };

        Ok((db, disk))
    }

    fn try_connector_tx(&mut self) -> impl Future<Output = bool> + 'static {
        // Closure for mapping an OwnedPermit Result to Ok (our "poll again" signal).
        let ok = |result: Result<_, _>| result.is_ok();
        // Future which represents an absence of an awake signal.
        let idle = future::Either::Right(std::future::ready(false));

        if self.connector_pending.is_empty() {
            return idle;
        } else if let Ok(permits) = self
            .connector_tx
            .try_reserve_many(self.connector_pending.len())
        {
            for (request, permit) in self.connector_pending.drain(..).zip(permits) {
                permit.send(connector::wrap_materialize(request));
            }
            return idle;
        }

        // We have only partial capacity to send, which is common: a scan step
        // queues a whole block of requests against a small channel. Draining the
        // front of a VecDeque leaves its tail in place. Note the sender may race
        // sends, so account for capacity > connector_pending having opened up.
        let n = self
            .connector_tx
            .capacity()
            .min(self.connector_pending.len());

        match self.connector_tx.try_reserve_many(n) {
            Ok(permits) => {
                for (request, permit) in self.connector_pending.drain(..n).zip(permits) {
                    permit.send(connector::wrap_materialize(request));
                }
            }
            // Sends to the connector are best-effort: a Closed channel means the
            // connector exited, which surfaces on the receive side rather than
            // here. `capacity()` is blind to closure, so Closed is reachable
            // despite the capacity just observed. Drop what's pending.
            Err(mpsc::error::TrySendError::Closed(())) => {
                self.connector_pending.clear();
                return idle;
            }
            Err(mpsc::error::TrySendError::Full(())) => {
                unreachable!("capacity was just observed and we are the sole sender")
            }
        }
        // Wake when more capacity becomes available.
        future::Either::Left(self.connector_tx.clone().reserve_owned().map(ok))
    }

    fn on_leader_message(
        &mut self,
        phase: Phase,
        msg: Option<tonic::Result<proto::Materialize>>,
    ) -> anyhow::Result<(Phase, bool)> {
        let verify = crate::verify("Materialize", "leader message", "leader");
        let msg = verify.not_eof(msg)?;

        if msg.stopped.is_some() {
            return Ok((phase, true));
        } else if let Some(synced) = msg.synced {
            // Relay unmodified: the controller drives the sync-now barrier.
            _ = self.controller_tx.send(Ok(proto::Materialize {
                synced: Some(synced),
                ..Default::default()
            }));
            return Ok((phase, false));
        } else if let Some(proto::materialize::Load {
            frontier: Some(proto),
        }) = msg.load
        {
            let frontier =
                shuffle::Frontier::decode(proto).context("invalid Frontier on L:Load")?;

            let Phase::Idle {
                mut accumulator,
                shuffle_reader,
                shuffle_remainders,
            } = phase
            else {
                anyhow::bail!("L:Load received while actor is not idle");
            };

            // When a boundary first advances, truncate the accumulator to
            // reclassify everything it already holds (MemTable purge/flag plus a
            // spilled-segment fence). Adds after this point self-classify: the
            // scan drops pre-boundary sources, Loaded rows split by UUID clock.
            for (binding, clock) in &frontier.latest_backfill_begin {
                if self.boundaries.observe_begin(*binding as usize, *clock) {
                    accumulator.truncate(*binding as usize);
                }
            }

            let scanner =
                scan::Scanner::new(accumulator, frontier, shuffle_reader, shuffle_remainders)?;
            return Ok((Phase::Scanning(scanner), false));
        } else if let Some(proto::materialize::Flush {
            connector_patches_json,
            backfill_begins,
            backfill_completes,
        }) = msg.flush
        {
            // The leader sends L:Flush only after the previous transaction is
            // acknowledged. Failing any sooner could cut off that acknowledgement.
            if let Some(err) = self.validation_error.take() {
                return Err(err);
            }

            // Forward the markers; the connector self-selects whether to act,
            // per its key range.
            self.connector_pending.push_back(materialize::Request {
                kind: Some(materialize::request::Kind::Flush(
                    materialize::request::Flush {
                        state_patches_json: connector_patches_json,
                        backfill_begins: Self::project_backfill_begins(backfill_begins),
                        backfill_completes: Self::project_backfill_completes(backfill_completes),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            });
        } else if let Some(proto::materialize::Store {}) = msg.store {
            let Phase::Idle {
                accumulator,
                shuffle_reader,
                shuffle_remainders,
            } = phase
            else {
                anyhow::bail!("L:Store received while actor is not idle");
            };

            // Clear and partially release `load_keys` memory before the next scan.
            let load_keys_len = self.load_keys.len();
            self.load_keys.clear();
            self.load_keys.shrink_to(load_keys_len / 2);

            // Rotate a changed `next_max` into `prev_max` for each of `max_keys`.
            for (prev_max, next_max) in self.max_keys.iter_mut() {
                if !next_max.is_empty() {
                    *prev_max = std::mem::take(next_max);
                }
            }

            let drainer = drain::Drainer::new(accumulator, shuffle_reader, shuffle_remainders)?;
            return Ok((Phase::Draining(drainer), false));
        } else if let Some(proto::materialize::StartCommit {
            connector_checkpoint,
            connector_patches_json,
        }) = msg.start_commit
        {
            self.connector_pending.push_back(materialize::Request {
                kind: Some(materialize::request::Kind::StartCommit(
                    materialize::request::StartCommit {
                        runtime_checkpoint: connector_checkpoint,
                        state_patches_json: connector_patches_json,
                    },
                )),
                ..Default::default()
            });
        } else if let Some(proto::materialize::Acknowledge {
            connector_patches_json,
        }) = msg.acknowledge
        {
            // A session's first `L:Acknowledge` is for a commit which the disk
            // already acknowledged, at the last session's stop or at attach.
            if let Some(mut disk) = self.disk_prepared.take() {
                () = disk.acknowledge();
                self.disk = Some(Some(disk));
            }
            self.connector_pending.push_back(materialize::Request {
                kind: Some(materialize::request::Kind::Acknowledge(
                    materialize::request::Acknowledge {
                        state_patches_json: connector_patches_json,
                    },
                )),
                ..Default::default()
            });
        } else if let Some(persist) = msg.persist {
            let seq_no = persist.seq_no;
            let rescan = persist.rescan;

            let db = self
                .db
                .take()
                .context("received L:Persist while a Persist is already in flight")?;
            let task = Arc::clone(&self.task);

            self.db_persist_fut = Some(
                async move {
                    let db = db.persist(&persist, &task.binding_state_keys).await?;

                    if !rescan {
                        let response = proto::Materialize {
                            persisted: Some(proto::Persisted { seq_no }),
                            ..Default::default()
                        };
                        return Ok((db, response));
                    }

                    // Rescan Persist (leader startup reconciliation): re-scan the
                    // freshly-written DB and reply Recover so the leader observes
                    // the reconciled on-disk state.
                    let (db, recover) = db
                        .scan(task.binding_state_keys.iter())
                        .await
                        .context("re-scanning RocksDB after rescan Persist")?;
                    let response = proto::Materialize {
                        recover: Some(recover),
                        ..Default::default()
                    };
                    Ok((db, response))
                }
                .boxed(),
            );
        } else {
            return Err(verify.fail_msg(msg));
        }

        Ok((phase, false))
    }

    /// Project the leader's forwarded begin markers into connector-facing
    /// notifications, converting each clock — the truncation boundary — to a
    /// wall-clock Timestamp.
    fn project_backfill_begins(
        events: Vec<proto::materialize::flush::BackfillBegin>,
    ) -> Vec<materialize::request::flush::BackfillBegin> {
        events
            .into_iter()
            .map(|e| materialize::request::flush::BackfillBegin {
                binding: e.binding,
                timestamp: proto_gazette::uuid::Clock::from_u64(e.clock).to_pb_json_timestamp(),
            })
            .collect()
    }

    /// Project the leader's forwarded complete markers into connector-facing
    /// notifications. See [`Self::project_backfill_begins`]; the clock is the
    /// completed backfill's begin (truncation) boundary.
    fn project_backfill_completes(
        events: Vec<proto::materialize::flush::BackfillComplete>,
    ) -> Vec<materialize::request::flush::BackfillComplete> {
        events
            .into_iter()
            .map(|e| materialize::request::flush::BackfillComplete {
                binding: e.binding,
                timestamp: proto_gazette::uuid::Clock::from_u64(e.clock).to_pb_json_timestamp(),
            })
            .collect()
    }

    fn on_connector_response(
        &mut self,
        phase: &mut Phase,
        resp: Option<tonic::Result<materialize::Response>>,
    ) -> anyhow::Result<()> {
        let verify = crate::verify_connector("Materialize", "connector response");
        let resp = verify.not_eof(resp)?;

        if let Some(materialize::response::Kind::Loaded(materialize::response::Loaded {
            binding,
            doc_json,
        })) = resp.kind
        {
            let active = self
                .flushed
                .entry(binding)
                .or_insert_with(|| FlushedBinding {
                    index: binding,
                    ..Default::default()
                });
            active.loaded_docs_total += 1;
            active.loaded_bytes_total += doc_json.len() as u64;

            self.metrics.loaded_docs.increment(1);
            self.metrics.loaded_bytes.increment(doc_json.len() as u64);

            // C:Loaded responses arrive at the connector's pace, which may
            // straddle phase transitions:
            // * Phase::Scanning — a common case, mid-scan response.
            // * Phase::Idle — the connector is still draining responses for
            //   prior C:Load requests after the Scanner finished and we sent
            //   L:Loaded back to the leader (often triggered by C:Flush).
            //   The Idle and Scanning phases share the same accumulator,
            //   so we add the doc to it identically.
            // * Phase::Draining — must not happen: the leader sends L:Store
            //   only after every shard's L:Flushed, which we send only after
            //   C:Flushed, which ends the connector's Loaded phase.
            let accumulator = match phase {
                Phase::Idle { accumulator, .. } => accumulator,
                Phase::Scanning(scanner) => scanner.accumulator(),
                Phase::Draining(_) => {
                    anyhow::bail!("C:Loaded received while actor is draining")
                }
            };
            let binding_index = binding as usize;
            let binding_spec =
                self.task.bindings.get(binding_index).ok_or_else(|| {
                    anyhow::anyhow!("Loaded binding {binding_index} out of range")
                })?;
            let source = &self.task.sources[binding_spec.source as usize];

            let (memtable, _alloc, doc) = accumulator
                .parse_json_doc(&doc_json)
                .with_context(|| format!("parsing loaded doc for {}", source.collection_name))?;

            // Classify by the row's embedded document-UUID clock, not message
            // timing: staleness reflects when the row was last STORED, and a row
            // can load stale many transactions after its binding was truncated.
            // A never-truncated binding needs no classification (nor a UUID).
            let stale = if !self.boundaries.has_boundary(binding_index) {
                false
            } else if let Some(doc::HeapNode::String(uuid)) = source.document_uuid_ptr.query(&doc) {
                let (_, clock, _) = proto_gazette::uuid::parse_str(uuid).with_context(|| {
                    format!(
                        "loaded doc for {} has an unparseable document UUID {uuid:?}",
                        source.collection_name,
                    )
                })?;
                self.boundaries.is_stale(binding_index, clock)
            } else {
                anyhow::bail!(
                    "loaded doc for {} is being backfill-truncated but has no document UUID \
                     at {}; the materialization must store the root document \
                     (flow_document) or reconstruct its UUID",
                    source.collection_name,
                    source.document_uuid_ptr,
                );
            };
            if stale {
                memtable.add_stale_front(binding_index as u16, doc)?;
            } else {
                memtable.add(binding_index as u16, doc, true)?;
            }
        } else if let Some(materialize::response::Kind::Flushed(materialize::response::Flushed {
            state,
        })) = resp.kind
        {
            let bindings = std::mem::take(&mut self.flushed).into_values().collect();
            _ = self.leader_tx.send(proto::Materialize {
                flushed: Some(proto::materialize::Flushed {
                    bindings,
                    connector_patches_json: patches::encode_connector_state(state),
                }),
                ..Default::default()
            });
        } else if let Some(materialize::response::Kind::StartedCommit(
            materialize::response::StartedCommit { state },
        )) = resp.kind
        {
            let connector_patches_json = patches::encode_connector_state(state);

            match self
                .disk
                .take()
                .context("C:StartedCommit while the disk is preparing or unacknowledged")?
            {
                Some(mut disk) => {
                    self.disk_prepare_fut = Some(
                        async move {
                            let disk_ack_intents = disk.prepare().await?;

                            let response = proto::Materialize {
                                started_commit: Some(proto::materialize::StartedCommit {
                                    connector_patches_json,
                                    disk_ack_intents,
                                }),
                                ..Default::default()
                            };
                            Ok((disk, response))
                        }
                        .boxed(),
                    );
                }
                None => {
                    self.disk = Some(None);
                    _ = self.leader_tx.send(proto::Materialize {
                        started_commit: Some(proto::materialize::StartedCommit {
                            connector_patches_json,
                            ..Default::default()
                        }),
                        ..Default::default()
                    });
                }
            }
        } else if let Some(materialize::response::Kind::Acknowledged(
            materialize::response::Acknowledged { state },
        )) = resp.kind
        {
            _ = self.leader_tx.send(proto::Materialize {
                acknowledged: Some(proto::materialize::Acknowledged {
                    connector_patches_json: patches::encode_connector_state(state),
                }),
                ..Default::default()
            });
        } else {
            return Err(verify.fail_msg(resp));
        }

        Ok(())
    }

    fn on_controller_request(
        &mut self,
        msg: Option<tonic::Result<proto::Materialize>>,
    ) -> anyhow::Result<()> {
        let verify = crate::verify("Materialize", "Stop or CloseNow", "controller");
        let msg = verify.not_eof(msg)?;

        if matches!(msg.stop, Some(proto::Stop {})) {
            _ = self.leader_tx.send(proto::Materialize {
                stop: Some(proto::Stop {}),
                ..Default::default()
            });
        } else if let Some(close_now) = msg.close_now {
            // Relayed unmodified: `seq` is the controller's, and the leader
            // echoes it back as `Synced.close_request_seq`.
            _ = self.leader_tx.send(proto::Materialize {
                close_now: Some(close_now),
                ..Default::default()
            });
        } else {
            return Err(verify.fail_msg(msg));
        }
        Ok(())
    }
}

async fn maybe_fut<T>(opt: &mut Option<BoxFuture<'static, T>>) -> T {
    match opt.as_mut() {
        Some(fut) => {
            let result = fut.await;
            *opt = None;
            result
        }
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shard::materialize::task::{Binding, Source};
    use proto_flow::flow;
    use proto_flow::materialize::{request, response};
    use tokio_stream::wrappers::UnboundedReceiverStream;

    /// An empty Task: no bindings, no sources, no persisted state keys.
    fn empty_task() -> Arc<Task> {
        Arc::new(Task {
            bindings: Vec::new(),
            sources: Vec::new(),
            binding_state_keys: Vec::new(),
        })
    }

    fn make_idle_phase() -> Phase {
        let accumulator = crate::Accumulator::new(empty_task().combine_spec().unwrap()).unwrap();
        let shuffle_reader = shuffle::log::Reader::new(std::path::Path::new("/dev/null"), 0);
        Phase::Idle {
            accumulator,
            shuffle_reader,
            shuffle_remainders: VecDeque::new(),
        }
    }

    /// Wrap a connector response as the Connector RPC delivers it.
    fn wrap(response: materialize::Response) -> tonic::Result<connector::proto::Response> {
        Ok(connector::proto::Response {
            kind: Some(connector::proto::response::Kind::Materialize(response)),
            ..Default::default()
        })
    }

    /// Unwrap a request the actor sent to its connector.
    fn unwrap(request: connector::proto::Request) -> materialize::Request {
        let connector::proto::request::Kind::Materialize(request) =
            request.kind.expect("wrapped request")
        else {
            panic!("actor sent a non-materialize request")
        };
        request
    }

    fn make_actor() -> (
        Actor,
        mpsc::UnboundedReceiver<proto::Materialize>,
        mpsc::Receiver<connector::proto::Request>,
    ) {
        let (leader_tx, leader_rx) = mpsc::unbounded_channel();
        let (connector_tx, connector_rx) = mpsc::channel(8);
        let (controller_tx, _controller_rx) = mpsc::unbounded_channel();

        (
            Actor {
                boundaries: Boundaries::new(0),
                connector_pending: VecDeque::new(),
                connector_tx,
                controller_tx,
                db: None,
                db_persist_fut: None,
                disable_load_optimization: false,
                disk: Some(None),
                disk_prepared: None,
                disk_prepare_fut: None,
                codec: connector_init::Codec::Proto,
                leader_tx,
                load_keys: Default::default(),
                flushed: HashMap::new(),
                validation_error: None,
                max_keys: Vec::new(),
                metrics: super::super::Metrics::new("test/shard"),
                task: empty_task(),
                token_restart_at: None,
            },
            leader_rx,
            connector_rx,
        )
    }

    #[tokio::test]
    async fn acknowledge_round_trip_forwards_patches() {
        let (mut actor, mut leader_rx, mut connector_rx) = make_actor();
        let patches = Bytes::from_static(br#"[{"ok":true}]"#);

        let (_phase, _stop) = actor
            .on_leader_message(
                make_idle_phase(),
                Some(Ok(proto::Materialize {
                    acknowledge: Some(proto::materialize::Acknowledge {
                        connector_patches_json: patches.clone(),
                    }),
                    ..Default::default()
                })),
            )
            .unwrap();

        // Drive the non-blocking send of the pending connector request.
        _ = actor.try_connector_tx();

        let request = unwrap(connector_rx.recv().await.unwrap());
        let Some(request::Kind::Acknowledge(ack)) = request.kind else {
            panic!("connector receives C:Acknowledge, got {request:?}")
        };
        assert_eq!(ack.state_patches_json, patches);

        let mut phase = make_idle_phase();
        actor
            .on_connector_response(
                &mut phase,
                Some(Ok(materialize::Response {
                    kind: Some(response::Kind::Acknowledged(response::Acknowledged {
                        state: Some(flow::ConnectorState {
                            updated_json: Bytes::from_static(br#"{"done":true}"#),
                            merge_patch: true,
                        }),
                    })),
                    ..Default::default()
                })),
            )
            .unwrap();

        let response = leader_rx.recv().await.unwrap();
        assert_eq!(
            response.acknowledged.unwrap().connector_patches_json,
            Bytes::from_static(b"[{\"done\":true}\t]")
        );
    }

    fn scan_block(
        task: &Task,
        [first, second]: [serde_json::Value; 2],
    ) -> anyhow::Result<(
        scan::Scanner,
        Option<anyhow::Error>,
        VecDeque<materialize::Request>,
    )> {
        use crate::leader::fixtures;
        use proto_gazette::uuid::Clock;

        let journal = "test/collection";
        let producer = fixtures::pf(1, Clock::from_u64(2), Clock::zero(), -1);
        let alloc = doc::HeapNode::new_allocator();
        let mut validators = task.source_validators()?;
        let mut entry = |key: serde_json::Value, clock| {
            let node = doc::HeapNode::from_node(&serde_json::json!({ "key": key }), &alloc);
            let packed = tuple::pack(&(doc::SerPolicy::noop().on(&key),));
            let archive = node.to_archive();
            let flags = shuffle::validation_flags(
                &mut validators[0],
                doc::ArchivedNode::from_archive(&archive),
            );
            let meta = shuffle::log::BlockMeta {
                binding: 0,
                journal_bid: 0,
                producer_bid: 0,
                flags,
                clock,
            };
            let archive = bytes::Bytes::from(archive.to_vec());
            (meta, archive.len() as u32, packed.into(), archive)
        };

        let dir = tempfile::tempdir()?;
        let mut writer = shuffle::log::Writer::new(dir.path(), 0)?;
        let (lsn, _) = writer.append_block(
            [(journal.to_string(), 0)].into(),
            [(producer.producer, 0)].into(),
            vec![entry(first, 1), entry(second, 2)],
        )?;
        let mut frontier = fixtures::frontier(journal, 0, vec![producer]);
        frontier.flushed_lsn.push(lsn);

        let mut scanner = scan::Scanner::new(
            crate::Accumulator::new(task.combine_spec()?)?,
            frontier,
            shuffle::log::Reader::new(dir.path(), 0),
            VecDeque::new(),
        )?;
        let mut validation_error = None;
        let mut out = VecDeque::new();
        while scanner.step(
            task,
            &mut validation_error,
            &Boundaries::new(1),
            &mut LoadKeys::default(),
            &mut [(Bytes::new(), Bytes::new())],
            true, // Disable the load optimization.
            connector_init::Codec::Json,
            &mut out,
        )? {}

        Ok((scanner, validation_error, out))
    }

    #[test]
    fn scan_stores_lone_deletes() -> anyhow::Result<()> {
        let mut task = backfill_task();
        Arc::get_mut(&mut task).unwrap().sources[0].read_schema_json = bytes::Bytes::from_static(
            br#"{
                "if": {"properties": {"key": {"const": "a"}}},
                "then": {"reduce": {"strategy": "lastWriteWins", "delete": true}}
            }"#,
        );
        let (scanner, error, _) = scan_block(&task, ["a".into(), "b".into()])?;
        assert!(error.is_none());
        let (acc, reader, remainders, _) = scanner.into_parts();
        let mut drainer = drain::Drainer::new(acc, reader, remainders)?;
        let mut stores = Vec::new();
        while let Some(request) = drainer.step(&task.bindings, connector_init::Codec::Json)? {
            let Some(request::Kind::Store(store)) = request.kind else {
                panic!("expected Store");
            };
            let doc: serde_json::Value = serde_json::from_slice(&store.doc_json)?;
            stores.push((doc, store.delete, store.exists));
        }
        assert_eq!(
            stores,
            [
                (serde_json::json!({"key":"a"}), true, false),
                (serde_json::json!({"key":"b"}), false, false),
            ]
        );
        Ok(())
    }

    /// The scan doesn't fail on an invalid document. It keeps the error instead.
    #[test]
    fn scan_keeps_invalid_doc_error() -> anyhow::Result<()> {
        let (_, validation_error, out) = scan_block(&backfill_task(), [42.into(), "z".into()])?;
        let err = validation_error.expect("scan keeps the error");
        let failed = err.downcast_ref::<doc::FailedValidation>().unwrap();
        assert_eq!(failed.document, serde_json::json!({ "key": 42 }));
        assert!(
            out.is_empty(),
            "documents after the invalid one aren't loaded: {out:?}"
        );
        Ok(())
    }

    /// Drive `Actor::serve` end-to-end with mpsc channels acting as the
    /// connector, leader, and controller, walking a transaction lifecycle:
    /// Acknowledge → Flush → Store (empty drain) → StartCommit → Persist →
    /// controller Stop → controller CloseNow → leader Stopped. Each step
    /// asserts that the actor correctly translates leader commands into
    /// connector requests, fans connector responses back to the leader,
    /// forwards controller signals to the leader, and persists state to
    /// RocksDB.
    #[tokio::test]
    async fn full_lifecycle_round_trip() {
        // Actor → connector requests; the test reads as a mock connector.
        let (actor_to_conn_tx, mut actor_to_conn_rx) =
            mpsc::channel::<connector::proto::Request>(8);
        // Mock connector → actor responses.
        let (conn_to_actor_tx, conn_to_actor_rx) =
            mpsc::channel::<tonic::Result<connector::proto::Response>>(8);
        // Actor → leader; the test reads as a mock leader.
        let (actor_to_leader_tx, mut actor_to_leader_rx) =
            mpsc::unbounded_channel::<proto::Materialize>();
        // Mock leader → actor commands.
        let (leader_to_actor_tx, leader_to_actor_rx) =
            mpsc::unbounded_channel::<tonic::Result<proto::Materialize>>();
        // Controller → actor; used to drive Stop + CloseNow forwarding below.
        let (controller_to_actor_tx, controller_to_actor_rx) =
            mpsc::unbounded_channel::<tonic::Result<proto::Materialize>>();
        // Actor → controller; the test reads as a mock controller.
        let (actor_to_controller_tx, mut actor_to_controller_rx) =
            mpsc::unbounded_channel::<tonic::Result<proto::Materialize>>();

        let leader_stream = UnboundedReceiverStream::new(leader_to_actor_rx);
        let controller_stream = UnboundedReceiverStream::new(controller_to_actor_rx);

        // A real RocksDB lets the Persist step exercise the full code path.
        let db = crate::shard::RocksDB::open(None).await.unwrap();

        let actor = Actor {
            boundaries: Boundaries::new(0),
            connector_pending: VecDeque::new(),
            connector_tx: actor_to_conn_tx,
            controller_tx: actor_to_controller_tx,
            db: Some(db),
            db_persist_fut: None,
            disable_load_optimization: false,
            disk: Some(None),
            disk_prepared: None,
            disk_prepare_fut: None,
            codec: connector_init::Codec::Proto,
            leader_tx: actor_to_leader_tx,
            load_keys: Default::default(),
            flushed: HashMap::new(),
            validation_error: None,
            max_keys: Vec::new(),
            metrics: super::super::Metrics::new("test/shard"),
            task: empty_task(),
            token_restart_at: None,
        };

        let accumulator = crate::Accumulator::new(empty_task().combine_spec().unwrap()).unwrap();
        let shuffle_dir = tempfile::tempdir().unwrap();
        let shuffle_reader = shuffle::log::Reader::new(shuffle_dir.path(), 0);

        let serve_handle = tokio::spawn(async move {
            let mut leader_stream = leader_stream;
            let mut controller_stream = controller_stream;
            actor
                .serve(
                    accumulator,
                    &mut connector::Responses::new(conn_to_actor_rx),
                    &mut controller_stream,
                    &mut leader_stream,
                    &crate::TracingLogger,
                    crate::shard::max_pinned_segments(&Default::default()),
                    shuffle_reader,
                )
                .await
        });

        // 1) L:Acknowledge → C:Acknowledge → C:Acknowledged → L:Acknowledged.
        leader_to_actor_tx
            .send(Ok(proto::Materialize {
                acknowledge: Some(proto::materialize::Acknowledge {
                    connector_patches_json: Bytes::from_static(br#"[{"ack":1}]"#),
                }),
                ..Default::default()
            }))
            .unwrap();

        let req = unwrap(actor_to_conn_rx.recv().await.unwrap());
        let Some(request::Kind::Acknowledge(ack)) = req.kind else {
            panic!("connector receives C:Acknowledge, got {req:?}")
        };
        assert_eq!(
            ack.state_patches_json,
            Bytes::from_static(br#"[{"ack":1}]"#),
        );

        conn_to_actor_tx
            .send(wrap(materialize::Response {
                kind: Some(response::Kind::Acknowledged(response::Acknowledged {
                    state: Some(flow::ConnectorState {
                        updated_json: Bytes::from_static(br#"{"ack_done":true}"#),
                        merge_patch: false,
                    }),
                })),
                ..Default::default()
            }))
            .await
            .unwrap();

        let resp = actor_to_leader_rx.recv().await.unwrap();
        assert!(resp.acknowledged.is_some());

        // 2) L:Flush → C:Flush → C:Flushed → L:Flushed.
        leader_to_actor_tx
            .send(Ok(proto::Materialize {
                flush: Some(proto::materialize::Flush {
                    connector_patches_json: Bytes::from_static(br#"[{"f":1}]"#),
                    ..Default::default()
                }),
                ..Default::default()
            }))
            .unwrap();

        let req = unwrap(actor_to_conn_rx.recv().await.unwrap());
        let Some(request::Kind::Flush(flush)) = req.kind else {
            panic!("connector receives C:Flush, got {req:?}")
        };
        assert_eq!(
            flush.state_patches_json,
            Bytes::from_static(br#"[{"f":1}]"#),
        );

        conn_to_actor_tx
            .send(wrap(materialize::Response {
                kind: Some(response::Kind::Flushed(response::Flushed {
                    state: Some(flow::ConnectorState {
                        updated_json: Bytes::from_static(br#"{"flushed":true}"#),
                        merge_patch: false,
                    }),
                })),
                ..Default::default()
            }))
            .await
            .unwrap();

        let resp = actor_to_leader_rx.recv().await.unwrap();
        let flushed = resp.flushed.unwrap();
        assert!(flushed.bindings.is_empty());

        // 3) L:Store → empty drain → L:Stored.
        // With no bindings and an empty memtable, the drainer immediately
        // completes and the actor reports zero stored bindings.
        leader_to_actor_tx
            .send(Ok(proto::Materialize {
                store: Some(proto::materialize::Store {}),
                ..Default::default()
            }))
            .unwrap();

        let resp = actor_to_leader_rx.recv().await.unwrap();
        let stored = resp.stored.unwrap();
        assert!(stored.bindings.is_empty());

        // 4) L:StartCommit → C:StartCommit → C:StartedCommit → L:StartedCommit.
        leader_to_actor_tx
            .send(Ok(proto::Materialize {
                start_commit: Some(proto::materialize::StartCommit {
                    connector_checkpoint: Some(proto_gazette::consumer::Checkpoint::default()),
                    connector_patches_json: Bytes::from_static(br#"[{"sc":1}]"#),
                }),
                ..Default::default()
            }))
            .unwrap();

        let req = unwrap(actor_to_conn_rx.recv().await.unwrap());
        let Some(request::Kind::StartCommit(sc)) = req.kind else {
            panic!("connector receives C:StartCommit, got {req:?}")
        };
        assert_eq!(sc.state_patches_json, Bytes::from_static(br#"[{"sc":1}]"#),);

        conn_to_actor_tx
            .send(wrap(materialize::Response {
                kind: Some(response::Kind::StartedCommit(response::StartedCommit {
                    state: Some(flow::ConnectorState {
                        updated_json: Bytes::from_static(br#"{"sc_done":true}"#),
                        merge_patch: false,
                    }),
                })),
                ..Default::default()
            }))
            .await
            .unwrap();

        let resp = actor_to_leader_rx.recv().await.unwrap();
        assert!(resp.started_commit.is_some());

        // 5) L:Persist → RocksDB write → L:Persisted echoes seq_no.
        leader_to_actor_tx
            .send(Ok(proto::Materialize {
                persist: Some(proto::Persist {
                    seq_no: 42,
                    last_applied: Bytes::from_static(b"persisted-spec-bytes"),
                    ..Default::default()
                }),
                ..Default::default()
            }))
            .unwrap();

        let resp = actor_to_leader_rx.recv().await.unwrap();
        assert_eq!(resp.persisted.unwrap().seq_no, 42);

        // 6) Controller Stop + CloseNow → forwarded to the leader.
        controller_to_actor_tx
            .send(Ok(proto::Materialize {
                stop: Some(proto::Stop {}),
                ..Default::default()
            }))
            .unwrap();
        let resp = actor_to_leader_rx.recv().await.unwrap();
        assert!(resp.stop.is_some());

        controller_to_actor_tx
            .send(Ok(proto::Materialize {
                close_now: Some(proto::CloseNow::default()),
                ..Default::default()
            }))
            .unwrap();
        let resp = actor_to_leader_rx.recv().await.unwrap();
        assert!(resp.close_now.is_some());

        // 7) L:Synced → relayed to the controller unmodified, and not to the
        // connector or the leader.
        let synced = proto::Synced {
            acknowledged_count: 7,
            pending_count: 2,
            close_request_seq: 3,
        };
        leader_to_actor_tx
            .send(Ok(proto::Materialize {
                synced: Some(synced.clone()),
                ..Default::default()
            }))
            .unwrap();
        let resp = actor_to_controller_rx.recv().await.unwrap().unwrap();
        assert_eq!(resp.synced, Some(synced));

        // 8) L:Stopped + leader EOF → serve completes, returning the DB.
        leader_to_actor_tx
            .send(Ok(proto::Materialize {
                stopped: Some(proto::Stopped::default()),
                ..Default::default()
            }))
            .unwrap();
        std::mem::drop(leader_to_actor_tx);

        let (db, _disk) = serve_handle.await.unwrap().unwrap();

        // Confirm the Persist round-tripped: scan back the last_applied bytes.
        let (_db, recover) = db.scan(Vec::<&str>::new()).await.unwrap();
        assert_eq!(recover.last_applied.as_ref(), b"persisted-spec-bytes");
    }

    // A Task of one full-reduction binding storing the root document, keyed on
    // /key, whose source's `v` array reduces by append. The source's
    // `document_uuid_ptr` lets the shard read each loaded row's UUID to
    // classify it against the backfill boundary.
    fn backfill_task() -> Arc<Task> {
        Arc::new(Task {
            bindings: vec![Binding {
                source: 0,
                delta_updates: false,
                key_extractors: vec![doc::Extractor::with_default(
                    "/key",
                    &doc::SerPolicy::noop(),
                    serde_json::json!(""),
                )],
                ser_policy: doc::SerPolicy::noop(),
                store_document: true,
                value_plan: doc::ExtractorPlan::new(&[]),
            }],
            sources: vec![Source {
                collection_name: "test/collection".to_string(),
                document_uuid_ptr: json::Pointer::from("/_meta/uuid"),
                read_schema_json: bytes::Bytes::from_static(
                    br#"{
                        "type": "object",
                        "properties": {
                            "key": { "type": "string" },
                            "v": { "type": "array", "reduce": { "strategy": "append" } }
                        },
                        "reduce": { "strategy": "merge" }
                    }"#,
                ),
            }],
            binding_state_keys: vec!["test/collection".to_string()],
        })
    }

    // Build an L:Load message whose Frontier carries `truncated_at` as binding
    // 0's backfill begin.
    fn backfill_load(truncated_at: proto_gazette::uuid::Clock) -> proto::Materialize {
        let mut frontier = shuffle::Frontier::new(Vec::new(), vec![0u64]).unwrap();
        frontier.latest_backfill_begin.insert(0, truncated_at);
        proto::Materialize {
            load: Some(proto::materialize::Load {
                frontier: Some(frontier.encode()),
            }),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn backfill_load_classifies_loaded_docs_through_drain() {
        let producer = proto_gazette::uuid::Producer::from_bytes([0x01, 0, 0, 0, 0, 0]);
        let flags = proto_gazette::uuid::Flags(0);
        let mk_uuid = |clock| proto_gazette::uuid::build(producer, clock, flags).to_string();
        // The boundary, plus a row clock below it (stale) and above it (fresh).
        let truncated_at = proto_gazette::uuid::Clock::from_unix(1_700_000_000, 0);
        let stale = mk_uuid(proto_gazette::uuid::Clock::from_unix(1_699_999_999, 0));
        let fresh = mk_uuid(proto_gazette::uuid::Clock::from_unix(1_700_000_001, 0));

        let (mut actor, _leader_rx, _connector_rx) = make_actor();
        actor.task = backfill_task();
        actor.boundaries = Boundaries::new(1);

        // Seed the accumulator with a pre-boundary source document BEFORE the
        // truncating L:Load. The truncate() at L:Load receipt must purge it (a
        // pre-boundary source carries no existence), so it never drains.
        let mut accumulator = crate::Accumulator::new(actor.task.combine_spec().unwrap()).unwrap();
        {
            let mt = accumulator.memtable().unwrap();
            let node = doc::HeapNode::from_node(
                &serde_json::json!({"key": "purged", "v": ["old"]}),
                mt.alloc(),
            );
            mt.add(0, node, false).unwrap();
        }
        let shuffle_dir = tempfile::tempdir().unwrap();
        let shuffle_reader = shuffle::log::Reader::new(shuffle_dir.path(), 0);
        let idle = Phase::Idle {
            accumulator,
            shuffle_reader,
            shuffle_remainders: VecDeque::new(),
        };

        // L:Load establishes binding 0's boundary and truncates the accumulator.
        let (mut phase, _stop) = actor
            .on_leader_message(idle, Some(Ok(backfill_load(truncated_at))))
            .unwrap();

        // The boundary is applied: clocks below it are stale, at/above are fresh.
        assert!(actor.boundaries.has_boundary(0));
        assert!(
            actor
                .boundaries
                .is_stale(0, proto_gazette::uuid::Clock::from_unix(1_699_999_999, 0))
        );
        assert!(!actor.boundaries.is_stale(0, truncated_at));
        assert!(
            matches!(phase, Phase::Scanning(_)),
            "L:Load enters the scan"
        );

        // C:Loaded rows, split by their document UUID as the actor receives them.
        let loaded = |key: &str, v: &str, uuid: &str| materialize::Response {
            kind: Some(response::Kind::Loaded(materialize::response::Loaded {
                binding: 0,
                doc_json: Bytes::from(
                    serde_json::to_vec(&serde_json::json!({
                        "key": key, "v": [v], "_meta": {"uuid": uuid},
                    }))
                    .unwrap(),
                ),
            })),
            ..Default::default()
        };
        for resp in [
            loaded("straddle", "stale", &stale), // below the boundary → stale front
            loaded("normal", "loaded", &fresh),  // at/above → fresh front
        ] {
            actor
                .on_connector_response(&mut phase, Some(Ok(resp)))
                .unwrap();
        }

        // Inject the post-boundary source documents the scan would surface,
        // pairing one against each loaded row (added fresh, as the scan does).
        let Phase::Scanning(mut scanner) = phase else {
            panic!("expected Scanning phase after L:Load");
        };
        {
            let memtable = scanner.accumulator().memtable().unwrap();
            for (key, v) in [("straddle", "fresh"), ("normal", "src")] {
                let doc = serde_json::json!({"key": key, "v": [v]});
                let node = doc::HeapNode::from_node(&doc, memtable.alloc());
                memtable.add(0, node, false).unwrap();
            }
        }

        // Drain and collect each stored (key, v, exists).
        let (accumulator, shuffle_reader, shuffle_remainders, _active) = scanner.into_parts();
        let mut drainer =
            drain::Drainer::new(accumulator, shuffle_reader, shuffle_remainders).unwrap();

        let mut stores = Vec::new();
        while let Some(req) = drainer
            .step(&actor.task.bindings, connector_init::Codec::Json)
            .unwrap()
        {
            let Some(request::Kind::Store(store)) = req.kind else {
                panic!("drained request is a Store, got {req:?}")
            };
            let doc: serde_json::Value = serde_json::from_slice(&store.doc_json).unwrap();
            stores.push((
                doc.get("key").and_then(|k| k.as_str()).unwrap().to_string(),
                doc.get("v").cloned().unwrap(),
                store.exists,
            ));
        }

        // Drained in key order. "purged" (pre-boundary source) was dropped by
        // truncate() and never appears. "straddle"'s loaded row is stale: its
        // ["stale"] is dropped (not reduced), only the fresh source ["fresh"]
        // stores with existence transferred. "normal" (at/above the boundary)
        // loads normally, reducing its loaded value forward.
        assert_eq!(
            stores,
            vec![
                (
                    "normal".to_string(),
                    serde_json::json!(["loaded", "src"]),
                    true
                ),
                ("straddle".to_string(), serde_json::json!(["fresh"]), true),
            ],
        );
    }

    #[tokio::test]
    async fn repeated_begin_does_not_retruncate() {
        // A begin that doesn't advance the boundary must not truncate again, or
        // it would purge freshly-accumulated post-boundary sources.
        let (mut actor, _leader_rx, _connector_rx) = make_actor();
        actor.task = backfill_task();
        actor.boundaries = Boundaries::new(1);
        let truncated_at = proto_gazette::uuid::Clock::from_unix(1_700_000_000, 0);

        let accumulator = crate::Accumulator::new(actor.task.combine_spec().unwrap()).unwrap();
        let shuffle_dir = tempfile::tempdir().unwrap();
        let idle = Phase::Idle {
            accumulator,
            shuffle_reader: shuffle::log::Reader::new(shuffle_dir.path(), 0),
            shuffle_remainders: VecDeque::new(),
        };

        // First L:Load establishes the boundary (an advance → truncate).
        let (phase, _stop) = actor
            .on_leader_message(idle, Some(Ok(backfill_load(truncated_at))))
            .unwrap();
        let Phase::Scanning(mut scanner) = phase else {
            panic!("expected Scanning after first L:Load");
        };

        // Accumulate a fresh post-boundary source, then return to Idle.
        {
            let mt = scanner.accumulator().memtable().unwrap();
            let node = doc::HeapNode::from_node(
                &serde_json::json!({"key": "keep", "v": ["v"]}),
                mt.alloc(),
            );
            mt.add(0, node, false).unwrap();
        }
        let (accumulator, shuffle_reader, shuffle_remainders, _active) = scanner.into_parts();
        let idle = Phase::Idle {
            accumulator,
            shuffle_reader,
            shuffle_remainders,
        };

        // A second L:Load with the same begin does not advance, so it must not
        // truncate — "keep" survives to drain.
        let (phase, _stop) = actor
            .on_leader_message(idle, Some(Ok(backfill_load(truncated_at))))
            .unwrap();
        let Phase::Scanning(scanner) = phase else {
            panic!("expected Scanning after second L:Load");
        };
        let (accumulator, shuffle_reader, shuffle_remainders, _active) = scanner.into_parts();
        let mut drainer =
            drain::Drainer::new(accumulator, shuffle_reader, shuffle_remainders).unwrap();

        let mut keys = Vec::new();
        while let Some(req) = drainer
            .step(&actor.task.bindings, connector_init::Codec::Json)
            .unwrap()
        {
            let Some(request::Kind::Store(store)) = req.kind else {
                panic!("drained request is a Store, got {req:?}")
            };
            let doc: serde_json::Value = serde_json::from_slice(&store.doc_json).unwrap();
            keys.push(doc["key"].as_str().unwrap().to_string());
        }
        assert_eq!(
            keys,
            vec!["keep".to_string()],
            "no re-truncate purged 'keep'"
        );
    }

    #[tokio::test]
    async fn loaded_doc_with_corrupt_uuid_errors() {
        let (mut actor, _leader_rx, _connector_rx) = make_actor();
        actor.task = backfill_task();
        actor.boundaries = Boundaries::new(1);
        // The binding is truncating, so a loaded row's clock is required.
        actor
            .boundaries
            .observe_begin(0, proto_gazette::uuid::Clock::from_u64(10));

        // /_meta/uuid is present and a string, but not a valid v1 UUID.
        let doc = serde_json::json!({"key": "k", "v": ["x"], "_meta": {"uuid": "not-a-uuid"}});
        let mut phase = make_idle_phase();
        let result = actor.on_connector_response(
            &mut phase,
            Some(Ok(materialize::Response {
                kind: Some(response::Kind::Loaded(materialize::response::Loaded {
                    binding: 0,
                    doc_json: Bytes::from(serde_json::to_vec(&doc).unwrap()),
                })),
                ..Default::default()
            })),
        );
        assert!(
            result.is_err(),
            "a corrupt document UUID fails a truncating binding's transaction"
        );
    }
}
