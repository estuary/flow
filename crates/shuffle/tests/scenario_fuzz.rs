/// Quickcheck fuzz test for the shuffle crate's Session→Slice→Log pipeline.
///
/// Generates randomized multi-producer workloads with OUTSIDE_TXN,
/// CONTINUE_TXN+ACK, and rollback actions. Verifies transactional
/// correctness (completeness, safety, recovery, cross-journal atomicity,
/// rollback isolation) against an oracle.
///
/// See `shuffle-fuzz-testing-reqs.md` for the full design specification.
use proto_flow::flow;
use proto_gazette::uuid;
use quickcheck::Arbitrary;
use shuffle::log::reader::{FrontierScan, Reader, Remainder};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

const NUM_PARTITIONS: usize = 5;
const MAX_PRODUCERS: usize = 4;
const MAX_ROUNDS: usize = 4;
const MAX_CONTINUES: usize = 4;

const PARTITION_CATEGORIES: &[&str] = &["cat-0", "cat-1", "cat-2", "cat-3", "cat-4"];

// ---------------------------------------------------------------------------
// Fuzz input types
// ---------------------------------------------------------------------------

type ProducerId = u8;
type PartitionId = u8;
/// A scanned (binding, producer, counter, partition).
type Scanned = (u16, ProducerId, u64, PartitionId);
/// Clocks of written documents, by (producer, counter).
type DocClocks = HashMap<(ProducerId, u64), uuid::Clock>;

#[derive(Clone, Debug)]
struct TestCase {
    num_shards: usize,
    num_producers: usize,
    rounds: Vec<Round>,
    /// Window of a second binding of the collection, if any.
    window: Option<Window>,
    /// Target bytes of checkpoints, or zero for the default. A target of one
    /// divides progress the most, and the default never divides so little data.
    target_txn_bytes: u64,
}

/// A `notBefore` / `notAfter` window of a second binding of the fuzzed
/// collection, which reads its journals alongside the first and so shares its
/// causal hints. Bounds are in microsecond ticks of the producers' clocks above
/// UNIX_EPOCH: each producer ticks once per document and commit, from
/// UNIX_EPOCH. The window suppresses appends, but its bounds are far below any
/// fragment's mod time, so it opens no read-start byte gap.
#[derive(Clone, Copy, Debug)]
struct Window {
    not_before: u64,
    not_after: Option<u64>,
}

impl Window {
    fn clock(ticks: u64) -> uuid::Clock {
        uuid::Clock::from_unix(0, (ticks * 1_000) as u32)
    }

    fn timestamp(ticks: u64) -> pbjson_types::Timestamp {
        pbjson_types::Timestamp {
            seconds: 0,
            nanos: (ticks * 1_000) as i32,
        }
    }

    fn contains(&self, clock: uuid::Clock) -> bool {
        clock >= Self::clock(self.not_before)
            && self
                .not_after
                .is_none_or(|not_after| clock < Self::clock(not_after))
    }
}

#[derive(Clone, Debug)]
struct Round {
    actions: HashMap<ProducerId, Action>,
    crash: bool,
}

#[derive(Clone, Debug)]
enum Action {
    /// Write a single self-committing document to one partition.
    OutsideTxn { partition: PartitionId },
    /// Write one or more CONTINUE_TXN documents, then commit with ACK.
    ContinueAck { continues: Vec<PartitionId> },
    /// Write one or more CONTINUE_TXN documents, then rollback. Retires the producer.
    ContinueRollback { continues: Vec<PartitionId> },
    /// Write one or more CONTINUE_TXN documents and leave the span *open* (no
    /// ACK). If a crash intervenes before the span commits, it becomes a stale
    /// open span in the recovery checkpoint — the gapped-producer case.
    ContinueOnly { continues: Vec<PartitionId> },
    /// Commit a previously-opened span with an ACK. Only valid for a producer
    /// with an open span. Across a crash, this triggers a replay.
    CommitOpen,
}

// ---------------------------------------------------------------------------
// Arbitrary implementation
// ---------------------------------------------------------------------------

impl Arbitrary for TestCase {
    fn arbitrary(g: &mut quickcheck::Gen) -> Self {
        let num_shards = 1 + usize::arbitrary(g) % 3;
        let num_producers = 1 + usize::arbitrary(g) % MAX_PRODUCERS;
        let num_rounds = 1 + usize::arbitrary(g) % MAX_ROUNDS;
        let mut retired: HashSet<ProducerId> = HashSet::new();
        // Producers with an open span opened by a prior ContinueOnly.
        // They must not write OUTSIDE (which would error against an open
        // span); they may keep the span open, commit it, or roll it back.
        let mut open: HashSet<ProducerId> = HashSet::new();
        let mut rounds = Vec::with_capacity(num_rounds);

        let random_continues = |g: &mut quickcheck::Gen| -> Vec<PartitionId> {
            let n = 1 + usize::arbitrary(g) % MAX_CONTINUES;
            (0..n)
                .map(|_| (usize::arbitrary(g) % NUM_PARTITIONS) as u8)
                .collect()
        };

        for _ in 0..num_rounds {
            let mut actions = HashMap::new();

            for prod_id in 0..num_producers as u8 {
                if retired.contains(&prod_id) {
                    continue;
                }

                // A producer with an open span must resolve it before anything
                // else: commit, roll back (retire), or keep it open for now.
                if open.contains(&prod_id) {
                    match usize::arbitrary(g) % 4 {
                        0 => continue, // NoOp: keep the span open across the round.
                        1 => {
                            open.remove(&prod_id);
                            retired.insert(prod_id);
                            actions.insert(prod_id, Action::ContinueRollback { continues: vec![] });
                        }
                        _ => {
                            open.remove(&prod_id);
                            actions.insert(prod_id, Action::CommitOpen);
                        }
                    }
                    continue;
                }

                // ~50% chance of NoOp (absent from map).
                if bool::arbitrary(g) {
                    continue;
                }

                let action = match usize::arbitrary(g) % 4 {
                    0 => Action::OutsideTxn {
                        partition: (usize::arbitrary(g) % NUM_PARTITIONS) as u8,
                    },
                    1 => Action::ContinueAck {
                        continues: random_continues(g),
                    },
                    2 => {
                        // Open a span without committing — a candidate stale
                        // open span if a crash intervenes before it commits.
                        open.insert(prod_id);
                        Action::ContinueOnly {
                            continues: random_continues(g),
                        }
                    }
                    _ => {
                        // Rollback is less likely: ~25% of this arm.
                        let continues = random_continues(g);
                        if bool::arbitrary(g) && bool::arbitrary(g) {
                            retired.insert(prod_id);
                            Action::ContinueRollback { continues }
                        } else {
                            Action::ContinueAck { continues }
                        }
                    }
                };
                actions.insert(prod_id, action);
            }

            let crash = bool::arbitrary(g) && bool::arbitrary(g); // ~25% chance
            rounds.push(Round { actions, crash });
        }

        // A producer ticks at most MAX_ROUNDS * (MAX_CONTINUES + 1) times, and
        // windows span from before its first tick to past its last.
        const TICKS: u64 = (MAX_ROUNDS * (MAX_CONTINUES + 1)) as u64;
        let window = bool::arbitrary(g).then(|| {
            let not_before = u64::arbitrary(g) % (TICKS / 2);
            let not_after =
                bool::arbitrary(g).then(|| not_before + 1 + u64::arbitrary(g) % (TICKS / 2));
            Window {
                not_before,
                not_after,
            }
        });

        TestCase {
            num_shards,
            num_producers,
            rounds,
            window,
            target_txn_bytes: bool::arbitrary(g) as u64,
        }
    }

    // Shrinking is disabled: each shrink candidate requires a full session
    // lifecycle (data plane reset, publish, poll, scan) which makes shrinking
    // prohibitively slow in practice.
    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        quickcheck::empty_shrinker()
    }
}

// ---------------------------------------------------------------------------
// Shared test harness (initialized once across all quickcheck invocations)
// ---------------------------------------------------------------------------

struct SharedHarness {
    /// Wrapped in Mutex<Option> so we can take ownership for graceful_stop
    /// after quickcheck completes. OnceLock statics are never dropped, so
    /// we must explicitly tear down.
    data_plane: std::sync::Mutex<Option<e2e_support::DataPlane>>,
    journal_client: gazette::journal::Client,
    /// Path to the gazette fragment store, used by reset_data_plane.
    fragment_root: std::path::PathBuf,
    service: shuffle::Service,
    materialization_spec: flow::MaterializationSpec,
    capture_spec: flow::CaptureSpec,
    log_dir: tempfile::TempDir,
    _server_handle: tokio::task::JoinHandle<()>,
    runtime: tokio::runtime::Runtime,
    case_counter: std::sync::atomic::AtomicU64,
}

static HARNESS: std::sync::OnceLock<SharedHarness> = std::sync::OnceLock::new();

/// Idempotent-replay sessions run across the whole sweep, and how many exercise
/// the accounted-progress ratchet's primary recovery use case by advancing the
/// emitted checkpoint beyond the frontier the replay resumed from. Sweep-wide
/// coverage counters, checked once by `fuzz_shuffle_pipeline`.
static HINTED_RECOVERIES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static RATCHET_ADVANCED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn get_harness() -> &'static SharedHarness {
    HARNESS.get_or_init(|| {
        // Initialize tracing globally (before DataPlane, which uses set_default
        // which is thread-local and won't cover tokio worker threads).
        let subscriber = tracing_subscriber::FmtSubscriber::builder()
            .with_env_filter(
                tracing_subscriber::EnvFilter::builder()
                    .with_default_directive(tracing::level_filters::LevelFilter::INFO.into())
                    .from_env()
                    .expect("parsing RUST_LOG filter"),
            )
            .finish();
        let _ = tracing::subscriber::set_global_default(subscriber);

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("build tokio runtime");

        let (data_plane, service, materialization_spec, capture_spec, log_dir, server_handle) =
            runtime.block_on(async {
                let source = build::arg_source_to_url(
                    concat!(env!("CARGO_MANIFEST_DIR"), "/tests/shuffle_fuzz.flow.yaml"),
                    false,
                )
                .unwrap();
                let build_output = Arc::new(
                    build::for_local_test(&source, true)
                        .await
                        .into_result()
                        .expect("build catalog fixture"),
                );

                let materialization_spec = build_output
                    .built
                    .built_materializations
                    .get_by_key(&models::Materialization::new(
                        "testing/fuzz-materialization",
                    ))
                    .expect("built materialization")
                    .spec
                    .as_ref()
                    .expect("materialization spec")
                    .clone();

                let capture_spec = build_output
                    .built
                    .built_captures
                    .get_by_key(&models::Capture::new("testing/fuzz-capture"))
                    .expect("built capture")
                    .spec
                    .as_ref()
                    .expect("capture spec")
                    .clone();

                let data_plane = e2e_support::DataPlane::start(Default::default())
                    .await
                    .expect("DataPlane start");

                let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind shuffle server");
                let endpoint = format!("http://{}", listener.local_addr().unwrap());

                let factory: gazette::journal::ClientFactory = Arc::new({
                    let journal_client = data_plane.journal_client.clone();
                    move |_authz_sub, _authz_obj| journal_client.clone()
                });
                let service = shuffle::Service::new(
                    endpoint,
                    factory,
                    10 * 1024 * 1024 * 1024,
                    service_kit::Registry::new(),
                    None, // Tests run the shuffle fan-out unauthenticated.
                );

                let server = service.clone().build_tonic_server();
                let server_handle = tokio::spawn(async move {
                    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
                    server
                        .serve_with_incoming(incoming)
                        .await
                        .expect("shuffle server error")
                });

                let log_dir = tempfile::tempdir().expect("create temp dir");

                (
                    data_plane,
                    service,
                    materialization_spec,
                    capture_spec,
                    log_dir,
                    server_handle,
                )
            });

        let journal_client = data_plane.journal_client.clone();
        let fragment_root = data_plane.gazette.fragment_root.clone();

        SharedHarness {
            data_plane: std::sync::Mutex::new(Some(data_plane)),
            journal_client,
            fragment_root,
            service,
            materialization_spec,
            capture_spec,
            log_dir,
            _server_handle: server_handle,
            runtime,
            case_counter: std::sync::atomic::AtomicU64::new(0),
        }
    })
}

/// Reset the data plane to a clean state between test cases.
async fn reset_data_plane(harness: &SharedHarness) -> anyhow::Result<()> {
    e2e_support::reset_journals(&harness.journal_client, &harness.fragment_root).await
}

// ---------------------------------------------------------------------------
// Publisher helpers
// ---------------------------------------------------------------------------

/// Build the materialization task of `spec`, with a second binding of its
/// collection under `window`, if any.
fn build_task(spec: &flow::MaterializationSpec, window: Option<Window>) -> shuffle::proto::Task {
    let mut spec = spec.clone();

    if let Some(Window {
        not_before,
        not_after,
    }) = window
    {
        let mut binding = spec.bindings[0].clone();
        binding.journal_read_suffix = format!("{}/window", binding.journal_read_suffix);
        binding.not_before = Some(Window::timestamp(not_before));
        binding.not_after = not_after.map(Window::timestamp);
        spec.bindings.push(binding);
    }

    shuffle::proto::Task {
        task: Some(shuffle::proto::task::Task::Materialization(spec)),
    }
}

fn build_shards(
    count: u32,
    endpoint: &str,
    directory: &std::path::Path,
    target_txn_bytes: u64,
) -> Vec<shuffle::proto::Shard> {
    labels::shard::even_splits("scenario-fuzz", count, 1)
        .into_iter()
        .map(|split| shuffle::proto::Shard {
            id: split.id,
            range: Some(split.range),
            endpoint: endpoint.to_string(),
            directory: directory.to_str().unwrap().to_string(),
            target_txn_bytes,
            ..Default::default()
        })
        .collect()
}

fn make_producer_id(idx: u8) -> uuid::Producer {
    // Multicast bit (bit 0 of byte 0) must be set per RFC 4122.
    uuid::Producer::from_bytes([0x01, idx, idx, idx, idx, idx])
}

fn make_publisher(
    capture_spec: &flow::CaptureSpec,
    journal_client: &gazette::journal::Client,
    producer: uuid::Producer,
) -> publisher::Publisher {
    let factory: gazette::journal::ClientFactory = Arc::new({
        let journal_client = journal_client.clone();
        move |_authz_sub, _authz_obj| journal_client.clone()
    });

    let targets = capture_spec
        .resolved_bindings()
        .enumerate()
        .map(|(index, (_binding, resolved))| {
            let (collection_spec, _identity) =
                resolved.unwrap_or_else(|| panic!("capture binding {index} missing collection"));

            publisher::Target::from_collection_spec(collection_spec)
                .expect("build target from collection spec")
        })
        .collect();

    publisher::Publisher::new(
        String::new(), // Empty AuthZ subject.
        targets,
        factory,
        producer,
        // Deterministic base clock. Must be >= UNIX_EPOCH so document clocks
        // clear a binding's default `not_before` floor (also UNIX_EPOCH) and
        // are appended to shard logs.
        uuid::Clock::UNIX_EPOCH,
    )
}

// ---------------------------------------------------------------------------
// Producer state
// ---------------------------------------------------------------------------

struct ProdState {
    publisher: publisher::Publisher,
    producer: uuid::Producer,
    counter: u64,
    last_committed_clock: uuid::Clock,
    /// Per-journal clock of the last commit ACK written by this producer.
    /// On rollback, each journal's ACK must use *its own* last-committed clock
    /// to correctly roll back. Otherwise, we'd generate AckPartialCommit errors.
    journal_committed_clocks: HashMap<String, uuid::Clock>,
}

// ---------------------------------------------------------------------------
// Oracle
// ---------------------------------------------------------------------------

struct Oracle {
    /// Per-producer: committed (counter, partition) pairs accumulated across all rounds.
    committed: HashMap<ProducerId, Vec<(u64, PartitionId)>>,
    /// Per-producer: pending (counter, partition) pairs for open ContinueAck transaction.
    pending: HashMap<ProducerId, Vec<(u64, PartitionId)>>,
    /// Producers permanently retired via rollback.
    retired: HashSet<ProducerId>,
    /// Expected (counter, partition) pairs committed in the current round, per producer.
    round_expected: HashMap<ProducerId, Vec<(u64, PartitionId)>>,
}

impl Oracle {
    fn new() -> Self {
        Oracle {
            committed: HashMap::new(),
            pending: HashMap::new(),
            retired: HashSet::new(),
            round_expected: HashMap::new(),
        }
    }

    fn record_outside_txn(&mut self, producer: ProducerId, counter: u64, partition: PartitionId) {
        self.committed
            .entry(producer)
            .or_default()
            .push((counter, partition));
        self.round_expected
            .entry(producer)
            .or_default()
            .push((counter, partition));
    }

    fn record_continue(&mut self, producer: ProducerId, counter: u64, partition: PartitionId) {
        self.pending
            .entry(producer)
            .or_default()
            .push((counter, partition));
    }

    fn record_ack_commit(&mut self, producer: ProducerId) {
        let pending = self.pending.remove(&producer).unwrap_or_default();
        self.committed.entry(producer).or_default().extend(&pending);
        self.round_expected
            .entry(producer)
            .or_default()
            .extend(&pending);
    }

    fn record_ack_rollback(&mut self, producer: ProducerId) {
        self.pending.remove(&producer);
        self.retired.insert(producer);
    }

    fn clear_round(&mut self) {
        self.round_expected.clear();
    }

    /// Verify scanned entries match expected for this round: every committed
    /// document of binding 0, and of the `window` binding 1 those of its clocks.
    /// Returns Ok(()) on success, Err(message) on failure.
    fn verify_round(
        &self,
        scanned: &[Scanned],
        window: Option<Window>,
        doc_clocks: &DocClocks,
    ) -> Result<(), String> {
        // Build expected set.
        let mut expected: HashSet<Scanned> = HashSet::new();
        for (&prod, entries) in &self.round_expected {
            for &(counter, partition) in entries {
                expected.insert((0, prod, counter, partition));

                if let Some(window) = window
                    && window.contains(doc_clocks[&(prod, counter)])
                {
                    expected.insert((1, prod, counter, partition));
                }
            }
        }

        // Build actual set.
        let actual: HashSet<Scanned> = scanned.iter().cloned().collect();

        if expected == actual {
            return Ok(());
        }

        let missing: Vec<_> = expected.difference(&actual).collect();
        let extra: Vec<_> = actual.difference(&expected).collect();

        Err(format!(
            "Oracle mismatch!\n  Missing (expected but not scanned): {:?}\n  Extra (scanned but not expected): {:?}",
            missing, extra
        ))
    }
}

// ---------------------------------------------------------------------------
// Action execution
// ---------------------------------------------------------------------------

/// Enqueue the next document of `prod_id` to `partition`, recording its clock
/// into `doc_clocks`. Returns its journal and clock.
async fn enqueue_doc(
    state: &mut ProdState,
    prod_id: ProducerId,
    partition: PartitionId,
    flags: uuid::Flags,
    doc_clocks: &mut DocClocks,
) -> (String, uuid::Clock) {
    let counter = state.counter;
    let mut clock = uuid::Clock::default();

    let appender = state
        .publisher
        .enqueue(
            |u| {
                (_, clock, _) = uuid::parse(u).unwrap();
                Ok((
                    0,
                    serde_json::json!({
                        "_meta": {"uuid": u.to_string()},
                        "id": format!("p{prod_id}-c{counter}"),
                        "category": PARTITION_CATEGORIES[partition as usize],
                        "counter": counter,
                    }),
                ))
            },
            flags,
        )
        .await
        .unwrap();

    let journal = appender.journal().to_string();
    doc_clocks.insert((prod_id, counter), clock);
    state.counter += 1;

    (journal, clock)
}

/// Write a round's actions to journals. Returns commit clocks for producers
/// that committed in this round (for polling termination).
async fn write_actions(
    producers: &mut HashMap<ProducerId, ProdState>,
    actions: &HashMap<ProducerId, Action>,
    doc_clocks: &mut DocClocks,
) -> HashMap<ProducerId, uuid::Clock> {
    let mut commit_clocks: HashMap<ProducerId, uuid::Clock> = HashMap::new();

    for (&prod_id, action) in actions {
        let state = producers.get_mut(&prod_id).unwrap();

        match action {
            Action::OutsideTxn { partition } => {
                let (journal, clock) = enqueue_doc(
                    state,
                    prod_id,
                    *partition,
                    uuid::Flags::OUTSIDE_TXN,
                    doc_clocks,
                )
                .await;

                state.last_committed_clock = clock;
                state.journal_committed_clocks.insert(journal, clock);

                state.publisher.flush().await.unwrap();
                commit_clocks.insert(prod_id, clock);
            }
            Action::ContinueAck { continues } => {
                for &partition in continues {
                    enqueue_doc(
                        state,
                        prod_id,
                        partition,
                        uuid::Flags::CONTINUE_TXN,
                        doc_clocks,
                    )
                    .await;
                }
                state.publisher.flush().await.unwrap();
                let (producer_id, commit_clock, journals) = state.publisher.commit_intents();
                let intents = publisher::intents::build_transaction_intents(
                    &[(producer_id, commit_clock, journals)],
                    None,
                );
                for (journal, _) in &intents {
                    state
                        .journal_committed_clocks
                        .insert(journal.clone(), commit_clock);
                }
                state.publisher.write_intents(intents).await.unwrap();
                state.last_committed_clock = commit_clock;
                commit_clocks.insert(prod_id, commit_clock);
            }
            Action::ContinueOnly { continues } => {
                // Write CONTINUEs and leave the span open (no ACK).
                for &partition in continues {
                    enqueue_doc(
                        state,
                        prod_id,
                        partition,
                        uuid::Flags::CONTINUE_TXN,
                        doc_clocks,
                    )
                    .await;
                }
                state.publisher.flush().await.unwrap();
                // No commit: the span stays open across rounds/crashes.
            }
            Action::CommitOpen => {
                // ACK the previously-opened span. No new CONTINUEs.
                let (producer_id, commit_clock, journals) = state.publisher.commit_intents();
                let intents = publisher::intents::build_transaction_intents(
                    &[(producer_id, commit_clock, journals)],
                    None,
                );
                for (journal, _) in &intents {
                    state
                        .journal_committed_clocks
                        .insert(journal.clone(), commit_clock);
                }
                state.publisher.write_intents(intents).await.unwrap();
                state.last_committed_clock = commit_clock;
                commit_clocks.insert(prod_id, commit_clock);
            }
            Action::ContinueRollback { continues } => {
                for &partition in continues {
                    enqueue_doc(
                        state,
                        prod_id,
                        partition,
                        uuid::Flags::CONTINUE_TXN,
                        doc_clocks,
                    )
                    .await;
                }
                state.publisher.flush().await.unwrap();
                let (_producer_id, _tick_clock, journals) = state.publisher.commit_intents();

                // Send rollback ACK only to journals that have received a
                // prior commit from this producer. Each journal's ACK must use
                // that journal's own last-committed clock — not the global one —
                // because different journals may have been committed at different
                // times. Using the wrong clock causes AckPartialCommit errors
                // when the global clock falls between a journal's last_commit
                // and its pending max_continue.
                let rollback_acks: Vec<(String, bytes::Bytes)> = journals
                    .iter()
                    .filter_map(|journal| {
                        let clock = state.journal_committed_clocks.get(journal)?;
                        let ack_uuid = uuid::build(state.producer, *clock, uuid::Flags::ACK_TXN);
                        let doc = serde_json::json!({
                            "_meta": { "uuid": ack_uuid },
                            "is_ack": true,
                        });
                        let mut buf = serde_json::to_vec(&doc).unwrap();
                        buf.push(b'\n');
                        Some((journal.clone(), bytes::Bytes::from(buf)))
                    })
                    .collect();
                state.publisher.write_intents(rollback_acks).await.unwrap();
            }
        }
    }

    commit_clocks
}

/// Record a round's actions into the oracle, using counter values that
/// match what write_actions will/did produce.
fn record_oracle_with_counters(
    oracle: &mut Oracle,
    actions: &HashMap<ProducerId, Action>,
    counter_starts: &HashMap<ProducerId, u64>,
) {
    for (&prod_id, action) in actions {
        let mut counter = counter_starts.get(&prod_id).copied().unwrap_or(0);

        match action {
            Action::OutsideTxn { partition } => {
                oracle.record_outside_txn(prod_id, counter, *partition);
            }
            Action::ContinueAck { continues } => {
                for &partition in continues {
                    oracle.record_continue(prod_id, counter, partition);
                    counter += 1;
                }
                oracle.record_ack_commit(prod_id);
            }
            Action::ContinueRollback { continues } => {
                for &partition in continues {
                    oracle.record_continue(prod_id, counter, partition);
                    counter += 1;
                }
                oracle.record_ack_rollback(prod_id);
            }
            Action::ContinueOnly { continues } => {
                // Docs are pending, not yet committed — no round_expected here.
                for &partition in continues {
                    oracle.record_continue(prod_id, counter, partition);
                    counter += 1;
                }
            }
            Action::CommitOpen => {
                // Commits the open span accumulated by a prior ContinueOnly.
                oracle.record_ack_commit(prod_id);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Polling and scanning helpers
// ---------------------------------------------------------------------------

/// Check whether every committing producer is visible in at least one journal
/// of each of `bindings`.
fn polling_complete(
    frontier: &shuffle::Frontier,
    commit_clocks: &HashMap<ProducerId, uuid::Clock>,
    bindings: u16,
) -> bool {
    commit_clocks
        .iter()
        .all(|(&prod_id, &clock)| commit_visible(frontier, prod_id, clock, bindings))
}

/// Offset of `(journal, binding, producer)` within `frontier`, or None if it
/// carries no such entry. Used to compare a recovery checkpoint's cut against
/// the one its replay resumed from.
fn producer_offset(
    frontier: &shuffle::Frontier,
    journal: &str,
    binding: u16,
    producer: uuid::Producer,
) -> Option<i64> {
    let index = frontier.find_journal(journal, binding)?;
    frontier.journals[index]
        .producers
        .iter()
        .find(|pf| pf.producer == producer)
        .map(|pf| pf.offset)
}

/// Does `frontier` show `prod_id` committed at-or-past `expected_clock`, in
/// some journal of each of `bindings`? A window binding reports commits as
/// they're read, whether or not it appends their documents.
fn commit_visible(
    frontier: &shuffle::Frontier,
    prod_id: ProducerId,
    expected_clock: uuid::Clock,
    bindings: u16,
) -> bool {
    let producer = make_producer_id(prod_id);
    (0..bindings).all(|binding| {
        frontier.journals.iter().any(|jf| {
            jf.binding == binding
                && jf
                    .producers
                    .iter()
                    .any(|pf| pf.producer == producer && pf.last_commit >= expected_clock)
        })
    })
}

/// Client-side hints projection with production hint fidelity: project
/// `last_commit → hinted_commit`, but ONLY for producers in `qualifying`.
///
/// Production extracts causal hints exclusively from ACK_TXN documents of
/// transactions spanning >= 2 journals (each journal's ACK names the txn's
/// *other* journals), so only such a producer can ever appear as a hint-only
/// entry in a real recovery checkpoint. A standalone OUTSIDE commit or a
/// single-journal ACK never yields a hint — those commits are recovered across
/// a crash via committed-checkpoint recovery instead (see STEP 6). Filtering
/// also keeps floored non-commit `last_commit` values (raw 1, the last-commit
/// floor persisted for any read-derived producer that never committed) from
/// ever being projected as a `hinted_commit`, which could never resolve.
fn project_hints(
    round_frontier: &shuffle::Frontier,
    qualifying: &HashSet<uuid::Producer>,
) -> shuffle::Frontier {
    let journals: Vec<shuffle::JournalFrontier> = round_frontier
        .journals
        .iter()
        .filter_map(|jf| {
            let producers: Vec<shuffle::ProducerFrontier> = jf
                .producers
                .iter()
                .filter(|pf| qualifying.contains(&pf.producer))
                .map(|pf| shuffle::ProducerFrontier {
                    producer: pf.producer,
                    last_commit: uuid::Clock::zero(),
                    hinted_commit: pf.last_commit,
                    offset: 0,
                })
                .collect();

            // Drop journals with no qualifying producer, keeping the projected
            // frontier minimal and its unresolved-hint count exact.
            if producers.is_empty() {
                None
            } else {
                Some(shuffle::JournalFrontier {
                    binding: jf.binding,
                    journal: jf.journal.clone(),
                    producers,
                    ..Default::default()
                })
            }
        })
        .collect();

    // Each projected producer has `last_commit: zero` and a non-zero
    // `hinted_commit`, so the unresolved count is the total producer count.
    let unresolved_hints = journals.iter().map(|jf| jf.producers.len()).sum();
    shuffle::Frontier {
        unresolved_hints,
        journals,
        flushed_lsn: vec![],
        ..Default::default()
    }
}

/// Producers whose current-round action commits a transaction spanning >= 2
/// distinct journals (partitions) — the only shape from which production
/// extracts a causal hint. These are exactly the producers a real recovery
/// checkpoint could carry as hint-only entries, so only these get a hint
/// projection (see `project_hints`).
///
/// `open_span_partitions` supplies the partition breadth of a span opened by an
/// earlier `ContinueOnly` and committed now by `CommitOpen`; a `ContinueAck`
/// commits the partitions it names in the same round. A standalone OUTSIDE is
/// single-journal, and a rollback ACK document carries no hints — neither
/// qualifies.
fn qualifying_hint_producers(
    actions: &HashMap<ProducerId, Action>,
    open_span_partitions: &HashMap<ProducerId, HashSet<PartitionId>>,
) -> HashSet<uuid::Producer> {
    let mut out = HashSet::new();
    for (&prod_id, action) in actions {
        let distinct_partitions = match action {
            Action::ContinueAck { continues } => {
                continues.iter().copied().collect::<HashSet<_>>().len()
            }
            Action::CommitOpen => open_span_partitions
                .get(&prod_id)
                .map_or(0, |partitions| partitions.len()),
            Action::OutsideTxn { .. }
            | Action::ContinueOnly { .. }
            | Action::ContinueRollback { .. } => 0,
        };
        if distinct_partitions >= 2 {
            out.insert(make_producer_id(prod_id));
        }
    }
    out
}

/// Maintain the set of partitions touched by each producer's currently-open
/// span, so a later `CommitOpen` (in a subsequent round) knows how many
/// journals its transaction spans. `ContinueOnly` opens a span; `CommitOpen`
/// and `ContinueRollback` resolve it. The generator only ever opens a span with
/// a single `ContinueOnly` (an open producer keeps it open, commits, or rolls
/// back — never extends), so the recorded set is the span's full breadth.
fn update_open_spans(
    open_span_partitions: &mut HashMap<ProducerId, HashSet<PartitionId>>,
    actions: &HashMap<ProducerId, Action>,
) {
    for (&prod_id, action) in actions {
        match action {
            Action::ContinueOnly { continues } => {
                open_span_partitions.insert(prod_id, continues.iter().copied().collect());
            }
            Action::CommitOpen | Action::ContinueRollback { .. } => {
                open_span_partitions.remove(&prod_id);
            }
            Action::OutsideTxn { .. } | Action::ContinueAck { .. } => {}
        }
    }
}

/// Parse a scanned entry into (ProducerId, counter, PartitionId).
fn parse_entry(entry: &shuffle::log::reader::Entry) -> Scanned {
    let doc = serde_json::to_value(doc::SerPolicy::noop().on(entry.doc.doc.get()))
        .expect("serialize doc");

    let counter = doc["counter"]
        .as_u64()
        .expect("doc should have counter field");
    let category = doc["category"]
        .as_str()
        .expect("doc should have category field");
    let partition_id = category
        .strip_prefix("cat-")
        .expect("category should start with cat-")
        .parse::<u8>()
        .expect("category suffix should be numeric");

    // Extract producer index from the document ID field (e.g., "p2-c5" → 2).
    let id = doc["id"].as_str().expect("doc should have id field");
    let prod_str = id
        .strip_prefix("p")
        .and_then(|s| s.split("-c").next())
        .expect("id should be p{N}-c{M}");
    let producer_id: u8 = prod_str.parse().expect("producer id should be numeric");

    (
        entry.meta.binding.to_native(),
        producer_id,
        counter,
        partition_id,
    )
}

/// Drive FrontierScan, collecting all committed entries.
fn collect_scanned_entries(
    frontier: &shuffle::Frontier,
    log_dir: &std::path::Path,
    shard_state: &mut Vec<Option<(Reader, VecDeque<Remainder>)>>,
) -> Vec<Scanned> {
    let mut entries = Vec::new();

    for (shard_index, state_slot) in shard_state.iter_mut().enumerate() {
        let (reader, remainders) = state_slot
            .take()
            .unwrap_or_else(|| (Reader::new(log_dir, shard_index as u32), VecDeque::new()));

        let mut scan = FrontierScan::new(frontier.clone(), reader, remainders)
            .unwrap_or_else(|e| panic!("FrontierScan::new for shard {shard_index}: {e}"));

        while scan
            .advance_block()
            .unwrap_or_else(|e| panic!("advance_block for shard {shard_index}: {e}"))
        {
            for entry in scan.block_iter() {
                entries.push(parse_entry(&entry));
            }
        }

        let (_, reader, remainders) = scan.into_parts();
        *state_slot = Some((reader, remainders));
    }

    entries
}

// ---------------------------------------------------------------------------
// Test case execution
// ---------------------------------------------------------------------------

async fn run_test_case(harness: &SharedHarness, test_case: TestCase) -> Result<(), String> {
    reset_data_plane(harness)
        .await
        .map_err(|e| format!("data_plane.reset: {e}"))?;

    let case_id = harness
        .case_counter
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let case_log_dir = harness.log_dir.path().join(format!("case-{case_id}"));
    std::fs::create_dir_all(&case_log_dir).unwrap();

    let result = run_test_case_inner(harness, &test_case, &case_log_dir).await;

    // Clean up log directory.
    let _ = std::fs::remove_dir_all(&case_log_dir);

    result
}

async fn run_test_case_inner(
    harness: &SharedHarness,
    test_case: &TestCase,
    log_dir: &std::path::Path,
) -> Result<(), String> {
    // Create producers.
    let mut producers: HashMap<ProducerId, ProdState> = HashMap::new();
    for idx in 0..test_case.num_producers {
        let producer = make_producer_id(idx as u8);
        let publisher = make_publisher(&harness.capture_spec, &harness.journal_client, producer);
        producers.insert(
            idx as u8,
            ProdState {
                publisher,
                producer,
                counter: 0,
                last_committed_clock: uuid::Clock::default(),
                journal_committed_clocks: HashMap::new(),
            },
        );
    }

    let mut oracle = Oracle::new();
    let mut doc_clocks = DocClocks::new();
    let task = build_task(&harness.materialization_spec, test_case.window);
    let bindings = 1 + test_case.window.is_some() as u16;
    let service = &harness.service;
    let shards = build_shards(
        test_case.num_shards as u32,
        service.peer_endpoint(),
        log_dir,
        test_case.target_txn_bytes,
    );

    let mut recovery = shuffle::Frontier::default();
    tracing::debug!("  opening initial session...");
    let mut session =
        shuffle::SessionClient::open(service, task.clone(), shards.clone(), recovery.clone())
            .await
            .map_err(|e| format!("SessionClient::open: {e}"))?;
    tracing::debug!("  session opened");

    let mut shard_state: Vec<Option<(Reader, VecDeque<Remainder>)>> =
        (0..test_case.num_shards).map(|_| None).collect();
    let mut next_round_pre_written = false;

    // Partitions touched by each producer's currently-open span (opened by a
    // prior ContinueOnly), so a later CommitOpen can be classified as a
    // multi-journal transaction for hint projection (see project_hints).
    let mut open_span_partitions: HashMap<ProducerId, HashSet<PartitionId>> = HashMap::new();

    for (round_idx, round) in test_case.rounds.iter().enumerate() {
        let is_last = round_idx == test_case.rounds.len() - 1;

        tracing::debug!(
            round_idx,
            crash=round.crash,
            actions=?round.actions,
            "beginning round execution",
        );

        // STEP 1: WRITE (skip if pre-written in previous round's step 5).
        if !next_round_pre_written {
            tracing::debug!("    step 1: writing actions...");
            write_actions(&mut producers, &round.actions, &mut doc_clocks).await;
        } else {
            tracing::debug!("    step 1: skipped (pre-written)");
        }
        next_round_pre_written = false;

        // Record oracle for current round.
        // Counter was already incremented by write_actions for data-bearing
        // actions. We need the counters as they were BEFORE write_actions.
        let counter_starts: HashMap<ProducerId, u64> = producers
            .iter()
            .map(|(&id, state)| {
                let data_actions = match round.actions.get(&id) {
                    Some(Action::OutsideTxn { .. }) => 1u64,
                    Some(Action::ContinueAck { continues })
                    | Some(Action::ContinueRollback { continues })
                    | Some(Action::ContinueOnly { continues }) => continues.len() as u64,
                    Some(Action::CommitOpen) | None => 0,
                };
                (id, state.counter - data_actions)
            })
            .collect();
        record_oracle_with_counters(&mut oracle, &round.actions, &counter_starts);

        // Compute commit clocks for polling termination.
        let mut commit_clocks: HashMap<ProducerId, uuid::Clock> = round
            .actions
            .iter()
            .filter(|(_, action)| {
                matches!(
                    action,
                    Action::OutsideTxn { .. } | Action::ContinueAck { .. } | Action::CommitOpen
                )
            })
            .map(|(&id, _)| (id, producers[&id].last_committed_clock))
            .collect();

        // STEP 2: INIT ROUND FRONTIER.
        let mut round_frontier = shuffle::Frontier {
            journals: vec![],
            flushed_lsn: recovery.flushed_lsn.clone(),
            unresolved_hints: 0,
            ..Default::default()
        };

        // STEP 3: POLL CHECKPOINTS.
        tracing::debug!(?commit_clocks, "polling for committing producers");

        if !commit_clocks.is_empty() {
            loop {
                let delta = session
                    .next_checkpoint()
                    .await
                    .map_err(|e| format!("next_checkpoint: {e}"))?;

                tracing::debug!(?delta, "session.next_checkpoint returned delta");

                round_frontier = round_frontier.reduce(delta);
                tracing::debug!(
                    ?round_frontier,
                    "updated round_frontier after reducing delta"
                );

                if round_frontier.unresolved_hints == 0
                    && polling_complete(&round_frontier, &commit_clocks, bindings)
                {
                    tracing::debug!("polling is complete");
                    break;
                }
            }
        }

        // STEP 4: PROJECT HINTS INTO RECOVERY.
        // Only producers committing a multi-journal ACK_TXN this round can carry
        // a causal hint in production, so only those project hint-only entries.
        // The open-span tracker is updated afterward so this round's CommitOpen
        // is classified against the span its earlier ContinueOnly opened,
        // before that entry is cleared.
        let qualifying = qualifying_hint_producers(&round.actions, &open_span_partitions);
        update_open_spans(&mut open_span_partitions, &round.actions);
        let projection = project_hints(&round_frontier, &qualifying);
        recovery = recovery.reduce(projection);

        // STEP 5: WRITE NEXT ROUND (if not last and not crashing).
        //
        // Pre-writing creates an intentional race on non-crash rounds: the next
        // round's data is in the journals while this round's frontier gates
        // scan visibility. On a crash round it is skipped: the resumed session
        // re-reads everything above the recovered checkpoint and re-commits it
        // (STEP 6), and pre-written next-round commits would be
        // indistinguishable from the crash round's own recovered commits now
        // that hints no longer gate every committed producer.
        if !is_last && !round.crash {
            let next_round = &test_case.rounds[round_idx + 1];
            write_actions(&mut producers, &next_round.actions, &mut doc_clocks).await;
            next_round_pre_written = true;
        }

        // STEP 6: MAYBE CRASH AND RESTART.
        //
        // Crash-round commits are verified via committed-checkpoint recovery:
        // the resumed session starts each read at the furthest position its
        // recovered checkpoint justifies, re-reads everything above it — the
        // crash round's writes — and re-commits its transactions at their
        // original clocks. Poll until every committing producer of the crash
        // round is visible again.
        //
        // A recovery checkpoint carrying unresolved hints (this round's
        // multi-journal ACK commits) takes *two* sessions, as production does:
        // the first replays exactly the hinted transaction — emitting recovery
        // peeks and then the recovery checkpoint, and reading nothing beyond
        // its hinted frontier — and then quiesces, standing in for a leader
        // which commits that checkpoint and exits. Its log dies with it, so it
        // is scanned before the restart, which resumes from that committed
        // checkpoint and delivers everything else.
        let mut recovered_scan = Vec::new();

        if round.crash {
            session
                .close()
                .await
                .map_err(|e| format!("session.close on crash: {e}"))?;

            // Reset aspects of the cumulative recovery Frontier that aren't
            // intended to be meaningful across sessions.
            recovery.flushed_lsn = vec![];
            recovery.journals.iter_mut().for_each(|jf| {
                jf.bytes_behind_delta = 0;
            });

            shard_state = (0..test_case.num_shards).map(|_| None).collect();

            session = shuffle::SessionClient::open(
                service,
                task.clone(),
                shards.clone(),
                recovery.clone(),
            )
            .await
            .map_err(|e| format!("SessionClient::open on recovery: {e}"))?;

            round_frontier = shuffle::Frontier {
                journals: vec![],
                flushed_lsn: recovery.flushed_lsn.clone(),
                unresolved_hints: 0,
                ..Default::default()
            };

            if recovery.unresolved_hints != 0 {
                // The idempotent-replay session: peeks, then its one resolved
                // checkpoint. It emits nothing further.
                loop {
                    let delta = session
                        .next_checkpoint()
                        .await
                        .map_err(|e| format!("recovery next_checkpoint: {e}"))?;

                    round_frontier = round_frontier.reduce(delta);

                    if round_frontier.unresolved_hints == 0 {
                        break;
                    }
                }
                // The accounted-progress ratchet (see `CheckpointPipeline`) only
                // ever moves a cut forward: every producer the recovery
                // checkpoint reports sits at-or-beyond the offset magnitude the
                // replay resumed from. When the replay was purely accounted it
                // sits strictly beyond, which is the point of the ratchet — the
                // restarted session below then re-reads only the novel tail, not
                // the whole hinted span.
                let mut ratchet_advanced = false;
                for jf in &round_frontier.journals {
                    for pf in &jf.producers {
                        let Some(resumed) =
                            producer_offset(&recovery, &jf.journal, jf.binding, pf.producer)
                        else {
                            continue;
                        };
                        if pf.offset.abs() < resumed.abs() {
                            return Err(format!(
                                "recovery checkpoint cut regressed in {:?} binding {} \
                                 producer {:?}: {} resumed from {resumed}\n  Test case: \
                                 {test_case:?}",
                                jf.journal, jf.binding, pf.producer, pf.offset,
                            ));
                        }
                        ratchet_advanced |= pf.offset.abs() > resumed.abs();
                    }
                }
                HINTED_RECOVERIES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if ratchet_advanced {
                    RATCHET_ADVANCED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }

                recovered_scan =
                    collect_scanned_entries(&round_frontier, log_dir, &mut shard_state);

                session
                    .close()
                    .await
                    .map_err(|e| format!("session.close on recovery: {e}"))?;

                // The leader commits the recovery checkpoint and restarts.
                // Commits it took are done; the rest are re-delivered by the
                // restarted session.
                commit_clocks.retain(|&prod_id, &mut clock| {
                    !commit_visible(&round_frontier, prod_id, clock, bindings)
                });

                recovery = recovery.reduce(std::mem::take(&mut round_frontier));
                recovery.flushed_lsn = vec![];
                recovery.journals.iter_mut().for_each(|jf| {
                    jf.bytes_behind_delta = 0;
                });

                shard_state = (0..test_case.num_shards).map(|_| None).collect();
                session = shuffle::SessionClient::open(
                    service,
                    task.clone(),
                    shards.clone(),
                    recovery.clone(),
                )
                .await
                .map_err(|e| format!("SessionClient::open on restart: {e}"))?;
            }

            if !commit_clocks.is_empty() {
                loop {
                    let delta = session
                        .next_checkpoint()
                        .await
                        .map_err(|e| format!("restarted next_checkpoint: {e}"))?;

                    round_frontier = round_frontier.reduce(delta);

                    if round_frontier.unresolved_hints == 0
                        && polling_complete(&round_frontier, &commit_clocks, bindings)
                    {
                        break;
                    }
                }
            }
        }

        // STEP 7: SCAN.
        // Skip scanning when there's no log data yet (flushed_lsn is empty before
        // any checkpoint has been received). FrontierScan::new requires flushed_lsn
        // to contain an entry for our shard_index.
        let mut scanned = recovered_scan;
        if !round_frontier.flushed_lsn.is_empty() {
            scanned.extend(collect_scanned_entries(
                &round_frontier,
                log_dir,
                &mut shard_state,
            ));
        }
        oracle
            .verify_round(&scanned, test_case.window, &doc_clocks)
            .map_err(|e| {
                format!("Round {round_idx} verification failed: {e}\n  Test case: {test_case:?}")
            })?;
        oracle.clear_round();

        // STEP 8: ACCUMULATE.
        recovery = recovery.reduce(round_frontier);
    }

    session
        .close()
        .await
        .map_err(|e| format!("final session.close: {e}"))?;

    Ok(())
}

// ---------------------------------------------------------------------------
// Quickcheck entry point
// ---------------------------------------------------------------------------

/// Deterministic regression cases, replayed before the randomized sweep. All
/// were found by fuzz sweeps while ratifying the last-commit floor and
/// hint-fidelity changes, and specifically stress crash recovery of commits
/// that project no causal hint (single-journal and OUTSIDE commits) alongside
/// open spans at journal offset zero (the last-commit floor).
fn regression_cases() -> Vec<TestCase> {
    fn round(actions: Vec<(ProducerId, Action)>, crash: bool) -> Round {
        Round {
            actions: actions.into_iter().collect(),
            crash,
        }
    }

    vec![
        // An OUTSIDE commit plus an open span, crashing in the very first
        // round: no hints exist, so the resumed session must re-read from the
        // (empty) recovered checkpoint and re-commit the OUTSIDE.
        TestCase {
            num_shards: 3,
            num_producers: 3,
            window: None,
            target_txn_bytes: 0,
            rounds: vec![round(
                vec![
                    (0, Action::OutsideTxn { partition: 2 }),
                    (
                        1,
                        Action::ContinueOnly {
                            continues: vec![4, 2, 4],
                        },
                    ),
                ],
                true,
            )],
        },
        // A multi-journal ACK commit (hinted), quiet rounds, then a crash whose
        // only commit is an un-hinted OUTSIDE: it must recover via
        // committed-checkpoint recovery with prior-round state preserved.
        TestCase {
            num_shards: 2,
            num_producers: 1,
            window: None,
            target_txn_bytes: 0,
            rounds: vec![
                round(
                    vec![(
                        0,
                        Action::ContinueAck {
                            continues: vec![0, 2, 2],
                        },
                    )],
                    false,
                ),
                round(vec![], false),
                round(vec![], false),
                round(vec![(0, Action::OutsideTxn { partition: 3 })], true),
            ],
        },
        // Mixed rounds with open spans (candidates for the last-commit floor in
        // flushed checkpoints), a hint-less rollback of an open span, and a
        // final crash carrying both a hinted multi-journal commit and an
        // un-hinted OUTSIDE commit.
        TestCase {
            num_shards: 2,
            num_producers: 4,
            window: None,
            target_txn_bytes: 0,
            rounds: vec![
                round(vec![], false),
                round(
                    vec![
                        (2, Action::ContinueAck { continues: vec![1] }),
                        (
                            1,
                            Action::ContinueOnly {
                                continues: vec![4, 4, 1],
                            },
                        ),
                        (
                            3,
                            Action::ContinueAck {
                                continues: vec![2, 4, 0],
                            },
                        ),
                        (0, Action::OutsideTxn { partition: 1 }),
                    ],
                    false,
                ),
                round(
                    vec![
                        (2, Action::OutsideTxn { partition: 4 }),
                        (
                            0,
                            Action::ContinueAck {
                                continues: vec![3, 0, 0],
                            },
                        ),
                        (3, Action::ContinueAck { continues: vec![1] }),
                    ],
                    false,
                ),
                round(
                    vec![
                        (
                            0,
                            Action::ContinueAck {
                                continues: vec![2, 2, 1],
                            },
                        ),
                        (3, Action::OutsideTxn { partition: 4 }),
                        (
                            2,
                            Action::ContinueOnly {
                                continues: vec![3, 0],
                            },
                        ),
                        (1, Action::ContinueRollback { continues: vec![] }),
                    ],
                    true,
                ),
            ],
        },
    ]
}

#[test]
fn fuzz_shuffle_pipeline() {
    // Run quickcheck, catching panics so we can always tear down.
    let result = std::panic::catch_unwind(|| {
        // Deterministic regressions replay before the randomized sweep.
        for (idx, case) in regression_cases().into_iter().enumerate() {
            let result = prop(case);
            assert!(
                !result.is_failure(),
                "deterministic regression case {idx} failed",
            );
        }
        quickcheck::QuickCheck::new().quickcheck(prop as fn(TestCase) -> quickcheck::TestResult);

        // Coverage of the ratchet's primary recovery use case across the sweep.
        // A replay whose content is entirely accounted for by the recovery
        // checkpoint ratchets its cut forward; one which re-reads an un-hinted
        // commit of the crash round (an OUTSIDE or single-journal ACK, which no
        // hint covers) freezes the ratchet instead. Both shapes occur here, and
        // the assertion pins the one a regression would silence.
        let hinted = HINTED_RECOVERIES.load(std::sync::atomic::Ordering::Relaxed);
        let advanced = RATCHET_ADVANCED.load(std::sync::atomic::Ordering::Relaxed);
        eprintln!("idempotent replays: {hinted}, of which ratcheted forward: {advanced}");
        assert!(
            hinted != 0,
            "the sweep did not exercise an idempotent replay",
        );
        assert!(
            advanced != 0,
            "{hinted} idempotent replay(s) ran and none ratcheted its cut forward",
        );
    });

    // Tear down the data plane gracefully (OnceLock statics are never dropped).
    let harness = get_harness();
    if let Some(data_plane) = harness.data_plane.lock().unwrap().take() {
        harness.runtime.block_on(async {
            if let Err(e) = data_plane.graceful_stop().await {
                eprintln!("DataPlane graceful_stop error: {e}");
            }
        });
    }

    if let Err(e) = result {
        std::panic::resume_unwind(e);
    }
}

fn prop(input: TestCase) -> quickcheck::TestResult {
    // Discard empty test cases.
    if input.rounds.is_empty() || input.rounds.iter().all(|r| r.actions.is_empty()) {
        return quickcheck::TestResult::discard();
    }
    let harness = get_harness();

    match harness.runtime.block_on(run_test_case(harness, input)) {
        Ok(()) => quickcheck::TestResult::passed(),
        Err(msg) => quickcheck::TestResult::error(msg),
    }
}
