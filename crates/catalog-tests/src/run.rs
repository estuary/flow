//! `run_tests`: the crate's entry point.
//!
//! It loads the built `TestSpec`s, starts a resident [`DerivationSession`] for
//! every enabled derivation, and runs each test case (sorted by step scope)
//! through the [`crate::scheduler::run_test_case`] loop, with Ingest / Verify steps
//! executed by [`crate::steps`]. Connector state is reset after every case
//! including the last, so no case can observe another's, and a failing case is
//! recorded rather than aborting the run. A failure can kill its session
//! outright — which a Reset cannot revive — in which case the remaining cases
//! are reported as not-run rather than discarding the outcomes already in hand.

use crate::clock::Clock;
use crate::graph::{Graph, PendingRead, TestTime};
use crate::scheduler::{Driver, run_test_case};
use crate::session::DerivationSession;
use crate::steps;
use crate::store::CollectionStore;
use anyhow::Context;
use futures::StreamExt;
use proto_flow::flow::{CollectionSpec, TestSpec};
use std::collections::BTreeMap;
use std::sync::atomic::AtomicI32;
use std::sync::{Arc, Mutex};

/// A clonable ops-log sink. The user-visible logs of a run — connector stderr
/// and runtime events — flow through it.
pub type LogHandler = Arc<dyn Fn(&ops::Log) + Send + Sync>;

/// Options controlling a catalog-test run.
pub struct Options {
    /// Routes started derivation connectors to a local or remote executor.
    pub connector_router: Arc<dyn proto_grpc::connector::Router>,
    /// Sink for connector and test harness logs.
    pub log_handler: LogHandler,
    /// Shards to activate for every derivation.
    pub splits: u32,
    /// Bounds on every step which drives a connector.
    pub timeouts: Timeouts,
}

/// Bounds on connector execution.
#[derive(Clone, Copy, Debug)]
pub struct Timeouts {
    /// Bounds [`DerivationSession::start`]: dialing the connector service, an
    /// image pull, and the Open exchange.
    pub start: std::time::Duration,
    /// Bounds each transaction, each inter-case `reset()`, and `shutdown()`.
    pub transaction: std::time::Duration,
}

impl Default for Timeouts {
    fn default() -> Self {
        Self {
            // An image pull on a cold reactor dominates this.
            start: std::time::Duration::from_secs(300),
            transaction: std::time::Duration::from_secs(60),
        }
    }
}

impl Default for Options {
    fn default() -> Self {
        Self {
            connector_router: runtime_local::local_test_router(),
            splits: 2,
            log_handler: Arc::new(ops::tracing_log_handler),
            timeouts: Timeouts::default(),
        }
    }
}

/// The outcome of one test case.
pub struct TestOutcome {
    /// Test name.
    pub name: String,
    /// Scope of the reached step (the failing step on failure, else the first
    /// step) — a source URL with a JSON-pointer fragment, for path rendering.
    pub scope: String,
    /// The case's disposition.
    pub status: TestStatus,
}

/// The disposition of one test case.
#[derive(Debug)]
pub enum TestStatus {
    Passed,
    /// The case failed, with its rendered verify diff or execution error.
    Failed {
        error: String,
    },
    /// The case never ran: an earlier case's failure left a session that could
    /// not be Reset, ending the run. `reason` names that earlier case.
    NotRun {
        reason: String,
    },
}

impl TestOutcome {
    pub fn passed(&self) -> bool {
        matches!(self.status, TestStatus::Passed)
    }
}

/// Results of a full catalog-test run, in execution (scope) order.
pub struct TestResults {
    pub outcomes: Vec<TestOutcome>,
}

impl TestResults {
    pub fn passed(&self) -> usize {
        self.outcomes.iter().filter(|o| o.passed()).count()
    }
    pub fn failed(&self) -> usize {
        self.outcomes
            .iter()
            .filter(|o| matches!(o.status, TestStatus::Failed { .. }))
            .count()
    }
    pub fn not_run(&self) -> usize {
        self.outcomes
            .iter()
            .filter(|o| matches!(o.status, TestStatus::NotRun { .. }))
            .count()
    }
    pub fn all_passed(&self) -> bool {
        self.outcomes.iter().all(TestOutcome::passed)
    }
}

/// Run all catalog tests in `built` and return their per-case outcomes.
/// Dropping the returned future mid-run is safe.
///
/// The caller is responsible for installing a process-level rustls
/// [`CryptoProvider`](https://docs.rs/rustls) before calling — the runtime-next
/// loopback stack dials over rustls (`flowctl` and the agent install one at
/// startup).
pub async fn run_tests(
    built: &tables::Validations,
    options: Options,
) -> anyhow::Result<TestResults> {
    let collections: BTreeMap<String, proto_flow::Arc<CollectionSpec>> = built
        .built_collections
        .iter()
        .filter_map(|bc| bc.spec.as_ref().map(|s| (s.name.clone(), s.clone())))
        .collect();

    // Run test cases ordered by their first step's scope, which implicitly
    // orders on resource file then test name: a stable, source-order execution
    // that makes a run's output diffable from one invocation to the next.
    let mut tests: Vec<TestSpec> = built
        .built_tests
        .iter()
        .filter_map(|bt| bt.spec.clone())
        .collect();
    tests.sort_by(|a, b| step_scope(a).cmp(step_scope(b)));

    let store = Arc::new(Mutex::new(CollectionStore::new()));
    let mut graph =
        Graph::from_built_collections(&collections.values().cloned().collect::<Vec<_>>())?;

    let mut sessions = start_sessions(&collections, &store, &options).await?;

    // Every exit passes through `shutdown_all`, so each session is stopped
    // gracefully and the errors its teardown reports are observed.
    let result = run_cases(
        &mut graph,
        &mut sessions,
        &collections,
        &store,
        &tests,
        options.timeouts,
    )
    .await;
    let shutdown = shutdown_all(sessions, options.timeouts).await;
    let outcomes = result?;

    if let Err(shutdown_err) = shutdown {
        if outcomes
            .iter()
            .any(|o| matches!(o.status, TestStatus::Failed { .. }))
        {
            // A session dead at shutdown is a consequence of a failure already
            // recorded in `outcomes`, which must not be discarded for this
            // teardown symptom (its cause repeats what the outcome carries).
            tracing::warn!(err = ?shutdown_err, "session shutdown error after failed test cases");
        } else {
            return Err(shutdown_err);
        }
    }

    Ok(TestResults { outcomes })
}

/// Run each test case in order, resetting connector state after every one.
async fn run_cases(
    graph: &mut Graph,
    sessions: &mut BTreeMap<String, DerivationSession>,
    collections: &BTreeMap<String, proto_flow::Arc<CollectionSpec>>,
    store: &Arc<Mutex<CollectionStore>>,
    tests: &[TestSpec],
    timeouts: Timeouts,
) -> anyhow::Result<Vec<TestOutcome>> {
    let mut outcomes = Vec::with_capacity(tests.len());

    for (index, test) in tests.iter().enumerate() {
        let (result, last_scope, poisoned) = {
            let mut driver = LiveDriver {
                sessions,
                store: store.clone(),
                collections,
                last_scope: step_scope(test).to_string(),
                timeouts,
                poisoned: false,
            };
            let result = run_test_case(graph, &mut driver, test).await;
            (result, driver.last_scope, driver.poisoned)
        };
        let case_failed = result.is_err();

        outcomes.push(match result {
            Ok(()) => TestOutcome {
                name: test.name.clone(),
                scope: step_scope(test).to_string(),
                status: TestStatus::Passed,
            },
            Err(err) => TestOutcome {
                name: test.name.clone(),
                scope: last_scope,
                status: TestStatus::Failed {
                    error: format!("{err:#}"),
                },
            },
        });

        let result = if poisoned {
            // A timed-out transaction leaves its session mid-flight. It's not
            // quiescent and a Reset would be sent into an open transaction.
            Err(anyhow::anyhow!(
                "a session timed out during test {}",
                test.name
            ))
        } else {
            // Reset connector state after every completed case (last included).
            let mut result = Ok(());
            for session in sessions.values_mut() {
                result = match tokio::time::timeout(timeouts.transaction, session.reset()).await {
                    Ok(result) => result,
                    Err(_elapsed) => Err(anyhow::anyhow!(
                        "reset timed out after {:?}",
                        timeouts.transaction
                    )),
                }
                .with_context(|| format!("resetting state after test {}", test.name));

                if result.is_err() {
                    break;
                }
            }
            result
        };

        match result {
            Ok(()) => {}
            Err(err) if case_failed => {
                // A poisoned session or failed reset is a consequence of the
                // failure added to `outcomes`. Report the cases
                // which the terminal session failure prevents from running.
                tracing::warn!(
                    ?err,
                    test = %test.name,
                    "a session cannot continue after a failed test case; stopping the run",
                );
                let reason = if poisoned {
                    format!("a session timed out during test {}", test.name)
                } else {
                    format!("a session failed during test {}", test.name)
                };
                outcomes.extend(tests[index + 1..].iter().map(|not_run| TestOutcome {
                    name: not_run.name.clone(),
                    scope: step_scope(not_run).to_string(),
                    status: TestStatus::NotRun {
                        reason: reason.clone(),
                    },
                }));
                break;
            }
            // The case passed and Reset still failed: a genuine runtime fault
            // with no user-attributable cause to fold it into.
            Err(err) => return Err(err),
        }
    }

    Ok(outcomes)
}

/// Gracefully stop every resident session, reporting the first failure but
/// always attempting all of them.
async fn shutdown_all(
    sessions: BTreeMap<String, DerivationSession>,
    timeouts: Timeouts,
) -> anyhow::Result<()> {
    let mut first_err = None;

    // Shutdowns are independent: run them concurrently.
    let shutdowns = sessions.into_iter().map(|(name, session)| async move {
        let result = match tokio::time::timeout(timeouts.transaction, session.shutdown()).await {
            Ok(result) => result,
            Err(_elapsed) => Err(anyhow::anyhow!(
                "shutdown timed out after {:?}",
                timeouts.transaction
            )),
        };
        (name, result)
    });

    for (name, shutdown) in futures::future::join_all(shutdowns).await {
        match shutdown {
            Ok(()) => {}
            Err(err) if first_err.is_none() => {
                first_err = Some(err.context(format!("shutting down session for {name}")));
            }
            Err(err) => tracing::warn!(?err, %name, "secondary session shutdown error"),
        }
    }

    match first_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

/// Bound on concurrently-starting sessions. Starts are concurrent because a
/// session start is dominated by its connector's startup (a container pull and
/// boot, for an image derivation) and a catalog's derivations have no startup
/// dependency on one another.
const MAX_CONCURRENT_STARTS: usize = 16;

/// Start a resident [`DerivationSession`] for every enabled derivation,
/// concurrently (see [`MAX_CONCURRENT_STARTS`]).
async fn start_sessions(
    collections: &BTreeMap<String, proto_flow::Arc<CollectionSpec>>,
    store: &Arc<Mutex<CollectionStore>>,
    options: &Options,
) -> anyhow::Result<BTreeMap<String, DerivationSession>> {
    let registry = service_kit::Registry::new();
    let n_shards = options.splits.max(1);

    // Select and validate up front, so a malformed catalog fails before any
    // connector boots, and so each start below closes over *owned* values. The
    // latter is load-bearing: a closure that's higher-ranked over the borrows in
    // `collections` defeats rustc's auto-trait inference in a caller which
    // awaits `run_tests` from deep within its own dispatch, and flowctl's CLI
    // future then fails to prove it is Send.
    let mut pending = Vec::new();

    for (name, spec) in collections {
        let Some(derivation) = &spec.derivation else {
            continue;
        };
        let shard_template = derivation
            .shard_template
            .as_ref()
            .with_context(|| format!("derivation {name} has no shard template"))?;

        if shard_template.disable {
            continue; // Disabled tasks don't run (matching the graph).
        }
        let logger_factory = logger_factory(&options.log_handler, shard_template)
            .with_context(|| format!("building logger for derivation {name}"))?;

        pending.push((name.clone(), spec.clone(), logger_factory));
    }

    let starts = pending.into_iter().map(|(name, spec, logger_factory)| {
        let connector_router = options.connector_router.clone();
        let registry = registry.clone();
        let store = store.clone();
        let start_timeout = options.timeouts.start;

        async move {
            // Dropping the timed-out start drops its shard request streams,
            // which cancels the in-flight connector stream.
            let session = tokio::time::timeout(
                start_timeout,
                DerivationSession::start(
                    &spec,
                    n_shards,
                    connector_router,
                    registry,
                    store,
                    logger_factory,
                ),
            )
            .await
            .unwrap_or_else(|_elapsed| Err(anyhow::anyhow!("timed out after {start_timeout:?}")))
            .with_context(|| format!("starting derivation session for {name}"))?;

            anyhow::Ok((name, session))
        }
    });

    let mut starts = futures::stream::iter(starts).buffer_unordered(MAX_CONCURRENT_STARTS);
    let mut sessions = BTreeMap::new();
    let mut errors = Vec::new();

    // Start all sessions, gathering startup errors for consolidated reporting.
    while let Some(started) = starts.next().await {
        match started {
            Ok((name, session)) => {
                sessions.insert(name, session);
            }
            Err(err) => errors.push(err),
        }
    }

    if errors.is_empty() {
        return Ok(sessions);
    }
    _ = shutdown_all(sessions, options.timeouts).await;

    if errors.len() == 1 {
        return Err(errors.pop().unwrap());
    }
    Err(anyhow::anyhow!(
        "{} derivation sessions failed to start:\n{}",
        errors.len(),
        errors
            .into_iter()
            .map(|err| format!("{err:#}"))
            .collect::<Vec<_>>()
            .join("\n")
    ))
}

/// One derivation's logger seam: `log_handler`, gated by the task's own
/// `shards: {logLevel}` as carried by its shard template's
/// `estuary.dev/log-level` label.
/// `use<>`: the factory clones what it needs and borrows neither argument. Under
/// edition 2024 an unqualified `impl Trait` captures every in-scope lifetime, and
/// a factory carrying two phantom lifetimes makes the futures holding it
/// higher-ranked — which defeats auto-trait inference in callers that await
/// `run_tests` from deep within their own dispatch, down to flowctl's CLI future
/// failing to prove it is Send.
fn logger_factory(
    log_handler: &LogHandler,
    shard_template: &proto_gazette::consumer::ShardSpec,
) -> anyhow::Result<impl runtime_next::LoggerFactory + use<>> {
    let labels = shard_template
        .labels
        .as_ref()
        .context("shard template has no label set")?;

    let level = labels::expect_one(labels, labels::LOG_LEVEL)?;
    let level = ops::LogLevel::from_str_name(level)
        .with_context(|| format!("invalid {} label {level:?}", labels::LOG_LEVEL))?;

    // `Arc<dyn Fn>` isn't itself an `Fn`, so wrap it in a closure which is (and
    // is Clone + Send + Sync, as the factory requires).
    let log_handler = log_handler.clone();

    Ok(runtime_next::FnLoggerFactory::new(
        move |log: &ops::Log| (log_handler)(log),
        // Nothing moves this level once set: `start_sessions` passes no
        // `set_log_level` to `runtime_next::shard::Service`.
        Arc::new(AtomicI32::new(level as i32)),
    ))
}

/// The first step's scope of a test (empty for a test with no steps).
fn step_scope(test: &TestSpec) -> &str {
    test.steps
        .first()
        .map(|s| s.step_scope.as_str())
        .unwrap_or("")
}

/// Drives the scheduler's Read / Ingest / Verify / Advance against the resident
/// sessions and the collection store.
struct LiveDriver<'a> {
    collections: &'a BTreeMap<String, proto_flow::Arc<CollectionSpec>>,
    last_scope: String, // Most-recently executed step, for reporting.
    poisoned: bool,     // Set on timeout.
    sessions: &'a mut BTreeMap<String, DerivationSession>,
    store: Arc<Mutex<CollectionStore>>,
    timeouts: Timeouts,
}

impl Driver for LiveDriver<'_> {
    fn begin_transaction(&mut self) {
        self.store.lock().unwrap().begin_transaction();
    }

    async fn read(&mut self, read: &PendingRead) -> anyhow::Result<(Clock, Clock)> {
        let session = self
            .sessions
            .get_mut(&read.derivation)
            .with_context(|| format!("no resident session for derivation {}", read.derivation))?;

        match tokio::time::timeout(self.timeouts.transaction, session.read(read)).await {
            Ok(result) => result,
            Err(_elapsed) => {
                self.poisoned = true;
                Err(anyhow::anyhow!(
                    "transaction of derivation {} timed out after {:?}",
                    read.derivation,
                    self.timeouts.transaction,
                ))
            }
        }
    }

    async fn ingest(&mut self, test: &TestSpec, test_step: usize) -> anyhow::Result<Clock> {
        let step = &test.steps[test_step];
        self.last_scope = step.step_scope.clone();
        let collection = self
            .collections
            .get(&step.collection)
            .with_context(|| format!("unknown collection {}", step.collection))?;
        steps::ingest(&self.store, collection, &step.docs_json_vec)
            .map_err(doc::combine::merge_validation_values)
    }

    async fn verify(
        &mut self,
        test: &TestSpec,
        test_step: usize,
        from: &Clock,
        to: &Clock,
    ) -> anyhow::Result<()> {
        let step = &test.steps[test_step];
        self.last_scope = step.step_scope.clone();
        let collection = self
            .collections
            .get(&step.collection)
            .with_context(|| format!("unknown collection {}", step.collection))?;

        let failures = steps::verify(&self.store, collection, step, from, to)
            .map_err(doc::combine::merge_validation_values)?;
        if failures.is_empty() {
            return Ok(());
        }
        anyhow::bail!(crate::diff::render_failures(&failures));
    }

    async fn advance(&mut self, _delta: TestTime) -> anyhow::Result<()> {
        // Synthetic time lives entirely in the graph, which withholds a delayed
        // read until its `ready_at`. The session has no clock to advance.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::logger_factory;
    use runtime_next::{Logger, LoggerFactory};
    use std::sync::{Arc, Mutex};

    /// Levels which reach the sink for a task labeled `logLevel`.
    fn forwarded(log_level: &str) -> Vec<ops::LogLevel> {
        let shard_template = proto_gazette::consumer::ShardSpec {
            labels: Some(labels::build_set([(labels::LOG_LEVEL, log_level)])),
            ..Default::default()
        };

        let seen: Arc<Mutex<Vec<ops::LogLevel>>> = Default::default();
        let logger = {
            let seen = seen.clone();
            let log_handler: super::LogHandler = Arc::new(move |log: &ops::Log| {
                seen.lock().unwrap().push(log.level());
            });
            logger_factory(&log_handler, &shard_template)
                .unwrap()
                .open("acmeCo/a-task")
        };

        for level in [
            ops::LogLevel::Error,
            ops::LogLevel::Warn,
            ops::LogLevel::Info,
            ops::LogLevel::Debug,
            ops::LogLevel::Trace,
        ] {
            logger.log(&ops::Log {
                level: level as i32,
                message: "hello".to_string(),
                ..Default::default()
            });
        }

        let seen = seen.lock().unwrap();
        seen.clone()
    }

    #[test]
    fn task_log_level_gates_the_sink() {
        // "info" is what a build labels a task which declares no `shards`.
        assert_eq!(
            forwarded("info"),
            vec![
                ops::LogLevel::Error,
                ops::LogLevel::Warn,
                ops::LogLevel::Info,
            ]
        );

        // Raising the task is how a user gets its debug output into
        // `flowctl raw test`'s tracing stream or a publication's job logs.
        assert_eq!(
            forwarded("debug"),
            vec![
                ops::LogLevel::Error,
                ops::LogLevel::Warn,
                ops::LogLevel::Info,
                ops::LogLevel::Debug,
            ]
        );
    }
}
