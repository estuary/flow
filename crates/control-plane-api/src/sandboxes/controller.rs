//! The controller task of each sandbox, which owns its lifecycle.
//! The task's id is the sandbox's id.
//!
//! The controller is the only writer of a record's `status`, its instance
//! (`provider` and `provider_state`), and `snapshot_at`. Each poll reads the
//! record and takes the one [`Step`] its status calls for:
//!
//! - Starting: choose a handle, if there's none. `Provider::start` an instance
//!   under it, `Provider::prepare` it, and `Restore` the snapshot through its
//!   sandbox-init. Then it's running. If the `Restore` fails, terminate the
//!   instance, and become stopped.
//! - Running: stop when told to. Otherwise, `Snapshot` it once it could have
//!   been idle for the idle timeout. If it has, become stopping.
//! - Stopping: `Snapshot` it, and persist what became of the snapshot. Then
//!   terminate the instance, and become stopped or failed.
//! - Stopped: start when told to, or delete.
//! - Failed: delete.
//!
//! A `Snapshot` fences sandbox-init: it serves no new command. An idle
//! `Snapshot` which finds commands open, or too recent, is busy and doesn't
//! fence. Commands go to sandbox-init directly, so only it knows how long the
//! sandbox has been idle. The next check is due when the sandbox reports it
//! could first be idle for the timeout. A sandbox-init which isn't armed has
//! restarted, and lost `/work`, so the sandbox fails. So does an instance whose
//! URL answers 404 (gRPC UNIMPLEMENTED), as a lost Cloud Run instance's does.
//! So does one which stays unreachable for the probe window, or whose snapshot
//! is too large.
//!
//! A `Restore` is called once per instance. A sandbox which fails to restore
//! starts again only when it's told to, with a new instance.
//!
//! A hung instance can hold a call open: a proxy in front of it, such as Cloud
//! Run's front end, answers HTTP/2 pings itself. So a Snapshot which sends
//! nothing for [`SNAPSHOT_IDLE_TIMEOUT`] has an unreachable instance, and a
//! Restore fails after [`RESTORE_TIMEOUT`].
//!
//! The API sends [`Message`]s. Every poll takes all of them from its inbox.
//! A message which the status can't act on yet is kept as the `intent` of
//! [`State`]: a Stop while starting, a Start while stopping, or a Delete
//! until the sandbox is stopped or failed. A later message replaces or
//! withdraws a Stop or Start. A Delete is final, and stops a running sandbox.
//! A message which doesn't apply to the status is ignored.
//!
//! A failed provider or store call fails the poll. The automations server polls
//! the task again once its heartbeat times out, which also retries a call cut
//! short by a crash. A sandbox which can't start retries indefinitely: that's
//! an incident for operators, not a state of the sandbox.

use super::{Message, Providers, Sandbox, Status, provider, snapshots};
use anyhow::Context;
use futures::StreamExt;
use proto_flow::sandbox as proto;
use std::time::Duration;

/// How long an instance may stay unreachable before the sandbox fails.
pub const PROBE_WINDOW: Duration = Duration::from_secs(120);
/// Interval of the retries of an unreachable instance.
const PROBE_INTERVAL: Duration = Duration::from_secs(15);
/// A Snapshot which sends nothing for this long has an unreachable instance.
/// A hung instance can leave the call open, and HTTP/2 keepalive doesn't
/// notice when a proxy answers pings, as Cloud Run's front end does.
pub const SNAPSHOT_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
/// Bounds a Restore, which a hung instance would otherwise hold open.
pub const RESTORE_TIMEOUT: Duration = Duration::from_secs(300);

pub struct Controller {
    pub providers: std::sync::Arc<Providers>,
    /// Where snapshots are stored.
    pub snapshots: std::sync::Arc<snapshots::Store>,
    /// A running sandbox which is idle this long is stopped.
    pub idle_timeout: Duration,
    /// [`PROBE_WINDOW`], except in tests.
    pub probe_window: Duration,
}

/// State of a controller between its polls. It's persisted with the outcome
/// of each poll.
#[derive(Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct State {
    /// Handle of the instance which the sandbox is starting. It's chosen as
    /// the sandbox starts, and persisted before `Provider::start` is called, so
    /// that a retry finds whatever an interrupted call started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
    /// Whether the starting instance is prepared.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub prepared: bool,
    /// When the next check of a running sandbox is due.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Since when the instance has been unreachable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unreachable_since: Option<chrono::DateTime<chrono::Utc>>,
    /// What became of the snapshot of a stopping sandbox. It's persisted
    /// before the instance is terminated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<SnapshotResult>,
    /// The latest message which the sandbox hasn't acted on yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent: Option<Message>,
}

#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SnapshotResult {
    /// The snapshot is stored, so the sandbox becomes stopped.
    Stored,
    /// `/work` is lost, so the sandbox becomes failed.
    Lost,
}

/// What a poll does.
#[derive(Debug, PartialEq)]
pub enum Step {
    /// Choose the handle of a new instance, and become starting.
    Start,
    /// Start an instance under the chosen handle.
    ProviderStart { handle: String },
    /// Bring the started instance to readiness, after which its sandbox-init
    /// can be dialed.
    ProviderPrepare,
    /// Restore the snapshot, if any, and become running.
    Restore,
    /// Snapshot a running sandbox if it's idle, and become stopping.
    IdleCheck,
    /// Become stopping.
    Stop,
    /// Snapshot `/work`, and persist what became of the snapshot.
    Snapshot,
    /// Terminate the instance, and become stopped or failed.
    ProviderTerminate(SnapshotResult),
    /// Delete the snapshot and then the record.
    Delete,
    /// Nothing is due for this long.
    Wait(Duration),
    /// Nothing is due until a message arrives.
    Suspend,
}

/// Returns the step which `sandbox` calls for. It takes every message from
/// `inbox`, and keeps in `state.intent` the latest which is yet to be acted on.
pub fn next_step(
    sandbox: &Sandbox,
    state: &mut State,
    inbox: &mut std::collections::VecDeque<(models::Id, Option<Message>)>,
    now: chrono::DateTime<chrono::Utc>,
) -> Step {
    for message in inbox.drain(..).filter_map(|(_, message)| message) {
        match (state.intent, sandbox.status, message) {
            // A Delete is final: no later message replaces or withdraws it.
            (Some(Message::Delete), _, Message::Delete) => {}
            (Some(Message::Delete), _, _) => ignore(sandbox, message),

            (_, _, Message::Delete)
            | (_, Status::Starting | Status::Running, Message::Stop)
            | (_, Status::Stopping | Status::Stopped, Message::Start) => {
                state.intent = Some(message)
            }
            // The sandbox is already headed where the message asks, which
            // withdraws an earlier message that asked otherwise.
            (_, Status::Starting, Message::Start) | (_, Status::Stopping, Message::Stop) => {
                state.intent = None
            }
            _ => ignore(sandbox, message),
        }
    }

    match sandbox.status {
        Status::Starting => match (&sandbox.provider_state, &state.handle) {
            (None, None) => Step::Start,
            (None, Some(handle)) => Step::ProviderStart {
                handle: handle.clone(),
            },
            (Some(_), _) if !state.prepared => Step::ProviderPrepare,
            (Some(_), _) => Step::Restore,
        },
        Status::Running => {
            match state.intent {
                Some(Message::Stop) => {
                    state.intent = None;
                    return Step::Stop;
                }
                // The Delete is kept, and applies once the sandbox has stopped.
                Some(Message::Delete) => return Step::Stop,
                Some(Message::Start) | None => {}
            }
            match state.check_at {
                Some(check_at) if check_at > now => {
                    Step::Wait((check_at - now).to_std().unwrap_or_default())
                }
                _ => Step::IdleCheck,
            }
        }
        Status::Stopping => match state.snapshot {
            None => Step::Snapshot,
            Some(result) => Step::ProviderTerminate(result),
        },
        Status::Stopped | Status::Failed => match state.intent.take() {
            Some(Message::Delete) => Step::Delete,
            Some(Message::Start) if sandbox.status == Status::Stopped => Step::Start,
            Some(message) => {
                ignore(sandbox, message);
                Step::Suspend
            }
            None => Step::Suspend,
        },
    }
}

fn ignore(sandbox: &Sandbox, message: Message) {
    tracing::warn!(%sandbox.id, status = ?sandbox.status, ?message, "ignoring sandbox message which doesn't apply");
}

#[derive(Debug)]
pub enum Outcome {
    /// The record no longer exists.
    Done,
    /// Only the controller's state changed.
    Continue,
    Starting {
        id: models::Id,
    },
    ProviderStarted {
        id: models::Id,
        provider: &'static str,
        state: provider::State,
    },
    /// The instance couldn't be restored, and is terminated. The sandbox is
    /// stopped, and its snapshot is unchanged.
    RestoreFailed {
        id: models::Id,
    },
    Running {
        id: models::Id,
    },
    Stopping {
        id: models::Id,
    },
    Stopped {
        id: models::Id,
    },
    Failed {
        id: models::Id,
    },
    Deleted {
        id: models::Id,
    },
    Wait(Duration),
    Suspend,
}

/// Outcomes of a snapshot of an instance, other than a stored one.
enum SnapshotError {
    /// sandbox-init was busy, so the idle snapshot didn't happen.
    Busy { open_execs: u32, idle_for: Duration },
    /// sandbox-init isn't armed: it restarted, and `/work` is lost.
    Unarmed(tonic::Status),
    /// The instance's URL serves no sandbox-init: the instance is gone, and
    /// `/work` is lost.
    Gone(tonic::Status),
    /// The instance couldn't be reached, or failed to produce the snapshot.
    Instance(anyhow::Error),
    /// The store failed to put it.
    Store(anyhow::Error),
}

impl automations::Executor for Controller {
    const TASK_TYPE: automations::TaskType = automations::task_types::SANDBOX_CONTROLLER;

    type Receive = Message;
    type State = State;
    type Outcome = Outcome;

    async fn poll<'s>(
        &'s self,
        pool: &'s sqlx::PgPool,
        task_id: models::Id,
        _parent_id: Option<models::Id>,
        state: &'s mut Self::State,
        inbox: &'s mut std::collections::VecDeque<(models::Id, Option<Self::Receive>)>,
    ) -> anyhow::Result<Self::Outcome> {
        let sandbox = sqlx::query_as!(
            Sandbox,
            r#"
            select
                id as "id!: models::Id",
                user_id,
                catalog_name,
                created_at,
                status as "status: Status",
                provider,
                provider_state,
                snapshot_at
            from internal.sandboxes
            where id = $1
            "#,
            task_id as models::Id,
        )
        .fetch_optional(pool)
        .await
        .context("fetching sandbox record")?;

        let Some(sandbox) = sandbox else {
            inbox.clear();
            return Ok(Outcome::Done);
        };
        let id = sandbox.id;
        let now = chrono::Utc::now();
        let step = next_step(&sandbox, state, inbox, now);

        Ok(match step {
            Step::Start => {
                *state = State {
                    handle: Some(format!("sbx-{:016x}", rand::random::<u64>())),
                    intent: state.intent,
                    ..Default::default()
                };
                tracing::info!(%id, "starting sandbox");
                Outcome::Starting { id }
            }
            Step::ProviderStart { handle } => {
                let provider = self
                    .providers
                    .default_provider()
                    .expect("agents which run sandbox controllers have a default provider");
                let instance = provider
                    .start(id, &handle)
                    .await
                    .context("starting sandbox instance")?;

                tracing::info!(%id, %handle, provider = provider.kind(), "started sandbox instance");
                Outcome::ProviderStarted {
                    id,
                    provider: provider.kind(),
                    state: instance,
                }
            }
            Step::ProviderPrepare => {
                let (provider, instance) = self.instance(&sandbox)?;
                provider
                    .prepare(instance)
                    .await
                    .context("preparing sandbox instance")?;
                state.prepared = true;
                Outcome::Continue
            }
            Step::Restore => {
                let (provider, instance) = self.instance(&sandbox)?;

                let body = if sandbox.snapshot_at.is_some() {
                    let Some(body) = self.snapshots.get(id).await? else {
                        tracing::warn!(%id, "sandbox snapshot is missing, so the sandbox failed");
                        provider
                            .terminate(instance)
                            .await
                            .context("terminating sandbox instance")?;
                        *state = State {
                            intent: state.intent,
                            ..Default::default()
                        };
                        return Ok(Outcome::Failed { id });
                    };
                    Some(body)
                } else {
                    None
                };
                let endpoint = provider
                    .endpoint(instance)
                    .await
                    .context("fetching sandbox endpoint")?;

                if let Err(err) = restore(&endpoint, body).await {
                    tracing::warn!(%id, ?err, "failed to restore sandbox instance, so the sandbox is stopped until it's started again");
                    // A retry of a failed terminate calls Restore again, which
                    // sandbox-init refuses, and then terminates again.
                    provider
                        .terminate(instance)
                        .await
                        .context("terminating sandbox instance")?;
                    *state = State {
                        intent: state.intent,
                        ..Default::default()
                    };
                    return Ok(Outcome::RestoreFailed { id });
                }
                // Restore made sandbox-init idle.
                *state = State {
                    check_at: Some(now + self.idle_timeout),
                    intent: state.intent,
                    ..Default::default()
                };
                tracing::info!(%id, "sandbox is running");
                Outcome::Running { id }
            }
            Step::IdleCheck => {
                self.snapshot(&sandbox, state, now, Some(self.idle_timeout))
                    .await?
            }
            Step::Stop => {
                *state = State {
                    intent: state.intent,
                    ..Default::default()
                };
                tracing::info!(%id, "stopping sandbox");
                Outcome::Stopping { id }
            }
            Step::Snapshot => self.snapshot(&sandbox, state, now, None).await?,
            Step::ProviderTerminate(result) => {
                let (provider, instance) = self.instance(&sandbox)?;
                provider
                    .terminate(instance)
                    .await
                    .context("terminating sandbox instance")?;
                *state = State {
                    intent: state.intent,
                    ..Default::default()
                };
                match result {
                    SnapshotResult::Stored => {
                        tracing::info!(%id, "sandbox is stopped");
                        Outcome::Stopped { id }
                    }
                    SnapshotResult::Lost => Outcome::Failed { id },
                }
            }
            Step::Delete => {
                // A snapshot can be stored without `snapshot_at` being set,
                // when the sandbox failed after its first snapshot was put.
                self.snapshots
                    .delete(id)
                    .await
                    .context("deleting sandbox snapshot")?;
                tracing::info!(%id, "deleted sandbox");
                Outcome::Deleted { id }
            }
            Step::Wait(wait) => Outcome::Wait(wait),
            Step::Suspend => Outcome::Suspend,
        })
    }
}

impl Controller {
    /// The provider and identity of the sandbox's instance.
    fn instance<'s>(
        &'s self,
        sandbox: &'s Sandbox,
    ) -> anyhow::Result<(
        &'s std::sync::Arc<dyn provider::Provider>,
        &'s provider::State,
    )> {
        let (Some(kind), Some(instance)) = (&sandbox.provider, &sandbox.provider_state) else {
            // A CHECK constraint on the table enforces this pairing.
            panic!(
                "sandbox {} has no instance while {:?}",
                sandbox.id, sandbox.status
            );
        };
        let provider = self.providers.serving(kind, &sandbox.catalog_name)?;
        Ok((provider, instance))
    }

    /// Snapshots a running or stopping sandbox into the store, and keeps what
    /// became of the snapshot in `state`. The sandbox is then stopping. A
    /// running sandbox is snapshot only if it's been idle for `if_idle_for`.
    async fn snapshot(
        &self,
        sandbox: &Sandbox,
        state: &mut State,
        now: chrono::DateTime<chrono::Utc>,
        if_idle_for: Option<Duration>,
    ) -> anyhow::Result<Outcome> {
        let id = sandbox.id;
        let (provider, instance) = self.instance(sandbox)?;
        let endpoint = provider
            .endpoint(instance)
            .await
            .context("fetching sandbox endpoint")?;

        let result = match snapshot(&endpoint, if_idle_for, &self.snapshots, id).await {
            Ok(snapshots::Put::Stored) => SnapshotResult::Stored,
            Ok(snapshots::Put::TooLarge) => {
                tracing::warn!(%id, "sandbox snapshot is too large, so the sandbox failed");
                SnapshotResult::Lost
            }
            Err(SnapshotError::Busy {
                open_execs,
                idle_for,
            }) => {
                // An open command must close before the idle timeout starts.
                let until_idle = if open_execs == 0 {
                    self.idle_timeout.saturating_sub(idle_for)
                } else {
                    self.idle_timeout
                };
                *state = State {
                    check_at: Some(now + until_idle),
                    intent: state.intent,
                    ..Default::default()
                };
                return Ok(Outcome::Continue);
            }
            Err(SnapshotError::Unarmed(status)) => {
                tracing::warn!(%id, ?status, "sandbox-init restarted and lost /work, so the sandbox failed");
                SnapshotResult::Lost
            }
            Err(SnapshotError::Gone(status)) => {
                tracing::warn!(%id, ?status, "sandbox instance is gone, so the sandbox failed");
                SnapshotResult::Lost
            }
            Err(SnapshotError::Instance(err)) => {
                let since = *state.unreachable_since.get_or_insert(now);

                if (now - since).to_std().unwrap_or_default() < self.probe_window {
                    tracing::warn!(%id, ?err, "failed to snapshot sandbox instance (will retry)");
                    state.check_at = Some(now + PROBE_INTERVAL);
                    return Ok(match sandbox.status {
                        Status::Running => Outcome::Continue,
                        _ => Outcome::Wait(PROBE_INTERVAL),
                    });
                }
                tracing::warn!(%id, ?err, "sandbox instance couldn't be snapshotted, so the sandbox failed");
                SnapshotResult::Lost
            }
            // An idle snapshot fenced sandbox-init, so it's now stopping.
            // A stopping sandbox retries its snapshot.
            Err(SnapshotError::Store(err)) if sandbox.status == Status::Running => {
                tracing::warn!(%id, ?err, "failed to store sandbox snapshot, so stopping the sandbox");
                *state = State {
                    intent: state.intent,
                    ..Default::default()
                };
                return Ok(Outcome::Stopping { id });
            }
            Err(SnapshotError::Store(err)) => return Err(err.context("storing sandbox snapshot")),
        };

        tracing::info!(%id, ?result, idle = if_idle_for.is_some(), "sandbox instance is snapshot");
        *state = State {
            snapshot: Some(result),
            intent: state.intent,
            ..Default::default()
        };
        Ok(Outcome::Stopping { id })
    }
}

/// Streams a snapshot of the instance's `/work` into the store.
async fn snapshot(
    endpoint: &provider::Endpoint,
    if_idle_for: Option<Duration>,
    store: &snapshots::Store,
    id: models::Id,
) -> Result<snapshots::Put, SnapshotError> {
    let mut client = endpoint.dial().map_err(SnapshotError::Instance)?;

    let request = proto::SnapshotRequest {
        if_idle_for_ms: if_idle_for.map(|d| d.as_millis() as u64),
    };
    // sandbox-init refuses a Snapshot before its first response, so a
    // refusal may arrive at the call or at the first read.
    let first = tokio::time::timeout(SNAPSHOT_IDLE_TIMEOUT, async {
        let mut responses = client.snapshot(request).await?.into_inner();
        let first = responses.message().await?;
        Ok::<_, tonic::Status>((responses, first))
    })
    .await;

    let (responses, first) = match first {
        Ok(Ok((responses, Some(first)))) => (responses, first),
        Ok(Ok((_, None))) => {
            return Err(SnapshotError::Instance(anyhow::anyhow!(
                "sandbox snapshot ended before its first response"
            )));
        }
        Ok(Err(status)) if status.code() == tonic::Code::FailedPrecondition => {
            return Err(SnapshotError::Unarmed(status));
        }
        Ok(Err(status)) if status.code() == tonic::Code::Unimplemented => {
            return Err(SnapshotError::Gone(status));
        }
        Ok(Err(status)) => {
            return Err(SnapshotError::Instance(
                proto_grpc::status_to_anyhow(status).context("starting sandbox snapshot"),
            ));
        }
        Err(_) => {
            return Err(SnapshotError::Instance(anyhow::anyhow!(
                "sandbox snapshot didn't start within {SNAPSHOT_IDLE_TIMEOUT:?}"
            )));
        }
    };
    if first.busy {
        return Err(SnapshotError::Busy {
            open_execs: first.open_execs,
            idle_for: Duration::from_millis(first.idle_for_ms),
        });
    }

    // A failure of the snapshot fails the body, and is also kept so that it's
    // told apart from a failure of the store.
    let failure = std::sync::Arc::new(std::sync::Mutex::new(None));
    let body = futures::stream::unfold(Some(responses), {
        let failure = failure.clone();
        move |responses| {
            let failure = failure.clone();
            async move {
                let mut responses = responses?;
                match next_message(&mut responses).await {
                    Ok(Some(response)) => Some((Ok(response.data), Some(responses))),
                    Ok(None) => None,
                    Err(err) => {
                        let message = format!("{err:#}");
                        *failure.lock().unwrap() = Some(err);
                        Some((Err(anyhow::anyhow!(message)), None))
                    }
                }
            }
        }
    });

    let put = store.put(id, body.boxed()).await;
    let failure = failure.lock().unwrap().take();

    match (put, failure) {
        (_, Some(err)) => Err(SnapshotError::Instance(err)),
        (Ok(put), None) => Ok(put),
        (Err(err), None) => Err(SnapshotError::Store(err)),
    }
}

/// Reads the next message of a Snapshot, which fails if none arrives within
/// [`SNAPSHOT_IDLE_TIMEOUT`].
async fn next_message(
    responses: &mut tonic::Streaming<proto::SnapshotResponse>,
) -> anyhow::Result<Option<proto::SnapshotResponse>> {
    match tokio::time::timeout(SNAPSHOT_IDLE_TIMEOUT, responses.message()).await {
        Ok(Ok(message)) => Ok(message),
        Ok(Err(status)) => {
            Err(proto_grpc::status_to_anyhow(status).context("reading sandbox snapshot"))
        }
        Err(_) => anyhow::bail!("sandbox snapshot sent nothing for {SNAPSHOT_IDLE_TIMEOUT:?}"),
    }
}

/// Arms the instance's sandbox-init, extracting snapshot `body` into its `/work`.
async fn restore(
    endpoint: &provider::Endpoint,
    body: Option<snapshots::Body>,
) -> anyhow::Result<()> {
    let mut client = endpoint.dial()?;
    let (tx, rx) = tokio::sync::mpsc::channel(4);

    // A failure to read the body ends the requests early, which fails the
    // Restore, and is returned in place of its error.
    let feed = async move {
        let Some(mut body) = body else {
            return Ok(());
        };
        while let Some(data) = body.next().await {
            let data = data.context("reading sandbox snapshot")?;
            if tx.send(proto::RestoreRequest { data }).await.is_err() {
                break; // The Restore failed.
            }
        }
        anyhow::Ok(())
    };
    let call = client.restore(tokio_stream::wrappers::ReceiverStream::new(rx));

    let Ok((fed, result)) =
        tokio::time::timeout(RESTORE_TIMEOUT, async { futures::join!(feed, call) }).await
    else {
        anyhow::bail!("restoring sandbox snapshot took longer than {RESTORE_TIMEOUT:?}");
    };
    () = fed?;
    result
        .map_err(proto_grpc::status_to_anyhow)
        .context("restoring sandbox snapshot")?;
    Ok(())
}

impl automations::Outcome for Outcome {
    async fn apply<'s>(
        self,
        txn: &'s mut sqlx::PgConnection,
    ) -> anyhow::Result<automations::Action> {
        match self {
            Outcome::Done => return Ok(automations::Action::Done),
            Outcome::Continue => {}
            Outcome::Wait(wait) => return Ok(automations::Action::Sleep(wait)),
            Outcome::Suspend => return Ok(automations::Action::Suspend),

            Outcome::ProviderStarted {
                id,
                provider,
                state,
            } => {
                sqlx::query!(
                    r#"
                    update internal.sandboxes
                    set provider = $2, provider_state = $3, updated_at = now()
                    where id = $1
                    "#,
                    id as models::Id,
                    provider,
                    state,
                )
                .execute(&mut *txn)
                .await
                .context("storing the sandbox's instance")?;
            }
            Outcome::RestoreFailed { id } => {
                sqlx::query!(
                    r#"
                    update internal.sandboxes set
                        status = 'stopped',
                        provider = null,
                        provider_state = null,
                        updated_at = now()
                    where id = $1
                    "#,
                    id as models::Id,
                )
                .execute(&mut *txn)
                .await
                .context("storing the unrestored sandbox")?;
            }
            Outcome::Starting { id } => set_status(txn, id, Status::Starting).await?,
            Outcome::Running { id } => set_status(txn, id, Status::Running).await?,
            Outcome::Stopping { id } => set_status(txn, id, Status::Stopping).await?,
            Outcome::Stopped { id } => {
                sqlx::query!(
                    r#"
                    update internal.sandboxes set
                        status = 'stopped',
                        provider = null,
                        provider_state = null,
                        snapshot_at = now(),
                        updated_at = now()
                    where id = $1
                    "#,
                    id as models::Id,
                )
                .execute(&mut *txn)
                .await
                .context("storing the stopped sandbox")?;
            }
            Outcome::Failed { id } => {
                sqlx::query!(
                    r#"
                    update internal.sandboxes set
                        status = 'failed',
                        provider = null,
                        provider_state = null,
                        updated_at = now()
                    where id = $1
                    "#,
                    id as models::Id,
                )
                .execute(&mut *txn)
                .await
                .context("storing the failed sandbox")?;
            }
            Outcome::Deleted { id } => {
                sqlx::query!(
                    "delete from internal.sandboxes where id = $1",
                    id as models::Id,
                )
                .execute(&mut *txn)
                .await
                .context("deleting sandbox record")?;

                return Ok(automations::Action::Done);
            }
        }
        Ok(automations::Action::Sleep(Duration::ZERO))
    }
}

async fn set_status(
    txn: &mut sqlx::PgConnection,
    id: models::Id,
    status: Status,
) -> anyhow::Result<()> {
    sqlx::query!(
        "update internal.sandboxes set status = $2, updated_at = now() where id = $1",
        id as models::Id,
        status as Status,
    )
    .execute(txn)
    .await
    .with_context(|| format!("updating sandbox status to {status:?}"))?;
    Ok(())
}
