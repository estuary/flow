//! The controller task of each sandbox, which owns its lifecycle.
//! The task's id is the sandbox's id.
//!
//! The controller is the only writer of a record's `status`, its instance
//! (`provider` and `provider_state`), and `snapshot_at`. Each poll reads the
//! record and takes the one [`Step`] its status calls for:
//!
//! - Starting: mint a handle, `Provider::start` an instance, `Provider::prepare`
//!   it, and `Restore` the snapshot through its sandbox-init. Then it's running.
//! - Running: stop when told to. Otherwise, once a minute, `Snapshot` it if
//!   it's been idle for the idle timeout, and become stopped.
//! - Stopping: `Snapshot` it, and terminate the instance. Then it's stopped.
//! - Stopped: start when told to, or delete.
//! - Failed: delete.
//!
//! A `Snapshot` fences sandbox-init: it serves no new command. An idle
//! `Snapshot` which finds commands open, or too recent, is refused and doesn't
//! fence. A sandbox-init which isn't armed has restarted, and lost `/work`, so
//! the sandbox fails. So does one which stays unreachable for the probe window,
//! or whose snapshot is too large.
//!
//! A `Restore` is called once per instance. If it fails, the instance is
//! replaced under the same handle.
//!
//! The API sends [`Message`]s. The controller reads its inbox only while the
//! sandbox is running, stopped, or failed, and otherwise leaves messages there
//! until it is. A message which doesn't apply to the status is ignored.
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
/// Interval of the checks of a running sandbox.
const CHECK_INTERVAL: Duration = Duration::from_secs(60);
/// Interval of the retries of an unreachable instance.
const PROBE_INTERVAL: Duration = Duration::from_secs(15);
/// Delay before a starting sandbox replaces an instance it couldn't restore.
const REPLACE_DELAY: Duration = Duration::from_secs(15);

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
    /// Handle of the instance which the sandbox is starting. It's persisted
    /// before `Provider::start` is called, so that a retry replaces whatever
    /// an interrupted call created.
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
}

/// What a poll does.
#[derive(Debug, PartialEq)]
pub enum Step {
    /// Check that a sandbox which has a snapshot still does, and mint a handle.
    Begin,
    /// Start an instance under the minted handle.
    Start {
        handle: String,
    },
    Prepare,
    /// Restore the snapshot, if any, and become running.
    Restore,
    /// Snapshot a running sandbox if it's idle, and become stopped.
    Check,
    /// Become stopping.
    Stop,
    /// Snapshot `/work`, terminate the instance, and become stopped.
    Snapshot,
    /// Become starting.
    Restart,
    /// Delete the snapshot and then the record.
    Delete,
    /// Nothing is due for this long.
    Wait(Duration),
    /// Nothing is due until a message arrives.
    Suspend,
}

/// Returns the step which `sandbox` calls for. It takes the messages it acts
/// on from `inbox`, and leaves the rest.
pub fn next_step(
    sandbox: &Sandbox,
    state: &State,
    inbox: &mut std::collections::VecDeque<(models::Id, Option<Message>)>,
    now: chrono::DateTime<chrono::Utc>,
) -> Step {
    match sandbox.status {
        Status::Starting => match (&state.handle, &sandbox.provider_state) {
            (None, _) => Step::Begin,
            (Some(handle), None) => Step::Start {
                handle: handle.clone(),
            },
            (Some(_), Some(_)) if !state.prepared => Step::Prepare,
            (Some(_), Some(_)) => Step::Restore,
        },
        Status::Running => {
            while let Some((_, message)) = inbox.pop_front() {
                match message {
                    Some(Message::Stop) => return Step::Stop,
                    other => ignore(sandbox, other),
                }
            }
            match state.check_at {
                Some(check_at) if check_at > now => {
                    Step::Wait((check_at - now).to_std().unwrap_or_default())
                }
                _ => Step::Check,
            }
        }
        Status::Stopping => Step::Snapshot,
        Status::Stopped | Status::Failed => {
            while let Some((_, message)) = inbox.pop_front() {
                match message {
                    Some(Message::Start) if sandbox.status == Status::Stopped => {
                        return Step::Restart;
                    }
                    Some(Message::Delete) => return Step::Delete,
                    other => ignore(sandbox, other),
                }
            }
            Step::Suspend
        }
    }
}

fn ignore(sandbox: &Sandbox, message: Option<Message>) {
    if let Some(message) = message {
        tracing::warn!(%sandbox.id, status = ?sandbox.status, ?message, "ignoring sandbox message which doesn't apply");
    }
}

#[derive(Debug)]
pub enum Outcome {
    /// The record no longer exists.
    Done,
    /// Only the controller's state changed.
    Continue,
    Started {
        id: models::Id,
        provider: &'static str,
        state: provider::State,
    },
    /// The instance couldn't be restored. It's forgotten, and a new one is
    /// started after `wait`.
    Unstarted {
        id: models::Id,
        wait: Duration,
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
    Restarted {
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
    /// sandbox-init refused an idle snapshot, because it isn't idle.
    Busy,
    /// sandbox-init isn't armed: it restarted, and `/work` is lost.
    Unarmed(tonic::Status),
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
            Step::Begin => {
                if sandbox.snapshot_at.is_some() && self.snapshots.get(id).await?.is_none() {
                    tracing::warn!(%id, "sandbox snapshot is missing, so the sandbox failed");
                    return Ok(Outcome::Failed { id });
                }
                state.handle = Some(format!("sbx-{:016x}", rand::random::<u64>()));
                Outcome::Continue
            }
            Step::Start { handle } => {
                let provider = self
                    .providers
                    .default_provider()
                    .context("no default sandbox provider is configured")?;
                let instance = provider
                    .start(&handle)
                    .await
                    .context("starting sandbox instance")?;

                tracing::info!(%id, %handle, provider = provider.kind(), "started sandbox instance");
                Outcome::Started {
                    id,
                    provider: provider.kind(),
                    state: instance,
                }
            }
            Step::Prepare => {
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
                        *state = State::default();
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
                    tracing::warn!(%id, ?err, "failed to restore sandbox instance, so replacing it");
                    state.prepared = false;
                    return Ok(Outcome::Unstarted {
                        id,
                        wait: REPLACE_DELAY,
                    });
                }
                *state = State {
                    check_at: Some(now + CHECK_INTERVAL),
                    ..Default::default()
                };
                tracing::info!(%id, "sandbox is running");
                Outcome::Running { id }
            }
            Step::Check => {
                self.snapshot(&sandbox, state, now, Some(self.idle_timeout))
                    .await?
            }
            Step::Stop => {
                *state = State::default();
                tracing::info!(%id, "stopping sandbox");
                Outcome::Stopping { id }
            }
            Step::Snapshot => self.snapshot(&sandbox, state, now, None).await?,
            Step::Restart => {
                *state = State::default();
                tracing::info!(%id, "starting sandbox");
                Outcome::Restarted { id }
            }
            Step::Delete => {
                if sandbox.snapshot_at.is_some() {
                    self.snapshots
                        .delete(id)
                        .await
                        .context("deleting sandbox snapshot")?;
                }
                inbox.clear();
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
            panic!(
                "sandbox {} has no instance while {:?}",
                sandbox.id, sandbox.status
            );
        };
        let provider = self.providers.serving(kind, &sandbox.catalog_name)?;
        Ok((provider, instance))
    }

    /// Snapshots a running or stopping sandbox into the store, and then
    /// terminates its instance. A running sandbox is snapshot only if it's
    /// been idle for `if_idle_for`.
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

        let stored = match snapshot(&endpoint, if_idle_for, &self.snapshots, id).await {
            Ok(snapshots::Put::Stored) => true,
            Ok(snapshots::Put::TooLarge) => {
                tracing::warn!(%id, "sandbox snapshot is too large, so the sandbox failed");
                false
            }
            Err(SnapshotError::Busy) => {
                *state = State {
                    check_at: Some(now + CHECK_INTERVAL),
                    ..Default::default()
                };
                return Ok(Outcome::Continue);
            }
            Err(SnapshotError::Unarmed(status)) => {
                tracing::warn!(%id, ?status, "sandbox-init restarted and lost /work, so the sandbox failed");
                false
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
                false
            }
            // An idle snapshot fenced sandbox-init, so it's now stopping.
            // A stopping sandbox retries its snapshot.
            Err(SnapshotError::Store(err)) if sandbox.status == Status::Running => {
                tracing::warn!(%id, ?err, "failed to store sandbox snapshot, so stopping the sandbox");
                *state = State::default();
                return Ok(Outcome::Stopping { id });
            }
            Err(SnapshotError::Store(err)) => return Err(err.context("storing sandbox snapshot")),
        };

        provider
            .terminate(instance)
            .await
            .context("terminating sandbox instance")?;
        *state = State::default();

        if stored {
            tracing::info!(%id, idle = if_idle_for.is_some(), "sandbox is stopped");
            Ok(Outcome::Stopped { id })
        } else {
            Ok(Outcome::Failed { id })
        }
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
    let responses = match client.snapshot(request).await {
        Ok(responses) => responses.into_inner(),
        Err(status) if status.code() == tonic::Code::Aborted => {
            return Err(SnapshotError::Busy);
        }
        Err(status) if status.code() == tonic::Code::FailedPrecondition => {
            return Err(SnapshotError::Unarmed(status));
        }
        Err(status) => {
            return Err(SnapshotError::Instance(
                proto_grpc::status_to_anyhow(status).context("starting sandbox snapshot"),
            ));
        }
    };

    // A failure of the snapshot fails the body, and is also kept so that it's
    // told apart from a failure of the store.
    let failure = std::sync::Arc::new(std::sync::Mutex::new(None));
    let body = responses.map({
        let failure = failure.clone();
        move |item| match item {
            Ok(response) => Ok(response.data),
            Err(status) => {
                let err = proto_grpc::status_to_anyhow(status).context("reading sandbox snapshot");
                let message = format!("{err:#}");
                *failure.lock().unwrap() = Some(err);
                Err(anyhow::anyhow!(message))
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

    let (fed, result) = futures::join!(feed, call);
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

            Outcome::Started {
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
            Outcome::Unstarted { id, wait } => {
                sqlx::query!(
                    r#"
                    update internal.sandboxes
                    set provider = null, provider_state = null, updated_at = now()
                    where id = $1
                    "#,
                    id as models::Id,
                )
                .execute(&mut *txn)
                .await
                .context("forgetting the sandbox's instance")?;

                return Ok(automations::Action::Sleep(wait));
            }
            Outcome::Running { id } => set_status(txn, id, Status::Running).await?,
            Outcome::Stopping { id } => set_status(txn, id, Status::Stopping).await?,
            Outcome::Restarted { id } => set_status(txn, id, Status::Starting).await?,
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
