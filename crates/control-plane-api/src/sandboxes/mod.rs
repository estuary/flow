//! A sandbox is a Linux environment where a user's AI agents run shell
//! commands. What persists of a sandbox is its `internal.sandboxes` record and,
//! once it has stopped, a snapshot of its `/work` ([`snapshots`]). While it
//! runs, an ephemeral instance of a [`Provider`] hosts it. The instance's
//! entrypoint is `flowctl raw sandbox-init`, which clients dial directly to
//! run commands.
//!
//! The record's controller task ([`controller`]) owns the sandbox's lifecycle,
//! and is the only writer of its status and instance. The API sends it
//! [`Message`]s.

pub mod controller;
pub mod credentials;
pub mod docker;
#[cfg(test)]
pub mod fake;
pub mod provider;
pub mod snapshots;

use anyhow::Context;
use provider::Provider;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct Sandbox {
    pub id: models::Id,
    pub user_id: uuid::Uuid,
    /// Catalog name on which creation was authorized.
    pub catalog_name: String,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub status: Status,
    /// [`Provider::kind`] of the provider which hosts the sandbox's instance.
    /// None while it has no instance.
    pub provider: Option<String>,
    /// Identity of the sandbox's instance, which its provider assigned.
    /// None while it has no instance.
    pub provider_state: Option<provider::State>,
    /// When the snapshot of the sandbox's `/work` was last stored.
    /// None if it never stopped.
    pub snapshot_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, sqlx::Type)]
#[sqlx(type_name = "internal.sandbox_status", rename_all = "lowercase")]
pub enum Status {
    /// An instance is being started, and the snapshot restored onto it.
    Starting,
    /// The instance runs commands.
    Running,
    /// The snapshot is being taken, and then the instance terminated.
    Stopping,
    /// The sandbox has no instance. Its snapshot is restored when it starts.
    Stopped,
    /// The sandbox's `/work` was lost. It's final: it can only be deleted.
    Failed,
}

/// Messages to a sandbox's controller. It keeps the latest one which its
/// status can't act on yet, and ignores one which doesn't apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Message {
    /// Start a stopped sandbox. A stopping sandbox starts once it's stopped.
    Start,
    /// Stop a running sandbox, even while commands run. A starting sandbox
    /// stops once it's running.
    Stop,
    /// Delete the sandbox, with its snapshot. A sandbox which isn't stopped
    /// or failed is stopped first.
    Delete,
}

/// Arguments which configure the sandbox [`Providers`] of an agent.
#[derive(Debug, clap::Args)]
pub struct Config {
    /// Kind of the sandbox provider which hosts the instances of starting
    /// sandboxes, such as `docker`. That provider must also be configured.
    /// Without this flag, sandboxes can't be created or started, but
    /// configured providers still serve running instances.
    #[arg(long = "sandbox-provider", env = "SANDBOX_PROVIDER")]
    pub default_provider: Option<String>,
    #[command(flatten)]
    pub docker: Option<docker::Docker>,
    /// A running sandbox which has had no open command for this long is
    /// stopped. Its controller checks once a minute.
    #[arg(
        long = "sandbox-idle-timeout",
        env = "SANDBOX_IDLE_TIMEOUT",
        default_value = "5m",
        value_parser = humantime::parse_duration
    )]
    pub idle_timeout: std::time::Duration,
    /// `gs://` or `file://` URL of the directory which holds the snapshots of
    /// sandboxes. Sandbox controllers require it.
    #[arg(long = "sandbox-snapshots-root", env = "SANDBOX_SNAPSHOTS_ROOT")]
    pub snapshots_root: Option<url::Url>,
    /// Maximum size of a sandbox snapshot, in MiB. It also limits the size of
    /// a sandbox's `/work`. A sandbox which can't be stopped within it fails.
    #[arg(
        long = "sandbox-snapshot-max-mib",
        env = "SANDBOX_SNAPSHOT_MAX_MIB",
        default_value = "4096"
    )]
    pub snapshot_max_mib: u64,
    /// Agent API URL of flowctl in sandboxes, set in each instance's
    /// environment as FLOW_AGENT_URL. Without it, flowctl uses its default.
    #[arg(long = "sandbox-agent-url", env = "SANDBOX_AGENT_URL")]
    pub agent_url: Option<url::Url>,
    /// Dashboard URL of flowctl in sandboxes, set in each instance's
    /// environment as FLOW_DASHBOARD_URL.
    #[arg(long = "sandbox-dashboard-url", env = "SANDBOX_DASHBOARD_URL")]
    pub dashboard_url: Option<url::Url>,
    /// Config encryption URL of flowctl in sandboxes, set in each instance's
    /// environment as FLOW_CONFIG_ENCRYPTION_URL.
    #[arg(
        long = "sandbox-config-encryption-url",
        env = "SANDBOX_CONFIG_ENCRYPTION_URL"
    )]
    pub config_encryption_url: Option<url::Url>,
}

/// The providers which serve sandboxes, keyed by [`Provider::kind`].
/// Each record is served by the provider its `provider` column names, so
/// several providers can serve running instances side by side.
#[derive(Default)]
pub struct Providers {
    by_kind: std::collections::BTreeMap<&'static str, Arc<dyn Provider>>,
    /// Kind of the provider of starting sandboxes. Without one, sandboxes
    /// can't be created or started.
    default_kind: Option<&'static str>,
}

impl Providers {
    pub fn new(
        providers: Vec<Arc<dyn Provider>>,
        default_kind: Option<&str>,
    ) -> anyhow::Result<Self> {
        let mut by_kind = std::collections::BTreeMap::new();
        for provider in providers {
            let kind = provider.kind();
            anyhow::ensure!(
                by_kind.insert(kind, provider).is_none(),
                "sandbox provider {kind:?} is configured more than once"
            );
        }
        let default_kind = default_kind
            .map(|kind| {
                by_kind
                    .get_key_value(kind)
                    .map(|(kind, _)| *kind)
                    .with_context(|| format!("default sandbox provider {kind:?} is not configured"))
            })
            .transpose()?;

        Ok(Self {
            by_kind,
            default_kind,
        })
    }

    /// Returns the configured providers, and the snapshot store if a root
    /// is configured.
    pub fn from_config(config: Config) -> anyhow::Result<(Self, Option<snapshots::Store>)> {
        let Config {
            default_provider,
            docker,
            idle_timeout: _,
            snapshots_root,
            snapshot_max_mib,
            agent_url,
            dashboard_url,
            config_encryption_url,
        } = config;

        // The endpoints by which flowctl in sandboxes calls back to this
        // control plane.
        let env: std::collections::BTreeMap<_, _> = [
            ("FLOW_AGENT_URL", agent_url),
            ("FLOW_DASHBOARD_URL", dashboard_url),
            ("FLOW_CONFIG_ENCRYPTION_URL", config_encryption_url),
        ]
        .into_iter()
        .filter_map(|(name, url)| Some((name.to_string(), url?.to_string())))
        .collect();

        let mut providers: Vec<Arc<dyn Provider>> = Vec::new();

        if let Some(docker) = docker {
            anyhow::ensure!(
                docker.sockets.is_some(),
                "--docker-sandbox-sockets is required by Docker sandboxes"
            );
            providers.push(Arc::new(docker::Docker {
                env,
                work_bytes: snapshot_max_mib << 20,
                ..docker
            }));
        }
        let store = snapshots_root
            .map(|root| snapshots::Store::new(root, snapshot_max_mib << 20))
            .transpose()?;

        Ok((Self::new(providers, default_provider.as_deref())?, store))
    }

    pub fn is_empty(&self) -> bool {
        self.by_kind.is_empty()
    }

    /// The provider of starting sandboxes.
    pub fn default_provider(&self) -> Option<&Arc<dyn Provider>> {
        self.default_kind.map(|kind| &self.by_kind[kind])
    }

    /// The provider of `kind`, which hosts an instance of sandbox `catalog_name`.
    pub fn serving(&self, kind: &str, catalog_name: &str) -> anyhow::Result<&Arc<dyn Provider>> {
        self.by_kind.get(kind).with_context(|| {
            format!(
                "sandbox {catalog_name} is hosted by provider {kind:?}, which is not configured"
            )
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CreateError {
    #[error("Sandboxes are not configured")]
    NotConfigured,
    /// Catalog names are unique across all users.
    #[error("a sandbox named {0:?} already exists")]
    NameTaken(String),
    #[error("invalid catalog name: {0}")]
    InvalidName(String),
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

/// Inserts the record, which reserves `catalog_name`, and creates its
/// controller task, which starts its first instance. Returns the sandbox while
/// it's starting.
pub async fn create(
    providers: &Providers,
    pool: &sqlx::PgPool,
    user_id: uuid::Uuid,
    catalog_name: &str,
) -> Result<Sandbox, CreateError> {
    validator::Validate::validate(&models::Name::new(catalog_name))
        .map_err(|err| CreateError::InvalidName(err.to_string()))?;
    if providers.default_provider().is_none() {
        return Err(CreateError::NotConfigured);
    }
    let mut txn = pool.begin().await.context("starting transaction")?;

    let sandbox = sqlx::query_as!(
        Sandbox,
        r#"
        insert into internal.sandboxes (user_id, catalog_name)
        values ($1, $2)
        returning
            id as "id!: models::Id",
            user_id,
            catalog_name,
            created_at,
            status as "status: Status",
            provider,
            provider_state,
            snapshot_at
        "#,
        user_id,
        catalog_name,
    )
    .fetch_one(&mut *txn)
    .await
    .map_err(|err| match err.as_database_error() {
        Some(db) if db.constraint() == Some("sandboxes_catalog_name_idx") => {
            CreateError::NameTaken(catalog_name.to_string())
        }
        _ => CreateError::Other(anyhow::Error::new(err).context("creating sandbox record")),
    })?;

    // A created task is suspended until it's woken.
    sqlx::query!(
        "select internal.create_task($1, $2, null)",
        sandbox.id as models::Id,
        automations::task_types::SANDBOX_CONTROLLER as automations::TaskType,
    )
    .execute(&mut *txn)
    .await
    .context("creating sandbox controller task")?;

    sqlx::query!(
        "update internal.tasks set wake_at = now() where task_id = $1",
        sandbox.id as models::Id,
    )
    .execute(&mut *txn)
    .await
    .context("waking sandbox controller task")?;

    txn.commit().await.context("committing sandbox creation")?;

    tracing::info!(%sandbox.id, %user_id, "created sandbox");
    Ok(sandbox)
}

/// Sends `message` to the controller of sandbox `id`.
pub async fn send(
    executor: impl sqlx::PgExecutor<'_>,
    id: models::Id,
    message: Message,
) -> anyhow::Result<()> {
    sqlx::query!(
        r#"select internal.send_to_task($1, '0000000000000000'::flowid, $2::json)"#,
        id as models::Id,
        serde_json::to_value(message).expect("a Message serializes") as serde_json::Value,
    )
    .execute(executor)
    .await
    .with_context(|| format!("sending {message:?} to sandbox controller"))?;
    Ok(())
}

/// Fetches sandboxes whose catalog name is one of `names` or starts with one of
/// `prefixes`, newest first. The caller must have authorized access to each of
/// `names` and `prefixes`.
pub async fn fetch(
    pool: &sqlx::PgPool,
    names: &[String],
    prefixes: &[String],
) -> anyhow::Result<Vec<Sandbox>> {
    sqlx::query_as!(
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
        where catalog_name = any($1) or catalog_name ^@ any($2)
        order by created_at desc
        "#,
        names,
        prefixes,
    )
    .fetch_all(pool)
    .await
    .context("fetching sandbox records")
}

/// Fetches the sandbox named `catalog_name`, if the caller of `claims` may use
/// it. A sandbox is usable only by the user who created it.
// TODO: Authorize by prefix, respecting token masks, once a sandbox capability
// exists for using sandboxes.
pub async fn fetch_owned(
    pool: &sqlx::PgPool,
    claims: &crate::ControlClaims,
    catalog_name: &str,
) -> anyhow::Result<Option<Sandbox>> {
    let sandboxes = fetch(pool, &[catalog_name.to_string()], &[]).await?;

    Ok(sandboxes
        .into_iter()
        .find(|sandbox| sandbox.user_id == claims.sub))
}

#[cfg(test)]
mod tests {
    use super::fake::{self, Fake};
    use super::{Message, Providers, Sandbox, snapshots};
    use std::sync::Arc;

    const USER: uuid::Uuid = uuid::Uuid::from_bytes([0x11; 16]);
    const DAY: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);

    async fn setup(pool: &sqlx::PgPool) {
        sqlx::query("insert into auth.users (id, email) values ($1, 'alice@example.test')")
            .bind(USER)
            .execute(pool)
            .await
            .unwrap();
    }

    fn providers(fakes: &[&Arc<Fake>], default_kind: Option<&str>) -> Arc<Providers> {
        let fakes = fakes
            .iter()
            .map(|fake| Arc::clone(fake) as Arc<dyn super::Provider>)
            .collect();
        Arc::new(Providers::new(fakes, default_kind).unwrap())
    }

    async fn run(
        pool: &sqlx::PgPool,
        providers: &Arc<Providers>,
        snapshots: &Arc<snapshots::Store>,
        idle_timeout: std::time::Duration,
    ) -> Vec<String> {
        let controller = super::controller::Controller {
            providers: providers.clone(),
            snapshots: snapshots.clone(),
            idle_timeout,
            probe_window: std::time::Duration::ZERO,
        };
        fake::run_controllers(pool, controller).await
    }

    async fn fetch_one(pool: &sqlx::PgPool, catalog_name: &str) -> Sandbox {
        super::fetch(pool, &[catalog_name.to_string()], &[])
            .await
            .unwrap()
            .pop()
            .unwrap()
    }

    async fn send(pool: &sqlx::PgPool, catalog_name: &str, message: Message) {
        let sandbox = fetch_one(pool, catalog_name).await;
        super::send(pool, sandbox.id, message).await.unwrap();
    }

    /// Opens a command on the instance of a running sandbox, returning its
    /// response stream and the sender of its requests. Its stdin closes when
    /// the sender is dropped.
    async fn open_command(
        providers: &Providers,
        sandbox: &Sandbox,
        command: &str,
    ) -> (
        tonic::Streaming<proto_flow::sandbox::ExecResponse>,
        tokio::sync::mpsc::Sender<proto_flow::sandbox::ExecRequest>,
    ) {
        let provider = providers
            .serving(sandbox.provider.as_ref().unwrap(), &sandbox.catalog_name)
            .unwrap();
        let endpoint = provider
            .endpoint(sandbox.provider_state.as_ref().unwrap())
            .await
            .unwrap();

        let start = proto_flow::sandbox::ExecRequest {
            start: Some(proto_flow::sandbox::exec_request::Start {
                workspace: "ws".to_string(),
                command: command.to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        tx.send(start).await.unwrap();
        let responses = endpoint
            .dial()
            .unwrap()
            .exec(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        (responses, tx)
    }

    /// Records keyed by catalog name, with the controller state and unread
    /// messages of each, the number of controller tasks, and the snapshots
    /// which are stored.
    async fn records(pool: &sqlx::PgPool, snapshots: &tempfile::TempDir) -> serde_json::Value {
        let rows: Vec<(
            String,
            String,
            Option<String>,
            bool,
            bool,
            serde_json::Value,
            serde_json::Value,
        )> = sqlx::query_as(
            "select s.catalog_name, s.status::text, s.provider,
                        s.provider_state is not null, s.snapshot_at is not null,
                        coalesce(t.inner_state, '{}')::jsonb,
                        to_jsonb(coalesce(t.inbox, '{}') || coalesce(t.inbox_next, '{}'))
                 from internal.sandboxes s join internal.tasks t on t.task_id = s.id
                 order by s.catalog_name",
        )
        .fetch_all(pool)
        .await
        .unwrap();
        let tasks: i64 =
            sqlx::query_scalar("select count(*) from internal.tasks where task_type = 14")
                .fetch_one(pool)
                .await
                .unwrap();

        let sandboxes = rows
            .into_iter()
            .map(
                |(catalog_name, status, provider, instance, snapshot, mut state, inbox)| {
                    // Handles and times vary, so only their presence is kept.
                    for key in ["handle", "check_at", "unreachable_since"] {
                        if let Some(value) = state.get_mut(key) {
                            *value = true.into();
                        }
                    }
                    let inbox: Vec<_> = inbox
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|message| message[1].clone())
                        .collect();
                    (
                        catalog_name,
                        serde_json::json!({
                            "status": status,
                            "provider": provider,
                            "instance": instance,
                            "snapshotAt": snapshot,
                            "controller": state,
                            "inbox": inbox,
                        }),
                    )
                },
            )
            .collect::<serde_json::Map<_, _>>();

        let stored = std::fs::read_dir(snapshots.path())
            .map(|entries| entries.count())
            .unwrap_or_default();

        serde_json::json!({"sandboxes": sandboxes, "tasks": tasks, "snapshots": stored})
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn lifecycle(pool: sqlx::PgPool) {
        setup(&pool).await;
        let fake = Arc::new(Fake::new("fake"));
        let providers = providers(&[&fake], Some("fake"));
        let (snapshots, dir) = fake::snapshots();
        let name = "acmeCo/sandbox";
        let mut steps = Vec::new();

        let created = super::create(&providers, &pool, USER, name).await.unwrap();
        steps.push(("created", records(&pool, &dir).await));
        let mut errors = run(&pool, &providers, &snapshots, DAY).await;
        steps.push(("started", records(&pool, &dir).await));

        // A message which doesn't apply to a running sandbox is ignored.
        send(&pool, name, Message::Start).await;
        errors.extend(run(&pool, &providers, &snapshots, DAY).await);
        steps.push(("ignoredWhileRunning", records(&pool, &dir).await));

        // A check of a sandbox which isn't idle for a day leaves it running.
        fake::wake_controllers(&pool).await;
        errors.extend(run(&pool, &providers, &snapshots, DAY).await);
        steps.push(("checked", records(&pool, &dir).await));

        fake.write_work(&fake.only_handle(), "ws/notes", b"first work");
        send(&pool, name, Message::Stop).await;
        errors.extend(run(&pool, &providers, &snapshots, DAY).await);
        steps.push(("stopped", records(&pool, &dir).await));
        let instances_stopped = fake.instances();

        send(&pool, name, Message::Stop).await;
        send(&pool, name, Message::Start).await;
        errors.extend(run(&pool, &providers, &snapshots, DAY).await);
        steps.push(("restarted", records(&pool, &dir).await));
        let instances_restarted = fake.instances();

        // A delete stops a running sandbox, and a later start is ignored.
        send(&pool, name, Message::Delete).await;
        send(&pool, name, Message::Start).await;
        errors.extend(run(&pool, &providers, &snapshots, DAY).await);
        steps.push(("deleted", records(&pool, &dir).await));

        insta::assert_json_snapshot!(serde_json::json!({
            "returned": created.status,
            "steps": serde_json::Map::from_iter(
                steps.into_iter().map(|(step, records)| (step.to_string(), records))
            ),
            "errors": errors,
            "calls": fake.calls(),
            "instancesWhenStopped": instances_stopped,
            "instancesWhenRestarted": instances_restarted,
            "instancesWhenDeleted": fake.instances(),
        }));
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn create_refusals(pool: sqlx::PgPool) {
        setup(&pool).await;
        let fake = Arc::new(Fake::new("fake"));
        let configured = providers(&[&fake], Some("fake"));
        let no_default = providers(&[&fake], None);
        let (_snapshots, dir) = fake::snapshots();

        super::create(&configured, &pool, USER, "acmeCo/sandbox")
            .await
            .unwrap();
        let outcomes = [
            super::create(&configured, &pool, USER, "acmeCo/sandbox").await,
            super::create(&configured, &pool, USER, "acmeCo/bad name").await,
            super::create(&no_default, &pool, USER, "acmeCo/other").await,
        ]
        .map(|outcome| outcome.unwrap_err().to_string());

        insta::assert_json_snapshot!(serde_json::json!({
            "outcomes": outcomes,
            "records": records(&pool, &dir).await,
        }));
    }

    /// A failed start is retried under the same handle, so that the retry
    /// replaces whatever the failed attempt left.
    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn start_failures_are_retried(pool: sqlx::PgPool) {
        setup(&pool).await;
        let fake = Arc::new(Fake::new("fake"));
        let providers = providers(&[&fake], Some("fake"));
        let (snapshots, dir) = fake::snapshots();

        super::create(&providers, &pool, USER, "acmeCo/sandbox")
            .await
            .unwrap();
        // A stop sent while starting waits until the sandbox is running.
        send(&pool, "acmeCo/sandbox", Message::Stop).await;

        fake.inner.lock().unwrap().fail_start = true;
        let start_errors = run(&pool, &providers, &snapshots, DAY).await;
        let after_start_failure = records(&pool, &dir).await;

        fake.inner.lock().unwrap().fail_start = false;
        fake.inner.lock().unwrap().fail_prepare = true;
        fake::expire_heartbeats(&pool).await;
        let prepare_errors = run(&pool, &providers, &snapshots, DAY).await;
        let after_prepare_failure = records(&pool, &dir).await;

        fake.inner.lock().unwrap().fail_prepare = false;
        fake::expire_heartbeats(&pool).await;
        let errors = run(&pool, &providers, &snapshots, DAY).await;

        insta::assert_json_snapshot!(serde_json::json!({
            "errors": [start_errors, prepare_errors, errors],
            "afterStartFailure": after_start_failure,
            "afterPrepareFailure": after_prepare_failure,
            "calls": fake.calls(),
            "records": records(&pool, &dir).await,
        }));
    }

    /// An instance which fails to restore is replaced under the same handle.
    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn restore_failures_replace_the_instance(pool: sqlx::PgPool) {
        setup(&pool).await;
        let fake = Arc::new(Fake::new("fake"));
        let providers = providers(&[&fake], Some("fake"));
        let (snapshots, dir) = fake::snapshots();
        let name = "acmeCo/sandbox";

        let sandbox = fake::create_running(&providers, &snapshots, &pool, USER, name).await;
        fake.write_work(&fake.only_handle(), "ws/notes", b"kept");
        send(&pool, name, Message::Stop).await;
        let mut errors = run(&pool, &providers, &snapshots, DAY).await;

        // The stored snapshot is corrupted, so its restore fails.
        let path = dir.path().join(format!("{}.tar.gz", sandbox.id));
        let stored = std::fs::read(&path).unwrap();
        std::fs::write(&path, b"not a tarball").unwrap();
        send(&pool, name, Message::Start).await;
        errors.extend(run(&pool, &providers, &snapshots, DAY).await);
        let after_failure = records(&pool, &dir).await;

        // Once it's repaired, the replacement instance restores it.
        std::fs::write(&path, stored).unwrap();
        fake::wake_controllers(&pool).await;
        errors.extend(run(&pool, &providers, &snapshots, DAY).await);

        insta::assert_json_snapshot!(serde_json::json!({
            "errors": errors,
            "afterFailure": after_failure,
            "calls": fake.calls(),
            "instances": fake.instances(),
            "records": records(&pool, &dir).await,
        }));
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn lost_work_fails(pool: sqlx::PgPool) {
        setup(&pool).await;
        let fake = Arc::new(Fake::new("fake"));
        let providers = providers(&[&fake], Some("fake"));
        let (snapshots, dir) = fake::snapshots();

        // The snapshot of `missing` is lost while it's stopped.
        let missing =
            fake::create_running(&providers, &snapshots, &pool, USER, "acmeCo/missing").await;
        send(&pool, "acmeCo/missing", Message::Stop).await;
        let mut errors = run(&pool, &providers, &snapshots, DAY).await;
        snapshots.delete(missing.id).await.unwrap();
        send(&pool, "acmeCo/missing", Message::Start).await;
        errors.extend(run(&pool, &providers, &snapshots, DAY).await);

        // The `/work` of `large` is too large to snapshot.
        fake::create_running(&providers, &snapshots, &pool, USER, "acmeCo/large").await;
        let large: Vec<u8> = (0..2 << 20).map(|_| rand::random::<u8>()).collect();
        fake.write_work(&fake.only_handle(), "ws/large", &large);
        send(&pool, "acmeCo/large", Message::Stop).await;
        errors.extend(run(&pool, &providers, &snapshots, DAY).await);

        // The sandbox-init of `restarted` restarts, and is no longer armed.
        fake::create_running(&providers, &snapshots, &pool, USER, "acmeCo/restarted").await;
        fake.restart(&fake.only_handle()).await;
        fake::wake_controllers(&pool).await;
        errors.extend(run(&pool, &providers, &snapshots, DAY).await);

        // The instance of `unreachable` can't be dialed.
        fake::create_running(&providers, &snapshots, &pool, USER, "acmeCo/unreachable").await;
        fake.lose(&fake.only_handle());
        fake::wake_controllers(&pool).await;
        errors.extend(run(&pool, &providers, &snapshots, DAY).await);
        let failed = records(&pool, &dir).await;

        // A failed sandbox can't start, but can be deleted.
        send(&pool, "acmeCo/missing", Message::Start).await;
        send(&pool, "acmeCo/large", Message::Delete).await;
        errors.extend(run(&pool, &providers, &snapshots, DAY).await);

        // Errors name a temporary path, which varies.
        let errors: Vec<_> = errors
            .iter()
            .map(|err| err.split(" /").next().unwrap().to_string())
            .collect();

        insta::assert_json_snapshot!(serde_json::json!({
            "errors": errors,
            "failed": failed,
            "calls": fake.calls(),
            "instances": fake.instances(),
            "records": records(&pool, &dir).await,
        }));
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn idle_sandboxes_stop(pool: sqlx::PgPool) {
        setup(&pool).await;
        let fake = Arc::new(Fake::new("fake"));
        let providers = providers(&[&fake], Some("fake"));
        let (snapshots, dir) = fake::snapshots();

        fake::create_running(&providers, &snapshots, &pool, USER, "acmeCo/idle").await;
        let busy = fake::create_running(&providers, &snapshots, &pool, USER, "acmeCo/busy").await;

        // A command of `busy` is open, so it isn't idle. It exits at stdin EOF.
        let (mut command, stdin) = open_command(&providers, &busy, "echo started; cat").await;
        let started = command.message().await.unwrap().unwrap();
        assert_eq!(&started.stdout[..], b"started\n");

        // Checks of both come due.
        fake::wake_controllers(&pool).await;
        let errors = run(&pool, &providers, &snapshots, std::time::Duration::ZERO).await;
        let after_check = records(&pool, &dir).await;

        // Once the command exits, `busy` is idle at a next check.
        drop(stdin);
        while command.message().await.unwrap().is_some() {}
        fake::wake_controllers(&pool).await;
        let closed_errors = run(&pool, &providers, &snapshots, std::time::Duration::ZERO).await;

        insta::assert_json_snapshot!(serde_json::json!({
            "errors": [errors, closed_errors],
            "afterCheck": after_check,
            "calls": fake.calls(),
            "records": records(&pool, &dir).await,
        }));
    }

    /// A file in place of the store's directory fails each put.
    fn break_store(dir: &tempfile::TempDir) {
        std::fs::remove_dir_all(dir.path()).unwrap();
        std::fs::write(dir.path(), "").unwrap();
    }

    fn repair_store(dir: &tempfile::TempDir) {
        std::fs::remove_file(dir.path()).unwrap();
        std::fs::create_dir(dir.path()).unwrap();
    }

    /// A stop which is cut short after it terminated the instance retries
    /// only the terminate, and the sandbox stops with its stored snapshot.
    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn terminate_failures_are_retried(pool: sqlx::PgPool) {
        setup(&pool).await;
        let fake = Arc::new(Fake::new("fake"));
        let providers = providers(&[&fake], Some("fake"));
        let (snapshots, dir) = fake::snapshots();

        fake::create_running(&providers, &snapshots, &pool, USER, "acmeCo/sandbox").await;
        fake.inner.lock().unwrap().fail_terminate = true;
        send(&pool, "acmeCo/sandbox", Message::Stop).await;
        let terminate_errors = run(&pool, &providers, &snapshots, DAY).await;
        let after_terminate_failure = records(&pool, &dir).await;

        fake.inner.lock().unwrap().fail_terminate = false;
        fake::expire_heartbeats(&pool).await;
        let errors = run(&pool, &providers, &snapshots, DAY).await;

        insta::assert_json_snapshot!(serde_json::json!({
            "errors": [terminate_errors, errors],
            "afterTerminateFailure": after_terminate_failure,
            "calls": fake.calls(),
            "records": records(&pool, &dir).await,
        }));
    }

    /// Controllers without a default provider leave a stopped sandbox stopped.
    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn stopped_sandboxes_need_a_default_provider(pool: sqlx::PgPool) {
        setup(&pool).await;
        let fake = Arc::new(Fake::new("fake"));
        let (snapshots, dir) = fake::snapshots();

        let with_default = providers(&[&fake], Some("fake"));
        fake::create_running(&with_default, &snapshots, &pool, USER, "acmeCo/sandbox").await;
        send(&pool, "acmeCo/sandbox", Message::Stop).await;
        let mut errors = run(&pool, &with_default, &snapshots, DAY).await;

        let without_default = providers(&[&fake], None);
        send(&pool, "acmeCo/sandbox", Message::Start).await;
        errors.extend(run(&pool, &without_default, &snapshots, DAY).await);

        insta::assert_json_snapshot!(serde_json::json!({
            "errors": errors,
            "records": records(&pool, &dir).await,
        }));
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn store_failures(pool: sqlx::PgPool) {
        setup(&pool).await;
        let fake = Arc::new(Fake::new("fake"));
        let providers = providers(&[&fake], Some("fake"));
        let (snapshots, dir) = fake::snapshots();

        // The store fails while `stopped` stops, which fails the poll and
        // leaves it stopping.
        fake::create_running(&providers, &snapshots, &pool, USER, "acmeCo/stopped").await;
        break_store(&dir);
        send(&pool, "acmeCo/stopped", Message::Stop).await;
        let stop_errors = run(&pool, &providers, &snapshots, DAY).await;
        repair_store(&dir);
        let while_stopping = records(&pool, &dir).await;

        // The store fails while `idle` is checked. Its idle snapshot has
        // fenced it, so it becomes stopping.
        fake::create_running(&providers, &snapshots, &pool, USER, "acmeCo/idle").await;
        break_store(&dir);
        fake::wake_controllers(&pool).await;
        let idle_errors = run(&pool, &providers, &snapshots, std::time::Duration::ZERO).await;
        repair_store(&dir);
        let while_idle = records(&pool, &dir).await;

        // Once the store recovers, both stop.
        fake::expire_heartbeats(&pool).await;
        let errors = run(&pool, &providers, &snapshots, DAY).await;

        // Store errors name a temporary path, which varies.
        let trim = |errors: Vec<String>| -> Vec<String> {
            errors
                .iter()
                .map(|err| err.split(" /").next().unwrap().to_string())
                .collect()
        };
        insta::assert_json_snapshot!(serde_json::json!({
            "errors": [trim(stop_errors), trim(idle_errors), errors],
            "whileStopping": while_stopping,
            "whileIdle": while_idle,
            "calls": fake.calls(),
            "records": records(&pool, &dir).await,
        }));
    }

    #[sqlx::test(migrations = "../../supabase/migrations")]
    async fn providers_serve_their_own_records(pool: sqlx::PgPool) {
        setup(&pool).await;
        let alpha = Arc::new(Fake::new("alpha"));
        let beta = Arc::new(Fake::new("beta"));
        let both = providers(&[&alpha, &beta], None);
        let (snapshots, dir) = fake::snapshots();

        fake::create_running(
            &providers(&[&alpha, &beta], Some("alpha")),
            &snapshots,
            &pool,
            USER,
            "acmeCo/first",
        )
        .await;
        fake::create_running(
            &providers(&[&alpha, &beta], Some("beta")),
            &snapshots,
            &pool,
            USER,
            "acmeCo/second",
        )
        .await;
        let created = records(&pool, &dir).await;

        // An instance whose provider isn't configured can't be stopped.
        send(&pool, "acmeCo/first", Message::Stop).await;
        send(&pool, "acmeCo/second", Message::Stop).await;
        let unconfigured = run(&pool, &providers(&[&beta], Some("beta")), &snapshots, DAY).await;
        fake::expire_heartbeats(&pool).await;
        let configured = run(&pool, &both, &snapshots, DAY).await;

        insta::assert_json_snapshot!(serde_json::json!({
            "created": created,
            "errors": [unconfigured, configured],
            "alpha": alpha.calls(),
            "beta": beta.calls(),
            "records": records(&pool, &dir).await,
        }));
    }

    #[test]
    fn controller_steps() {
        use super::Status::*;
        use super::controller::{SnapshotResult, State, next_step};

        let now: chrono::DateTime<chrono::Utc> = "2026-12-03T12:00:00Z".parse().unwrap();
        let at = |minutes: i64| Some(now + chrono::Duration::minutes(minutes));

        let sandbox = |status, instance: bool, snapshot: bool| Sandbox {
            id: models::Id::zero(),
            user_id: uuid::Uuid::nil(),
            catalog_name: "acmeCo/sandbox".to_string(),
            created_at: now,
            status,
            provider: instance.then(|| "fake".to_string()),
            provider_state: instance.then(|| serde_json::json!({})),
            snapshot_at: snapshot.then_some(now),
        };
        let handle = || Some("sbx-1".to_string());

        let cases: Vec<(&str, Sandbox, State, Vec<Message>)> = vec![
            (
                "begin",
                sandbox(Starting, false, true),
                State::default(),
                vec![Message::Stop],
            ),
            (
                "start",
                sandbox(Starting, false, false),
                State {
                    handle: handle(),
                    ..Default::default()
                },
                vec![],
            ),
            (
                "prepare",
                sandbox(Starting, true, false),
                State {
                    handle: handle(),
                    ..Default::default()
                },
                vec![],
            ),
            (
                "restore",
                sandbox(Starting, true, false),
                State {
                    handle: handle(),
                    prepared: true,
                    ..Default::default()
                },
                vec![],
            ),
            (
                "runningWaits",
                sandbox(Running, true, false),
                State {
                    check_at: at(1),
                    ..Default::default()
                },
                vec![Message::Start],
            ),
            (
                "runningChecks",
                sandbox(Running, true, false),
                State {
                    check_at: at(-1),
                    ..Default::default()
                },
                vec![],
            ),
            (
                "runningWithoutCheck",
                sandbox(Running, true, false),
                State::default(),
                vec![],
            ),
            (
                "runningStopped",
                sandbox(Running, true, false),
                State {
                    check_at: at(1),
                    ..Default::default()
                },
                vec![Message::Start, Message::Stop],
            ),
            (
                "stopping",
                sandbox(Stopping, true, false),
                State::default(),
                vec![Message::Start],
            ),
            (
                "stoppingStartWithdrawn",
                sandbox(Stopping, true, false),
                State::default(),
                vec![Message::Start, Message::Stop],
            ),
            (
                "stoppingTerminates",
                sandbox(Stopping, true, false),
                State {
                    snapshot: Some(SnapshotResult::Stored),
                    intent: Some(Message::Start),
                    ..Default::default()
                },
                vec![],
            ),
            (
                "stoppingTerminatesLost",
                sandbox(Stopping, true, false),
                State {
                    snapshot: Some(SnapshotResult::Lost),
                    ..Default::default()
                },
                vec![],
            ),
            (
                "startingStopWithdrawn",
                sandbox(Starting, false, false),
                State {
                    intent: Some(Message::Stop),
                    ..Default::default()
                },
                vec![Message::Start],
            ),
            (
                "runningStopIntended",
                sandbox(Running, true, false),
                State {
                    check_at: at(1),
                    intent: Some(Message::Stop),
                    ..Default::default()
                },
                vec![],
            ),
            (
                "startingDeleteIntended",
                sandbox(Starting, false, false),
                State::default(),
                vec![Message::Stop, Message::Delete, Message::Start],
            ),
            (
                "runningDeleted",
                sandbox(Running, true, false),
                State {
                    check_at: at(1),
                    ..Default::default()
                },
                vec![Message::Delete, Message::Stop],
            ),
            (
                "stoppingDeleteIntended",
                sandbox(Stopping, true, false),
                State {
                    intent: Some(Message::Start),
                    ..Default::default()
                },
                vec![Message::Delete],
            ),
            (
                "stopped",
                sandbox(Stopped, false, true),
                State::default(),
                vec![],
            ),
            (
                "stoppedDeleteIntended",
                sandbox(Stopped, false, true),
                State {
                    intent: Some(Message::Delete),
                    ..Default::default()
                },
                vec![Message::Start],
            ),
            (
                "stoppedStartIntended",
                sandbox(Stopped, false, true),
                State {
                    intent: Some(Message::Start),
                    ..Default::default()
                },
                vec![],
            ),
            (
                "stoppedCannotStart",
                sandbox(Stopped, false, true),
                State::default(),
                vec![Message::Start],
            ),
            (
                "stoppedDeleted",
                sandbox(Stopped, false, true),
                State::default(),
                vec![Message::Stop, Message::Start, Message::Delete],
            ),
            (
                "stoppedStarted",
                sandbox(Stopped, false, true),
                State::default(),
                vec![Message::Stop, Message::Start],
            ),
            (
                "failedStarted",
                sandbox(Failed, false, false),
                State::default(),
                vec![Message::Start],
            ),
            (
                "failedDeleted",
                sandbox(Failed, false, false),
                State::default(),
                vec![Message::Start, Message::Delete],
            ),
        ];

        let steps = cases
            .into_iter()
            .map(|(name, sandbox, mut state, messages)| {
                let mut inbox = messages
                    .into_iter()
                    .map(|message| (models::Id::zero(), Some(message)))
                    .collect();
                let can_start = name != "stoppedCannotStart";
                let step = next_step(&sandbox, &mut state, &mut inbox, now, can_start);
                assert!(inbox.is_empty());
                format!(
                    "{name}: {:?} => {step:?}, intent {:?}",
                    sandbox.status, state.intent
                )
            })
            .collect::<Vec<_>>();

        insta::assert_json_snapshot!(steps);
    }

    #[test]
    fn config_arguments() {
        #[derive(clap::Parser)]
        struct Args {
            #[command(flatten)]
            sandboxes: super::Config,
        }
        let parse = |args: &[&str]| {
            let args = std::iter::once("agent").chain(args.iter().copied());
            // Ambient variables of a developer's environment are ignored.
            let command = <Args as clap::CommandFactory>::command();
            let matches = command
                .mut_args(|arg| arg.env(None::<&str>))
                .try_get_matches_from(args);
            match matches.and_then(|m| <Args as clap::FromArgMatches>::from_arg_matches(&m)) {
                Ok(Args { sandboxes }) => format!(
                    "default {:?}, docker {:?}, idle {:?}, snapshots {:?} max {}MiB, urls {:?}",
                    sandboxes.default_provider,
                    sandboxes
                        .docker
                        .map(|docker| (docker.mounts.len(), docker.sockets)),
                    sandboxes.idle_timeout,
                    sandboxes.snapshots_root.map(|root| root.to_string()),
                    sandboxes.snapshot_max_mib,
                    [
                        sandboxes.agent_url,
                        sandboxes.dashboard_url,
                        sandboxes.config_encryption_url,
                    ]
                    .map(|url| url.map(|url| url.to_string())),
                ),
                Err(err) => err.kind().to_string(),
            }
        };

        insta::assert_json_snapshot!([
            parse(&[]),
            parse(&["--sandbox-provider=docker"]),
            parse(&["--docker-sandbox-mount=/a:/b"]),
            parse(&[
                "--docker-sandbox-mount=/a:/b,/c:/d",
                "--docker-sandbox-sockets=/run/sockets",
                "--sandbox-idle-timeout=10m"
            ]),
            parse(&["--docker-sandbox-mount=/a"]),
            parse(&[
                "--sandbox-snapshots-root=gs://a-bucket/sandboxes/",
                "--sandbox-snapshot-max-mib=10",
            ]),
            parse(&[
                "--sandbox-agent-url=http://localhost:1/",
                "--sandbox-dashboard-url=http://localhost:2/",
                "--sandbox-config-encryption-url=http://localhost:3/",
            ]),
        ]);
    }

    #[test]
    fn providers_configuration() {
        let alpha: Arc<dyn super::Provider> = Arc::new(Fake::new("alpha"));
        let errors = [
            Providers::new(vec![alpha.clone(), alpha.clone()], None),
            Providers::new(vec![alpha], Some("beta")),
        ]
        .map(|result| result.err().unwrap().to_string());

        insta::assert_json_snapshot!(errors, @r#"
        [
          "sandbox provider \"alpha\" is configured more than once",
          "default sandbox provider \"beta\" is not configured"
        ]
        "#);
    }
}
