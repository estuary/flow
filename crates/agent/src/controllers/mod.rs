pub(crate) mod abandon;
pub(crate) mod activation;
pub(crate) mod alerts;
pub(crate) mod capture;
pub(crate) mod catalog_test;
pub(crate) mod collection;
pub(crate) mod config_update;
pub(crate) mod data_movement;
pub(crate) mod dependencies;
pub(crate) mod executor;
pub(crate) mod materialization;
pub(crate) mod periodic;
pub(crate) mod publication_status;
pub(crate) mod republish;

use crate::controlplane::ControlPlane;
use anyhow::Context;
use chrono::{DateTime, Utc};
use itertools::Itertools;
use models::{AnySpec, CatalogType, Id, status::ControllerStatus};
use proto_flow::{AnyBuiltSpec, flow};
use serde::Serialize;
use sqlx::types::Uuid;
use std::fmt::Debug;

pub use executor::{Inbox, LiveSpecControllerExecutor};

fn parse_chrono_duration(s: &str) -> Result<chrono::Duration, String> {
    let std_dur = humantime::parse_duration(s).map_err(|e| e.to_string())?;
    chrono::Duration::from_std(std_dur).map_err(|e| e.to_string())
}

/// Global configuration for controller automations, parsed from CLI
/// arguments / env vars. Fields marked "default" can be overridden
/// per-prefix or per-task via `alert_configs`; all others are global.
#[derive(Clone, Debug, clap::Parser)]
pub struct ControllerConfig {
    /// Failure history used for shard restart backoff. Records are retained
    /// longer when the alert window requires it.
    #[clap(long, env = "SHARD_FAILURE_RETENTION", default_value = "2h")]
    #[arg(value_parser = parse_chrono_duration)]
    pub shard_failure_retention: chrono::Duration,
    /// Default window for counting failures toward a ShardFailed alert.
    /// Overridable via `shardFailed.condition.per` in `alert_configs`.
    #[clap(long, env = "SHARD_FAILURE_ALERT_WINDOW", default_value = "2h")]
    #[arg(value_parser = parse_chrono_duration)]
    pub shard_failure_alert_window: chrono::Duration,
    /// How long shard health must be Ok before resolving a ShardFailed alert.
    #[clap(long, env = "RESOLVE_SHARD_FAILED_ALERT_AFTER", default_value = "2h")]
    #[arg(value_parser = parse_chrono_duration)]
    pub resolve_shard_failed_alert_after: chrono::Duration,
    /// Maximum interval between shard health checks.
    #[clap(long, env = "FLOW_MAX_SHARD_STATUS_INTERVAL", default_value = "2h")]
    #[arg(value_parser = parse_chrono_duration)]
    pub max_shard_status_interval: chrono::Duration,
    /// Default number of recent shard failures required to fire a ShardFailed
    /// alert. Overridable via `shardFailed.condition.failures` in `alert_configs`.
    #[clap(long, env = "ALERT_AFTER_SHARD_FAILURES", default_value = "3")]
    pub alert_after_shard_failures: u32,
    /// Default duration that ShardFailed must be continuously firing before
    /// the task is considered chronically failing. Overridable via
    /// `taskChronicallyFailing.condition.failingFor` in `alert_configs`.
    #[clap(long, env = "CHRONICALLY_FAILING_THRESHOLD", default_value = "30d")]
    #[arg(value_parser = parse_chrono_duration)]
    pub chronically_failing_threshold: chrono::Duration,
    /// Grace period after firing the chronically-failing warning before
    /// auto-disabling.
    #[clap(long, env = "CHRONICALLY_FAILING_DISABLE_AFTER", default_value = "7d")]
    #[arg(value_parser = parse_chrono_duration)]
    pub chronically_failing_disable_after: chrono::Duration,
    /// Default duration a task must have no data movement before we consider
    /// it idle. Overridable via `taskIdle.condition.idleFor` in `alert_configs`.
    #[clap(long, env = "ABANDON_IDLE_THRESHOLD", default_value = "30d")]
    #[arg(value_parser = parse_chrono_duration)]
    pub abandon_idle_threshold: chrono::Duration,
    /// A user publication within this timeframe prevents abandonment alerts
    /// from firing and tasks from being disabled.
    #[clap(long, env = "ABANDON_USER_PUB_RECENCY", default_value = "14d")]
    #[arg(value_parser = parse_chrono_duration)]
    pub abandon_user_pub_recency: chrono::Duration,
    /// Grace period after firing the idle warning before auto-disabling.
    #[clap(long, env = "ABANDON_IDLE_DISABLE_AFTER", default_value = "7d")]
    #[arg(value_parser = parse_chrono_duration)]
    pub abandon_idle_disable_after: chrono::Duration,
    /// Minimum interval between abandonment evaluations for a given task.
    #[clap(long, env = "ABANDON_CHECK_INTERVAL", default_value = "24h")]
    #[arg(value_parser = parse_chrono_duration)]
    pub abandon_check_interval: chrono::Duration,
}

impl Default for ControllerConfig {
    fn default() -> Self {
        // Parse with an empty arg list so every field gets its clap
        // `default_value`, keeping defaults defined in exactly one place.
        use clap::Parser;
        Self::parse_from(std::iter::empty::<&str>())
    }
}

impl ControllerConfig {
    /// Builds a `models::AlertConfig` populated with the global defaults from
    /// this config. Used as the lowest-priority layer when resolving effective
    /// alert configs via the GraphQL API.
    ///
    /// `dataMovementStalled` is omitted because its threshold is inherently
    /// per-task (different tasks have different expected data frequencies)
    /// and there is no sensible global default.
    /// `billingThresholdExceeded` is omitted because it's off until a tenant
    /// sets an amount.
    pub fn alert_config_defaults(&self) -> models::AlertConfig {
        models::AlertConfig {
            billing_threshold_exceeded: None,
            data_movement_stalled: None,
            shard_failed: Some(models::ShardFailedConfig {
                enabled: Some(true),
                condition: Some(models::ShardFailedCondition {
                    failures: Some(self.alert_after_shard_failures),
                    per: Some(self.shard_failure_alert_window.to_std().unwrap_or_default()),
                }),
            }),
            task_chronically_failing: Some(models::TaskChronicallyFailingConfig {
                enabled: Some(true),
                auto_disable: Some(false),
                condition: Some(models::TaskChronicallyFailingCondition {
                    failing_for: Some(
                        self.chronically_failing_threshold
                            .to_std()
                            .unwrap_or_default(),
                    ),
                }),
            }),
            task_idle: Some(models::TaskIdleConfig {
                enabled: Some(true),
                auto_disable: Some(false),
                condition: Some(models::TaskIdleCondition {
                    idle_for: Some(self.abandon_idle_threshold.to_std().unwrap_or_default()),
                }),
            }),
        }
    }
}

/// Runtime alert policy consumed by controller evaluators.
///
/// `models::AlertConfig` is intentionally sparse because it represents JSON
/// patch layers from `alert_configs`. This type is intentionally dense because
/// it represents the policy after defaults and overrides have been resolved.
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedAlertConfig {
    pub shard_failed: ResolvedShardFailedConfig,
    pub task_chronically_failing: ResolvedTaskChronicallyFailingConfig,
    pub task_idle: ResolvedTaskIdleConfig,
    pub data_movement_stalled: ResolvedDataMovementStalledConfig,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedShardFailedConfig {
    /// Window over which failures count toward the alert.
    pub window: chrono::Duration,
    pub alert: ResolvedShardFailedAlert,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ResolvedShardFailedAlert {
    Disabled,
    Enabled { failures: u32 },
}

#[derive(Debug, Clone, PartialEq)]
pub enum ResolvedTaskChronicallyFailingConfig {
    Disabled,
    Enabled {
        failing_for: chrono::Duration,
        auto_disable: bool,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum ResolvedTaskIdleConfig {
    Disabled,
    Enabled {
        idle_for: chrono::Duration,
        auto_disable: bool,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum ResolvedDataMovementStalledConfig {
    Disabled,
    Configured {
        stalled_for: chrono::Duration,
    },
    /// No `dataMovementStalled` config exists anywhere in the alert_configs
    /// hierarchy. The evaluator falls back to a per-task
    /// `alert_data_processing.evaluation_interval` row if one exists;
    /// otherwise the alert is inactive. This is a deferred-resolution
    /// sentinel: the threshold is not yet known at the type level, so the
    /// evaluator must still hit the DB. Compatibility behavior, retired
    /// once the migration off `alert_data_processing` is complete.
    LegacyFallback,
}

impl ResolvedAlertConfig {
    /// Convert a merged `models::AlertConfig` into evaluator-ready policy.
    ///
    /// This is the single place where the "defaults have been applied" invariant
    /// is checked. The exhaustive destructuring below is deliberate: adding a
    /// new model field should force an explicit decision about whether and how
    /// that field participates in runtime alert evaluation.
    pub fn from_effective(config: models::AlertConfig) -> anyhow::Result<Self> {
        let models::AlertConfig {
            // Tenant controllers evaluate this from the tenant's own prefix.
            billing_threshold_exceeded: _,
            data_movement_stalled,
            shard_failed,
            task_chronically_failing,
            task_idle,
        } = config;

        Ok(Self {
            shard_failed: resolve_shard_failed(shard_failed)?,
            task_chronically_failing: resolve_task_chronically_failing(task_chronically_failing)?,
            task_idle: resolve_task_idle(task_idle)?,
            data_movement_stalled: resolve_data_movement_stalled(data_movement_stalled)?,
        })
    }
}

fn resolve_shard_failed(
    config: Option<models::ShardFailedConfig>,
) -> anyhow::Result<ResolvedShardFailedConfig> {
    let config = required(config, "shardFailed")?;
    let models::ShardFailedConfig { enabled, condition } = config;
    let condition = required(condition, "shardFailed.condition")?;
    let models::ShardFailedCondition { failures, per } = condition;

    let alert = if required(enabled, "shardFailed.enabled")? {
        ResolvedShardFailedAlert::Enabled {
            failures: required(failures, "shardFailed.condition.failures")?,
        }
    } else {
        ResolvedShardFailedAlert::Disabled
    };

    Ok(ResolvedShardFailedConfig {
        window: required_duration(per, "shardFailed.condition.per")?,
        alert,
    })
}

fn resolve_task_chronically_failing(
    config: Option<models::TaskChronicallyFailingConfig>,
) -> anyhow::Result<ResolvedTaskChronicallyFailingConfig> {
    let config = required(config, "taskChronicallyFailing")?;
    let models::TaskChronicallyFailingConfig {
        enabled,
        auto_disable,
        condition,
    } = config;

    if !required(enabled, "taskChronicallyFailing.enabled")? {
        return Ok(ResolvedTaskChronicallyFailingConfig::Disabled);
    }

    let condition = required(condition, "taskChronicallyFailing.condition")?;
    let models::TaskChronicallyFailingCondition { failing_for } = condition;

    Ok(ResolvedTaskChronicallyFailingConfig::Enabled {
        failing_for: required_duration(failing_for, "taskChronicallyFailing.condition.failingFor")?,
        auto_disable: required(auto_disable, "taskChronicallyFailing.autoDisable")?,
    })
}

fn resolve_task_idle(
    config: Option<models::TaskIdleConfig>,
) -> anyhow::Result<ResolvedTaskIdleConfig> {
    let config = required(config, "taskIdle")?;
    let models::TaskIdleConfig {
        enabled,
        auto_disable,
        condition,
    } = config;

    if !required(enabled, "taskIdle.enabled")? {
        return Ok(ResolvedTaskIdleConfig::Disabled);
    }

    let condition = required(condition, "taskIdle.condition")?;
    let models::TaskIdleCondition { idle_for } = condition;

    Ok(ResolvedTaskIdleConfig::Enabled {
        idle_for: required_duration(idle_for, "taskIdle.condition.idleFor")?,
        auto_disable: required(auto_disable, "taskIdle.autoDisable")?,
    })
}

fn resolve_data_movement_stalled(
    config: Option<models::DataMovementStalledConfig>,
) -> anyhow::Result<ResolvedDataMovementStalledConfig> {
    let Some(config) = config else {
        return Ok(ResolvedDataMovementStalledConfig::LegacyFallback);
    };

    let models::DataMovementStalledConfig { enabled, condition } = config;
    if enabled == Some(false) {
        return Ok(ResolvedDataMovementStalledConfig::Disabled);
    }

    Ok(match condition {
        Some(models::DataMovementStalledCondition { stalled_for }) => {
            ResolvedDataMovementStalledConfig::Configured {
                stalled_for: chrono_duration(
                    stalled_for,
                    "dataMovementStalled.condition.stalledFor",
                )?,
            }
        }
        None => ResolvedDataMovementStalledConfig::LegacyFallback,
    })
}

fn required<T>(value: Option<T>, path: &'static str) -> anyhow::Result<T> {
    value.ok_or_else(|| anyhow::anyhow!("missing resolved alert config field {path}"))
}

fn required_duration(
    value: Option<std::time::Duration>,
    path: &'static str,
) -> anyhow::Result<chrono::Duration> {
    let value = required(value, path)?;
    chrono_duration(value, path)
}

fn chrono_duration(
    value: std::time::Duration,
    path: &'static str,
) -> anyhow::Result<chrono::Duration> {
    chrono::Duration::from_std(value)
        .with_context(|| format!("resolved alert config field {path} is out of range"))
}

/// This version is used to determine if the controller state is compatible with the current
/// code. Any controller state having a higher version than this will be ignored.
pub const CONTROLLER_VERSION: i32 = 2;

/// Represents the state of a specific controller and catalog_name.
#[derive(Clone, Debug)]
pub struct ControllerState {
    pub live_spec_id: Id,
    pub catalog_name: String,
    /// The live spec corresponding to this controller, which will be `None` if
    /// the spec has been deleted.
    pub live_spec: Option<AnySpec>,
    /// The built spec that goes along with the live spec, which will be `None`
    /// if the spec has been deleted.
    pub built_spec: Option<AnyBuiltSpec>,
    /// The last update time of the controller.
    pub controller_updated_at: DateTime<Utc>,
    /// The last update time of the live spec.
    pub live_spec_updated_at: DateTime<Utc>,
    /// The creation time of the live spec
    pub created_at: DateTime<Utc>,
    /// The number of consecutive failures from previous controller runs. This
    /// gets reset to 0 after any successful controller run.
    pub failures: i32,
    /// The error output from the most recent controller run, or `None` if the
    /// most recent run was successful. If `error` is `Some`, then `failures`
    /// will be > 0.
    pub error: Option<String>,
    /// The `last_pub_id` of the corresponding `live_specs` row.
    pub last_pub_id: Id,
    /// The `last_build_id` of the corresponding `live_specs` row.
    pub last_build_id: Id,
    /// The logs token that's used for all operations of this controller. Every
    /// run of a given controller uses the same `logs_token` so that you can
    /// see all the logs in one place.
    pub logs_token: Uuid,
    /// The version of this controller's `current_status`, which will always be
    /// less than or equal to `CONTROLLER_VERSION`.
    pub controller_version: i32,
    /// The current `status` of the controller, which represents the before
    /// state during an update. This is just informational.
    pub current_status: ControllerStatus,
    /// ID of the data plane in which this specification lives. May be zero for tests.
    pub data_plane_id: Id,
    /// Name of the data plane in which this specification lives. May be `None` for tests.
    pub data_plane_name: Option<String>,
    /// The `dependency_hash` of the `live_specs` row, used to determine whether any
    /// dependencies have had their models changed.
    pub live_dependency_hash: Option<String>,
}

/// Returns a struct with all of the initial state that's needed to run a
/// controller.
pub async fn fetch_controller_state(
    controller_task_id: Id,
    db: impl sqlx::PgExecutor<'static>,
) -> anyhow::Result<Option<ControllerState>> {
    let maybe_job = control_plane_api::controllers::fetch_controller_job(controller_task_id, db)
        .await
        .context("fetching controller job")?;

    let Some(job) = maybe_job else {
        return Ok(None);
    };
    let state = ControllerState::parse_db_row(&job)?;
    Ok(Some(state))
}

impl ControllerState {
    pub fn parse_db_row(
        job: &control_plane_api::controllers::ControllerJob,
    ) -> anyhow::Result<ControllerState> {
        let status: ControllerStatus = if job.controller_version == 0 {
            ControllerStatus::Uninitialized
        } else {
            serde_json::from_str(job.status.get()).context("deserializing controller status")?
        };

        // Spec_type may be null for specs last published by a previous version.
        // We now leave the spec_type in place when soft-deleting live_specs.
        let maybe_type = job.spec_type.map(Into::<CatalogType>::into);
        let (live_spec, built_spec) = if let Some(catalog_type) = maybe_type {
            let live_spec = if let Some(live_json) = &job.live_spec {
                let spec = AnySpec::deserialize(catalog_type, live_json.get())
                    .context("deserializing live spec")?;
                Some(spec)
            } else {
                None
            };

            let built_spec = if let Some(built_json) = &job.built_spec {
                let s = match catalog_type {
                    CatalogType::Capture => {
                        AnyBuiltSpec::Capture(serde_json::from_str::<flow::CaptureSpec>(
                            built_json.get(),
                        )?)
                    }
                    CatalogType::Collection => {
                        AnyBuiltSpec::Collection(serde_json::from_str::<flow::CollectionSpec>(
                            built_json.get(),
                        )?)
                    }
                    CatalogType::Materialization => {
                        AnyBuiltSpec::Materialization(serde_json::from_str::<
                            flow::MaterializationSpec,
                        >(built_json.get())?)
                    }
                    CatalogType::Test => AnyBuiltSpec::Test(
                        serde_json::from_str::<flow::TestSpec>(built_json.get())?,
                    ),
                };
                Some(s)
            } else {
                None
            };
            if live_spec.is_some() != built_spec.is_some() {
                anyhow::bail!(
                    "expected live and built specs to both be Some or None, got live: {}, built: {}",
                    live_spec.is_some(),
                    built_spec.is_some()
                );
            }

            (live_spec, built_spec)
        } else {
            (None, None)
        };

        let controller_state = ControllerState {
            live_spec_id: job.live_spec_id,
            controller_updated_at: job.controller_updated_at,
            live_spec_updated_at: job.live_spec_updated_at,
            created_at: job.created_at,
            live_spec,
            built_spec,
            failures: job.failures,
            catalog_name: job.catalog_name.clone(),
            error: job.error.clone(),
            last_pub_id: job.last_pub_id.into(),
            last_build_id: job.last_build_id.into(),
            logs_token: job.logs_token,
            controller_version: job.controller_version,
            current_status: status,
            data_plane_id: job.data_plane_id.into(),
            data_plane_name: job.data_plane_name.clone(),
            live_dependency_hash: job.live_dependency_hash.clone(),
        };
        Ok(controller_state)
    }
}

/// Returns an `Err` result with a backoff message, and a next retry set to the given `next_attempt`.
fn backoff_err<T>(next_attempt: NextRun, action: &str, fail_count: u32) -> anyhow::Result<T> {
    let plural = if fail_count > 1 { "s" } else { "" };
    anyhow::Result::<T>::Err(anyhow::anyhow!(
        "backing off {action} after {fail_count} failure{plural}"
    ))
    .with_retry(next_attempt)
    .map_err(Into::into)
}

/// A wrapper around an `anyhow::Error` that also contains retry information.
/// Allows marking an error as non-retryable by setting `retry` to `None`.
#[derive(Debug)]
pub struct RetryableError {
    pub inner: anyhow::Error,
    pub retry: Option<NextRun>,
    /// If true, then this error represents a backoff, meaning that something
    /// had previously failed, and at this point we just need to wait before we
    /// can try again.
    pub is_backoff: bool,
}

impl std::fmt::Display for RetryableError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let maybe_retry = if self.retry.is_some() {
            "(will retry)"
        } else {
            "(terminal error)"
        };
        write!(f, "{} {}", self.inner, maybe_retry)
    }
}

impl std::error::Error for RetryableError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.inner.source()
    }
}

/// A trait to help controllers specify retry behavior for different errors.
/// Allows calling `my_result.with_retry(next_run)?` in order to consider an
/// error retriable.
trait ControllerErrorExt {
    type Success;

    fn with_maybe_retry(
        self,
        maybe_retry: Option<NextRun>,
    ) -> Result<Self::Success, RetryableError>;

    fn with_retry(self, after: NextRun) -> Result<Self::Success, RetryableError>
    where
        Self: Sized,
    {
        self.with_maybe_retry(Some(after))
    }
}

impl<T> ControllerErrorExt for Result<T, anyhow::Error> {
    type Success = T;
    fn with_maybe_retry(self, after: Option<NextRun>) -> Result<T, RetryableError> {
        self.map_err(|e| match e.downcast::<RetryableError>() {
            Ok(mut retryable) => {
                retryable.retry = after;
                retryable
            }
            Err(other) => RetryableError {
                inner: other.into(),
                retry: after,
                is_backoff: false,
            },
        })
    }
}

impl<T> ControllerErrorExt for Result<T, RetryableError> {
    type Success = T;
    fn with_maybe_retry(self, after: Option<NextRun>) -> Result<T, RetryableError> {
        self.map_err(|mut e| {
            e.retry = after;
            e
        })
    }
}

/// Represents a desired future run of the controller.
/// This is represented as a simple duration and jitter in order to make
/// testing easier, and to keep controller implementations simple.
#[derive(Debug, Serialize, Clone, Copy, PartialEq, Eq)]
pub struct NextRun {
    pub after_seconds: u32,
    pub jitter_percent: u16,
}

impl std::cmp::PartialOrd for NextRun {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl std::cmp::Ord for NextRun {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.after_seconds
            .cmp(&other.after_seconds)
            .then(self.jitter_percent.cmp(&other.jitter_percent))
    }
}

impl NextRun {
    const DEFAULT_JITTER: u16 = 20;

    pub fn immediately() -> NextRun {
        NextRun {
            after_seconds: 0,
            jitter_percent: 0,
        }
    }

    pub fn is_immediately(&self) -> bool {
        self.after_seconds == 0
    }

    pub fn after_minutes(minutes: u32) -> NextRun {
        NextRun {
            after_seconds: minutes * 60,
            jitter_percent: NextRun::DEFAULT_JITTER,
        }
    }

    pub fn from_duration(dur: chrono::Duration) -> NextRun {
        let after_seconds =
            u32::try_from(dur.num_seconds()).expect("invalid duration for NextRun::from_duration");
        NextRun {
            after_seconds,
            jitter_percent: NextRun::DEFAULT_JITTER,
        }
    }

    pub fn with_jitter_percent(self, jitter_percent: u16) -> Self {
        NextRun {
            after_seconds: self.after_seconds,
            jitter_percent,
        }
    }

    pub fn after(approx_when: DateTime<Utc>) -> NextRun {
        let now = Utc::now();
        let delta = approx_when - now;
        // _Teeechnically_ this could be negative, but we'll just treat that as "run now"
        let after_seconds = delta.max(chrono::TimeDelta::zero()).num_seconds() as u32;
        NextRun {
            after_seconds,
            jitter_percent: NextRun::DEFAULT_JITTER,
        }
    }

    pub fn compute_duration(&self) -> std::time::Duration {
        use rand::Rng;

        let mut dur = std::time::Duration::from_secs(self.after_seconds as u64);
        if self.jitter_percent > 0 && self.after_seconds > 0 {
            let delta_millis = self.after_seconds * 1000;
            let jitter_mul = self.jitter_percent as f64 / 100.0;
            let jitter_max = (delta_millis as f64 * jitter_mul) as u64;
            let jitter_add = rand::rng().random_range(0..jitter_max);
            dur = dur + std::time::Duration::from_millis(jitter_add);
        }
        dur
    }

    pub fn at_least(mut self, min_duration: chrono::Duration) -> NextRun {
        self.after_seconds = self
            .after_seconds
            .max(min_duration.num_seconds().max(0) as u32);
        self
    }

    pub fn earliest(runs: impl IntoIterator<Item = Option<NextRun>>) -> Option<NextRun> {
        let mut min = None;
        for run in runs {
            match (min, run) {
                (Some(m), Some(r)) if r < m => min = run,
                (None, _) => min = run,
                _ => { /* pass */ }
            }
        }
        min
    }
}

fn fallback_backoff_next_run(failures: i32) -> NextRun {
    let minutes = match failures.max(1).min(8) as u32 {
        1 => 1,
        2 => 10,
        more => more * 45,
    };
    NextRun::after_minutes(minutes).with_jitter_percent(50)
}

pub fn backoff_publication_failure(prev_failures: u32, minimum: chrono::Duration) -> NextRun {
    let mins = if prev_failures < 3 {
        // A minute per failure, for the first two failures
        prev_failures.max(1)
    } else {
        // Back off steeply to 30 minutes per failure, to a max of 5 hours
        // between attempts. A publication that's failed twice in a row is
        // unlikely to work on subsequent attempts.
        (prev_failures * 30).min(300)
    };
    NextRun::after_minutes(mins as u32).at_least(minimum)
}

/// Reduces a collection of results into a single result, setting the next run
/// time to the smallest value among all the results, regardless of whether the
/// result is an error or not.
pub fn coalesce_results(
    prev_failures: i32,
    results: impl IntoIterator<Item = anyhow::Result<Option<NextRun>>>,
) -> anyhow::Result<Option<NextRun>> {
    let mut min = None;
    let mut errs = Vec::new();
    let mut is_backoff = true;
    for result in results {
        match result {
            Ok(nr) => {
                min = NextRun::earliest([min, nr]);
            }
            Err(e) => match e.downcast::<RetryableError>() {
                Ok(rt) => {
                    min = NextRun::earliest([min, rt.retry]);
                    errs.push(rt.inner);
                    is_backoff &= rt.is_backoff;
                }
                Err(reg_err) => {
                    errs.push(reg_err);
                    min = NextRun::earliest([
                        min,
                        Some(fallback_backoff_next_run(prev_failures + 1)),
                    ]);
                    is_backoff = false;
                }
            },
        }
    }

    // If the controller returned an error and also a desire for an immediate next run,
    // then warn and override the next run to be a few seconds in the future. This is to
    // guard against controllers erroring in a tight loop, which has happened recently.
    // Log at info level because this is not necessarily indicative of any problems,
    // but it definitely _would_ indicate a problem if we see this log consistently
    // repeating for the same spec.
    if !errs.is_empty() && min.as_ref().is_some_and(|n| n.after_seconds == 0) {
        tracing::info!("controller returned error and NextRun::immediately, overriding backoff");
        min = Some(NextRun {
            after_seconds: 3,
            jitter_percent: 50,
        });
    }

    let res = if errs.is_empty() {
        Ok(min)
    } else if let Some(next) = min
        && is_backoff
    {
        Err(anyhow::Error::from(
            publication_status::publication_cooldown_error(next),
        ))
    } else if errs.len() > 1 {
        Err(anyhow::anyhow!(
            "{} errors:\n- {}",
            errs.len(),
            errs.iter().join("\n- ")
        ))
    } else {
        Err(errs.into_iter().next().unwrap())
    };

    let maybe_next = res.with_maybe_retry(min)?;
    Ok(maybe_next)
}

/// Looks for a failed publication in the history that has a detail message
/// prefixed by the given string, and returns the time of the last attempt, and
/// the total number of failures. This allows the backoff to reset whenever a new version of a
/// dependency is published. Otherwise, you might be waiting a long time after
/// publishing a dependency version that allows this spec to publish
/// successfully.
fn last_pub_failed(
    pub_status: &models::status::publications::PublicationStatus,
    filter_detail_prefix: &str,
) -> Option<(DateTime<Utc>, u32)> {
    pub_status
        .history
        .iter()
        // ignore any history entries that succeeded, OR that came before
        // the last successful publication.
        .take_while(|e| !e.is_success())
        .filter(|e| {
            e.detail
                .as_deref()
                .is_some_and(|d| d.starts_with(filter_detail_prefix))
        })
        // Technically, `completed` should always be Some, except for maybe certain
        // very old/stale controllers. Can probably change this to an `unwrap` soon.
        .flat_map(|e| e.completed.map(|last_attempt| (last_attempt, e.count)))
        .next()
}

/// Returns a backoff after failing to activate or delete shards/journals in the
/// data-plane. Failures to do so should be re-tried indefinitely.
fn backoff_data_plane_activate(prev_failures: i32) -> NextRun {
    let after_minutes = if prev_failures < 3 {
        prev_failures.max(1) as u32
    } else {
        prev_failures as u32 * 15
    };
    NextRun::after_minutes(after_minutes)
}

/// The main logic of a controller run is performed as an update of the status.
async fn controller_update<C: ControlPlane>(
    status: &mut ControllerStatus,
    state: &ControllerState,
    events: &Inbox,
    control_plane: &C,
    alert_events: &mut models::status::Alerts,
) -> anyhow::Result<Option<NextRun>> {
    let Some(live_spec) = &state.live_spec else {
        // There's no need to delete tests and nothing depends on them.
        if let Some(catalog_type) = status.catalog_type().filter(|ct| *ct != CatalogType::Test) {
            // The live spec has been deleted. Delete the data plane
            // resources, and then notify dependent controllers, to make
            // sure that they can respond. The controller job row will be
            // deleted automatically after we return.
            crate::timeout(
                std::time::Duration::from_secs(60),
                control_plane.data_plane_delete(
                    state.catalog_name.clone(),
                    catalog_type,
                    state.data_plane_id,
                ),
                || "Timeout while deleting from data-plane",
            )
            .await
            .context("failed to delete from data-plane")
            .with_retry(backoff_data_plane_activate(state.failures))?;

            control_plane
                .notify_dependents(state.live_spec_id)
                .await
                .expect("failed to update dependents");
            tracing::info!("deleted data-plane resources for deleted live spec");
        } else {
            tracing::info!("skipping data-plane deletion because there is no spec_type");
        }
        return Ok(None);
    };

    if let AnySpec::Materialization(m) = live_spec {
        materialization::update_auto_disabled_bindings(
            status.as_materialization_mut()?,
            events,
            m,
            control_plane.current_time(),
            alert_events,
        );
    }

    let alert_cfg = control_plane
        .resolved_alert_config(state.catalog_name.clone())
        .await
        .context("resolving alert config")?;
    let alert_cfg = &alert_cfg;

    let next_run = match live_spec {
        AnySpec::Capture(c) => {
            let capture_status = status.as_capture_mut()?;
            capture::update(
                capture_status,
                state,
                events,
                control_plane,
                c,
                alert_cfg,
                alert_events,
            )
            .await?
        }
        AnySpec::Collection(c) => {
            let collection_status = status.as_collection_mut()?;
            collection::update(
                collection_status,
                state,
                events,
                control_plane,
                c,
                alert_cfg,
                alert_events,
            )
            .await?
        }
        AnySpec::Materialization(m) => {
            let materialization_status = status.as_materialization_mut()?;

            materialization::update(
                materialization_status,
                state,
                events,
                control_plane,
                m,
                alert_cfg,
                alert_events,
            )
            .await?
        }
        AnySpec::Test(t) => {
            let test_status = status.as_test_mut()?;
            catalog_test::update(test_status, state, events, control_plane, t).await?
        }
    };

    tracing::info!(?next_run, "finished controller update");
    Ok(next_run)
}

#[cfg(test)]
mod test {
    use models::status::publications::PUBLICATION_COOLDOWN_ERROR;

    use super::*;

    #[test]
    fn test_next_run() {
        // Test with zero, to make sure that it doesn't panic.
        let next = NextRun::after_minutes(0)
            .with_jitter_percent(20)
            .compute_duration();
        assert!(next.is_zero());

        let next = NextRun::after(Utc::now());
        assert_eq!(0, next.after_seconds);
        assert!(next.with_jitter_percent(0).compute_duration().is_zero());

        let millis = NextRun::after_minutes(1)
            .with_jitter_percent(20)
            .compute_duration()
            .as_millis();
        assert!(millis >= 60000, "duration too small, got: {millis}ms");
        assert!(millis <= 72000, "duration too big, got: {millis}ms");
    }

    #[test]
    fn test_coalesce_results() {
        // All Ok with a retry
        let res = coalesce_results(
            0,
            [
                Ok(None),
                Ok(Some(NextRun::after_minutes(1))),
                Ok(Some(NextRun::after_minutes(55))),
            ],
        );
        assert_eq!(
            60,
            res.expect("should be Ok")
                .expect("should be Some")
                .after_seconds
        );

        // Multiple errors, with retry set from an Ok result
        let res = coalesce_results(
            999,
            [
                Ok(None),
                Err(RetryableError {
                    inner: anyhow::anyhow!("first error"),
                    retry: None,
                    is_backoff: false,
                }
                .into()),
                Ok(Some(NextRun::after_minutes(1))),
                Err(RetryableError {
                    inner: anyhow::anyhow!("second error"),
                    retry: Some(NextRun::after_minutes(5)),
                    is_backoff: false,
                }
                .into()),
            ],
        );
        let err = res.unwrap_err().downcast::<RetryableError>().unwrap();
        assert_eq!(60, err.retry.unwrap().after_seconds);
        assert_eq!(
            "2 errors:\n- first error\n- second error (will retry)",
            &err.to_string()
        );
        assert!(!err.is_backoff);

        // No next run
        let res = coalesce_results(
            0,
            [
                Ok(None),
                Err(RetryableError {
                    inner: anyhow::anyhow!("an error"),
                    retry: None,
                    is_backoff: false,
                }
                .into()),
            ],
        );
        let err = res.unwrap_err().downcast::<RetryableError>().unwrap();
        assert!(err.retry.is_none());
        assert!(!err.is_backoff);

        // Multiple errors, with retry set from an Err result
        let res = coalesce_results(
            0,
            [
                Ok(None),
                Err(RetryableError {
                    inner: anyhow::anyhow!("first error"),
                    retry: None,
                    is_backoff: false,
                }
                .into()),
                Ok(Some(NextRun::after_minutes(55))),
                Err(RetryableError {
                    inner: anyhow::anyhow!("second error"),
                    retry: Some(NextRun::after_minutes(5)),
                    is_backoff: true,
                }
                .into()),
            ],
        );
        let err = res.unwrap_err().downcast::<RetryableError>().unwrap();
        assert_eq!(300, err.retry.unwrap().after_seconds);
        assert_eq!(
            "2 errors:\n- first error\n- second error (will retry)",
            &err.to_string()
        );
        assert!(!err.is_backoff);

        // Single error with default retry
        let res = coalesce_results(
            1,
            [
                Ok(Some(NextRun::after_minutes(999))),
                Err(anyhow::anyhow!("just a plain old test error")),
            ],
        );
        let err = res.unwrap_err().downcast::<RetryableError>().unwrap();
        assert_eq!(600, err.retry.unwrap().after_seconds);
        assert!(!err.is_backoff);

        // Multiple errors, with default retry
        let res = coalesce_results(
            0,
            [
                Ok(None),
                Err(anyhow::anyhow!("not a retryable error")),
                Ok(Some(NextRun::after_minutes(999))),
                Err(RetryableError {
                    inner: anyhow::anyhow!("second error"),
                    retry: Some(NextRun::after_minutes(888)),
                    is_backoff: true,
                }
                .into()),
            ],
        );
        let err = res.unwrap_err().downcast::<RetryableError>().unwrap();
        assert_eq!(60, err.retry.unwrap().after_seconds);
        assert_eq!(
            "2 errors:\n- not a retryable error\n- second error (will retry)",
            &err.to_string()
        );
        assert!(!err.is_backoff);

        let res = coalesce_results(
            0,
            [
                Err(anyhow::Error::from(
                    publication_status::publication_cooldown_error(NextRun::after_minutes(5)),
                )),
                Err(anyhow::Error::from(
                    publication_status::publication_cooldown_error(NextRun::after_minutes(4)),
                )),
                Err(anyhow::Error::from(
                    publication_status::publication_cooldown_error(NextRun::after_minutes(3)),
                )),
            ],
        );
        let err = res.unwrap_err().downcast::<RetryableError>().unwrap();
        assert_eq!(180, err.retry.unwrap().after_seconds);
        assert!(err.is_backoff);
        assert_eq!(
            format!("{PUBLICATION_COOLDOWN_ERROR} (will retry)"),
            err.to_string()
        );
    }

    #[test]
    fn alert_config_defaults_snapshot() {
        let config = ControllerConfig::default();
        let defaults = config.alert_config_defaults();
        insta::assert_json_snapshot!(serde_json::to_value(&defaults).unwrap());
    }

    #[test]
    fn resolved_alert_config_rejects_unresolved_defaults() {
        let err = ResolvedAlertConfig::from_effective(models::AlertConfig::default())
            .expect_err("missing defaults should be rejected at the boundary");
        assert!(
            err.to_string()
                .contains("missing resolved alert config field shardFailed"),
            "{err}",
        );
    }

    #[test]
    fn resolved_alert_config_leaves_data_movement_threshold_unresolved() {
        let resolved = ResolvedAlertConfig::from_effective(
            ControllerConfig::default().alert_config_defaults(),
        )
        .expect("controller defaults should resolve");

        assert_eq!(
            resolved.data_movement_stalled,
            ResolvedDataMovementStalledConfig::LegacyFallback,
        );
    }

    #[test]
    fn resolved_alert_config_models_disabled_branches_without_irrelevant_fields() {
        let mut cfg = ControllerConfig::default().alert_config_defaults();
        let idle = cfg.task_idle.as_mut().unwrap();
        idle.enabled = Some(false);
        idle.auto_disable = None;
        idle.condition = None;

        let chronic = cfg.task_chronically_failing.as_mut().unwrap();
        chronic.enabled = Some(false);
        chronic.auto_disable = None;
        chronic.condition = None;

        let shard_failed = cfg.shard_failed.as_mut().unwrap();
        shard_failed.enabled = Some(false);
        shard_failed.condition.as_mut().unwrap().failures = None;

        let resolved = ResolvedAlertConfig::from_effective(cfg)
            .expect("disabled alert branches should not require irrelevant fields");

        assert_eq!(resolved.task_idle, ResolvedTaskIdleConfig::Disabled);
        assert_eq!(
            resolved.task_chronically_failing,
            ResolvedTaskChronicallyFailingConfig::Disabled,
        );
        assert_eq!(
            resolved.shard_failed.alert,
            ResolvedShardFailedAlert::Disabled,
        );
    }

    #[test]
    fn resolved_alert_config_models_data_movement_states() {
        let disabled = ResolvedAlertConfig::from_effective(models::AlertConfig {
            data_movement_stalled: Some(models::DataMovementStalledConfig {
                enabled: Some(false),
                condition: None,
            }),
            ..ControllerConfig::default().alert_config_defaults()
        })
        .expect("disabled DataMovementStalled should resolve");
        assert_eq!(
            disabled.data_movement_stalled,
            ResolvedDataMovementStalledConfig::Disabled,
        );

        let configured = ResolvedAlertConfig::from_effective(models::AlertConfig {
            data_movement_stalled: Some(models::DataMovementStalledConfig {
                enabled: None,
                condition: Some(models::DataMovementStalledCondition {
                    stalled_for: std::time::Duration::from_secs(3600),
                }),
            }),
            ..ControllerConfig::default().alert_config_defaults()
        })
        .expect("configured DataMovementStalled should resolve");
        assert_eq!(
            configured.data_movement_stalled,
            ResolvedDataMovementStalledConfig::Configured {
                stalled_for: chrono::Duration::hours(1),
            },
        );

        let unconfigured = ResolvedAlertConfig::from_effective(models::AlertConfig {
            data_movement_stalled: Some(models::DataMovementStalledConfig {
                enabled: None,
                condition: None,
            }),
            ..ControllerConfig::default().alert_config_defaults()
        })
        .expect("DataMovementStalled without a condition should resolve");
        assert_eq!(
            unconfigured.data_movement_stalled,
            ResolvedDataMovementStalledConfig::LegacyFallback,
        );
    }
}
