use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    schemars::JsonSchema,
    strum::VariantArray,
)]
#[cfg_attr(
    feature = "async-graphql",
    derive(async_graphql::Enum),
    graphql(rename_items = "snake_case")
)]
#[serde(rename_all = "snake_case")]
pub enum AlertType {
    AutoDiscoverFailed,
    DataMovementStalled,
    FreeTrial,
    FreeTrialEnding,
    FreeTrialStalled,
    MissingPaymentMethod,
    ShardFailed,
    TaskChronicallyFailing,
    TaskAutoDisabledFailing,
    TaskIdle,
    TaskAutoDisabledIdle,
    BackgroundPublicationFailed,
    BindingsAutoDisabled,
    BillingThresholdExceeded,
}

impl std::fmt::Display for AlertType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

impl AlertType {
    /// Events complete when recorded and send only their firing notification.
    pub fn is_event(&self) -> bool {
        match self {
            AlertType::AutoDiscoverFailed => false,
            AlertType::BackgroundPublicationFailed => false,
            AlertType::BindingsAutoDisabled => true,
            AlertType::BillingThresholdExceeded => false,
            AlertType::DataMovementStalled => false,
            AlertType::FreeTrial => false,
            AlertType::FreeTrialEnding => false,
            AlertType::FreeTrialStalled => false,
            AlertType::MissingPaymentMethod => false,
            AlertType::ShardFailed => false,
            AlertType::TaskAutoDisabledFailing => true,
            AlertType::TaskAutoDisabledIdle => true,
            AlertType::TaskChronicallyFailing => false,
            AlertType::TaskIdle => false,
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            AlertType::AutoDiscoverFailed => "auto_discover_failed",
            AlertType::ShardFailed => "shard_failed",
            AlertType::DataMovementStalled => "data_movement_stalled",
            AlertType::FreeTrial => "free_trial",
            AlertType::FreeTrialEnding => "free_trial_ending",
            AlertType::FreeTrialStalled => "free_trial_stalled",
            AlertType::MissingPaymentMethod => "missing_payment_method",
            AlertType::TaskChronicallyFailing => "task_chronically_failing",
            AlertType::TaskAutoDisabledFailing => "task_auto_disabled_failing",
            AlertType::TaskIdle => "task_idle",
            AlertType::TaskAutoDisabledIdle => "task_auto_disabled_idle",
            AlertType::BackgroundPublicationFailed => "background_publication_failed",
            AlertType::BindingsAutoDisabled => "bindings_auto_disabled",
            AlertType::BillingThresholdExceeded => "billing_threshold_exceeded",
        }
    }

    /// Every alert type, in the order that `alertTypes` lists them.
    pub fn all() -> &'static [AlertType] {
        &[
            AlertType::AutoDiscoverFailed,
            AlertType::ShardFailed,
            AlertType::TaskChronicallyFailing,
            AlertType::TaskAutoDisabledFailing,
            AlertType::TaskIdle,
            AlertType::TaskAutoDisabledIdle,
            AlertType::DataMovementStalled,
            AlertType::FreeTrial,
            AlertType::FreeTrialEnding,
            AlertType::FreeTrialStalled,
            AlertType::MissingPaymentMethod,
            AlertType::BackgroundPublicationFailed,
            AlertType::BindingsAutoDisabled,
            AlertType::BillingThresholdExceeded,
        ]
    }

    /// Returns true for alerts that are evaluated by tenant controllers, and
    /// false for alerts that are evaluated by live spec controllers.
    pub fn is_tenant_alert(&self) -> bool {
        match *self {
            AlertType::AutoDiscoverFailed => false,
            AlertType::DataMovementStalled => false,
            AlertType::FreeTrial => true,
            AlertType::FreeTrialEnding => true,
            AlertType::FreeTrialStalled => true,
            AlertType::MissingPaymentMethod => true,
            AlertType::ShardFailed => false,
            AlertType::TaskChronicallyFailing => false,
            AlertType::TaskAutoDisabledFailing => false,
            AlertType::TaskIdle => false,
            AlertType::TaskAutoDisabledIdle => false,
            AlertType::BackgroundPublicationFailed => false,
            AlertType::BindingsAutoDisabled => false,
            AlertType::BillingThresholdExceeded => true,
        }
    }

    /// A short, user-facing alert type name.
    pub fn display_name(&self) -> &'static str {
        match self {
            AlertType::AutoDiscoverFailed => "Auto-Discovery Failed",
            AlertType::DataMovementStalled => "Data Movement Stalled",
            AlertType::FreeTrial => "Free Trial",
            AlertType::FreeTrialEnding => "Free Trial Ending",
            AlertType::FreeTrialStalled => "Free Trial Stalled",
            AlertType::MissingPaymentMethod => "Missing Payment Method",
            AlertType::ShardFailed => "Task Failed",
            AlertType::TaskChronicallyFailing => "Task Chronically Failing",
            AlertType::TaskAutoDisabledFailing => "Task Auto-Disabled (Failing)",
            AlertType::TaskIdle => "Task Idle",
            AlertType::TaskAutoDisabledIdle => "Task Auto-Disabled (Idle)",
            AlertType::BackgroundPublicationFailed => "Background Publication Failed",
            AlertType::BindingsAutoDisabled => "Bindings Auto-Disabled",
            AlertType::BillingThresholdExceeded => "Billing Threshold Exceeded",
        }
    }

    /// A user-facing description of what this alert type means.
    pub fn description(&self) -> &'static str {
        match self {
            AlertType::AutoDiscoverFailed => {
                "Triggers when a capture's automated schema discovery fails. The capture may be unable to respond to schema changes in the source system."
            }
            AlertType::DataMovementStalled => {
                "Triggers when a task has not processed any data during its configured alert interval."
            }
            AlertType::FreeTrial => {
                "Triggers when a free trial begins, and resolves when the trial period ends."
            }
            AlertType::FreeTrialEnding => {
                "Triggers when a free trial is getting close to expiring."
            }
            AlertType::FreeTrialStalled => {
                "Triggers when a free trial has expired and no payment method has been added."
            }
            AlertType::MissingPaymentMethod => {
                "Triggers when no payment method is on file, and resolves when one is added."
            }
            AlertType::ShardFailed => {
                "Triggers when a task has experienced repeated failures. It may still make progress, but performance is degraded."
            }
            AlertType::TaskChronicallyFailing => {
                "Triggers when a task has been unable to run for an extended period. It will be automatically disabled unless the issue is addressed."
            }
            AlertType::TaskAutoDisabledFailing => {
                "Triggers when a task is automatically disabled after failing continuously for an extended period."
            }
            AlertType::TaskIdle => {
                "Triggers when a task has not processed any data for an extended period and has not been modified recently. It will be automatically disabled unless a new version is published."
            }
            AlertType::TaskAutoDisabledIdle => {
                "Triggers when a task is automatically disabled after being idle for an extended period without any spec changes."
            }
            AlertType::BackgroundPublicationFailed => {
                "Triggers when an automated background publication fails. Affected tasks are unlikely to function until the issue is addressed."
            }
            AlertType::BindingsAutoDisabled => {
                "Reports each batch of materialization bindings automatically disabled because of an incompatible schema change."
            }
            AlertType::BillingThresholdExceeded => {
                "Triggers when month-to-date charges reach the configured amount."
            }
        }
    }

    pub fn from_str(name: &str) -> Option<AlertType> {
        for alert_type in AlertType::all() {
            if name.eq_ignore_ascii_case(alert_type.name()) {
                return Some(*alert_type);
            }
        }
        None
    }

    /// An indication of whether the alert type is subscribed to by default.
    pub fn is_default(&self) -> bool {
        match self {
            AlertType::AutoDiscoverFailed => false,
            AlertType::BackgroundPublicationFailed => false,
            // The alert is the only notification that a binding was disabled.
            AlertType::BindingsAutoDisabled => true,
            // The alert can't fire until a tenant sets an amount.
            AlertType::BillingThresholdExceeded => true,
            AlertType::DataMovementStalled => true,
            AlertType::FreeTrial => true,
            AlertType::FreeTrialEnding => true,
            AlertType::FreeTrialStalled => true,
            AlertType::MissingPaymentMethod => true,
            AlertType::ShardFailed => false,
            AlertType::TaskAutoDisabledFailing => false,
            AlertType::TaskAutoDisabledIdle => false,
            AlertType::TaskChronicallyFailing => false,
            AlertType::TaskIdle => false,
        }
    }

    /// An indication of whether the alert type is considered to be a system alert.
    pub fn is_system(&self) -> bool {
        match self {
            AlertType::AutoDiscoverFailed => false,
            AlertType::BackgroundPublicationFailed => false,
            AlertType::BindingsAutoDisabled => false,
            AlertType::BillingThresholdExceeded => false,
            AlertType::DataMovementStalled => false,
            AlertType::FreeTrial => true,
            AlertType::FreeTrialEnding => true,
            AlertType::FreeTrialStalled => true,
            AlertType::MissingPaymentMethod => true,
            AlertType::ShardFailed => false,
            AlertType::TaskAutoDisabledFailing => false,
            AlertType::TaskAutoDisabledIdle => false,
            AlertType::TaskChronicallyFailing => false,
            AlertType::TaskIdle => false,
        }
    }
}

#[cfg(feature = "sqlx-support")]
impl sqlx::Type<sqlx::postgres::Postgres> for AlertType {
    fn type_info() -> sqlx::postgres::PgTypeInfo {
        sqlx::postgres::PgTypeInfo::with_name("alert_type")
    }
}

#[cfg(feature = "sqlx-support")]
impl sqlx::Encode<'_, sqlx::postgres::Postgres> for AlertType {
    fn encode_by_ref(
        &self,
        buf: &mut sqlx::postgres::PgArgumentBuffer,
    ) -> Result<sqlx::encode::IsNull, sqlx::error::BoxDynError> {
        <&str as sqlx::Encode<'_, sqlx::Postgres>>::encode_by_ref(&self.name(), buf)
    }
}

#[cfg(feature = "sqlx-support")]
impl sqlx::Decode<'_, sqlx::postgres::Postgres> for AlertType {
    fn decode(value: sqlx::postgres::PgValueRef<'_>) -> Result<Self, sqlx::error::BoxDynError> {
        let s = <&str as sqlx::Decode<sqlx::postgres::Postgres>>::decode(value)?;
        AlertType::from_str(s).ok_or_else(|| format!("Invalid alert_type: {}", s).into())
    }
}

#[cfg(feature = "sqlx-support")]
impl sqlx::postgres::PgHasArrayType for AlertType {
    fn array_type_info() -> sqlx::postgres::PgTypeInfo {
        sqlx::postgres::PgTypeInfo::with_name("_alert_type")
    }
}

// TODO(phil): The aliases here can be removed once controllers have run for all currently alerting live specs.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum AlertState {
    #[serde(alias = "Firing")]
    /// The alert is currently firing.
    Firing,
    #[serde(alias = "Resolved")]
    /// The alert has resolved. Resolved alerts may be retained in the status for a short while.
    Resolved,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct ControllerAlert {
    /// The current state of the alert.
    pub state: AlertState,
    /// The live spec type
    pub spec_type: crate::CatalogType,
    /// The time when the alert first triggered.
    #[schemars(schema_with = "crate::datetime_schema")]
    pub first_ts: DateTime<Utc>,
    /// The time that the alert condition was last checked or updated.
    #[schemars(schema_with = "crate::option_datetime_schema")]
    pub last_ts: Option<DateTime<Utc>>,
    /// The error message associated with the alert.
    pub error: String,
    /// The number of failures.
    pub count: u32,
    /// The time at which the alert condition resolved. Unset if the alert is firing.
    #[schemars(schema_with = "crate::option_datetime_schema")]
    pub resolved_at: Option<DateTime<Utc>>,
    /// Additional data available as `arguments.<key>` in notification email
    /// templates. Serialized with `#[serde(flatten)]` so keys become top-level
    /// JSON fields alongside `state`, `first_ts`, etc. Avoid using keys that
    /// collide with the struct's own field names.
    /// Written and read through the alert type's arguments struct.
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_json::Value>,
}

impl ControllerAlert {
    pub fn set_extra(&mut self, arguments: &impl Serialize) {
        self.extra = to_arguments(arguments);
    }

    pub fn extra_as<T: serde::de::DeserializeOwned>(&self) -> serde_json::Result<T> {
        serde_json::from_value(serde_json::to_value(&self.extra)?)
    }
}

pub type Alerts = BTreeMap<AlertType, ControllerAlert>;

/// Converts an alert type's arguments struct into alert arguments.
pub fn to_arguments(arguments: &impl Serialize) -> BTreeMap<String, serde_json::Value> {
    match serde_json::to_value(arguments).expect("alert arguments serialize") {
        serde_json::Value::Object(map) => map.into_iter().collect(),
        other => panic!("alert arguments must serialize as an object, not {other}"),
    }
}

// Arguments of each alert type, which notification templates read as
// `arguments.<field>`. A live spec alert's struct is its `ControllerAlert::extra`.
// Controllers read `extra` back from statuses that older agents wrote, so
// fields added later must be optional. Arguments stored in `alert_history`
// are never read back into these structs: open alerts hold arguments written
// by older agents, and a notification that fails to render is retried.

/// Arguments of `free_trial`, `free_trial_ending`, `free_trial_stalled` and
/// `missing_payment_method`.
#[derive(Debug, Serialize)]
pub struct TrialAlertArguments {
    pub tenant: String,
    pub trial_start: Option<chrono::NaiveDate>,
    /// Midnight at the end of the trial, which notifications render as is.
    pub trial_end: Option<chrono::NaiveDateTime>,
    pub has_credit_card: bool,
    /// One of `free_tier`, `free_trial` or `paid`.
    pub plan_state: &'static str,
}

/// Arguments of `billing_threshold_exceeded`.
#[derive(Debug, Serialize)]
pub struct BillingThresholdExceededArguments {
    pub tenant: String,
    /// The billed month, like "January 2024".
    pub month: String,
    pub threshold_usd_cents: u32,
    pub subtotal_usd_cents: i64,
}

/// `ControllerAlert::extra` of `task_chronically_failing`.
#[derive(Debug, Serialize, Deserialize)]
pub struct TaskChronicallyFailingArguments {
    pub disable_at: chrono::NaiveDate,
    pub failing_since: chrono::NaiveDate,
}

/// `ControllerAlert::extra` of `task_idle`.
#[derive(Debug, Serialize, Deserialize)]
pub struct TaskIdleArguments {
    pub disable_at: chrono::NaiveDate,
}

/// `ControllerAlert::extra` of `task_auto_disabled_failing`.
#[derive(Debug, Serialize, Deserialize)]
pub struct TaskAutoDisabledFailingArguments {
    pub failing_since: chrono::NaiveDate,
}

/// `ControllerAlert::extra` of `data_movement_stalled`.
#[derive(Debug, Serialize, Deserialize)]
pub struct DataMovementStalledArguments {
    pub bytes_processed: u64,
    /// The alert's interval, as formatted by `humantime`.
    pub evaluation_interval: String,
}

/// `ControllerAlert::extra` of `bindings_auto_disabled`.
#[derive(Debug, Serialize, Deserialize)]
pub struct BindingsAutoDisabledArguments {
    pub bindings: Vec<super::AutoDisabledBinding>,
}

#[cfg(test)]
mod tests {
    #[test]
    fn test_all_lists_each_alert_type_once() {
        use super::AlertType;
        let mut all = AlertType::all().to_vec();
        all.sort();
        assert_eq!(all, <AlertType as strum::VariantArray>::VARIANTS);
    }

    #[test]
    fn test_event_alert_types() {
        use super::AlertType;
        assert_eq!(
            AlertType::all()
                .iter()
                .copied()
                .filter(AlertType::is_event)
                .collect::<Vec<_>>(),
            [
                AlertType::TaskAutoDisabledFailing,
                AlertType::TaskAutoDisabledIdle,
                AlertType::BindingsAutoDisabled
            ]
        );
    }
}
