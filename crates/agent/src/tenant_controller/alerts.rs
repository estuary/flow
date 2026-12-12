use crate::alerts::{Observation, evaluate_alert_actions};
use anyhow::Context;
use models::status::AlertType;
use std::collections::BTreeMap;

pub fn catalog_name(tenant: &str, alert_type: AlertType) -> String {
    format!("{tenant}alerts/{alert_type}")
}

/// Fires and resolves the tenant's alerts of each observed type to match its
/// observation. Alerts of other types are left as they are: another step
/// evaluates them, or this step couldn't.
pub async fn apply(
    pool: &sqlx::PgPool,
    tenant: &str,
    observed: BTreeMap<AlertType, Observation>,
    now: chrono::DateTime<chrono::Utc>,
) -> anyhow::Result<()> {
    if observed.is_empty() {
        return Ok(());
    }
    let observed: BTreeMap<_, _> = observed
        .into_iter()
        .map(|(alert_type, observation)| {
            ((catalog_name(tenant, alert_type), alert_type), observation)
        })
        .collect();
    let names = observed
        .keys()
        .map(|(name, _)| name.as_str())
        .collect::<Vec<_>>();
    let open = control_plane_api::alerts::fetch_open_alerts_by_catalog_name(&names, pool)
        .await
        .context("fetching open alerts")?;

    let actions = evaluate_alert_actions(
        now,
        &mut crate::id_generator::with_random_shard(),
        open,
        observed,
    );
    if actions.is_empty() {
        return Ok(());
    }

    let mut txn = pool.begin().await?;
    control_plane_api::alerts::apply_alert_actions(actions, &mut txn)
        .await
        .context("applying alert actions")?;
    txn.commit().await.context("committing alert actions")?;
    Ok(())
}
