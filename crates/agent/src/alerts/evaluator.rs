use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, Utc};
use control_plane_api::alerts::{Alert, AlertAction, ArgsObject, FireAlert, ResolveAlert};
use models::status::AlertType;

/// What an evaluation observed about an alert.
pub enum Observation {
    /// An alert that isn't open fires with `arguments`. An open alert stays
    /// open, unless it fired before `period_start`. Then it resolves as with
    /// `Resolved { arguments: None }`, and a new alert fires, so that each
    /// period's alert notifies.
    Firing {
        arguments: ArgsObject,
        period_start: Option<DateTime<Utc>>,
    },
    /// An open alert resolves with `arguments`, or with the arguments it fired
    /// with if there are none.
    Resolved { arguments: Option<ArgsObject> },
    /// An open alert resolves without notifications.
    ResolvedSilently,
}

/// Compares each [`Observation`] with open alerts by catalog name and alert
/// type. An open alert without an observation stays open.
pub fn evaluate_alert_actions(
    eval_timestamp: DateTime<Utc>,
    id_gen: &mut models::IdGenerator,
    open_alerts: Vec<Alert>,
    observed: BTreeMap<(String, AlertType), Observation>,
) -> Vec<AlertAction> {
    let mut indexed_open: HashMap<(String, AlertType), (models::Id, DateTime<Utc>)> = open_alerts
        .into_iter()
        .map(|alert| {
            (
                (alert.catalog_name, alert.alert_type),
                (alert.id, alert.fired_at),
            )
        })
        .collect();

    let mut actions = Vec::new();
    for (key, observation) in observed {
        if let Some((id, fired_at)) = indexed_open.remove(&key) {
            let (catalog_name, alert_type) = key;
            match observation {
                // The alert fired in an earlier period, so it resolves and the
                // alert of the current period fires.
                Observation::Firing {
                    arguments,
                    period_start: Some(start),
                } if fired_at < start => {
                    actions.push(AlertAction::Resolve(ResolveAlert {
                        id,
                        catalog_name: catalog_name.clone(),
                        alert_type,
                        resolved_at: eval_timestamp,
                        base_resolved_arguments: None,
                    }));
                    actions.push(AlertAction::Fire(FireAlert {
                        id: id_gen.next(),
                        catalog_name,
                        alert_type,
                        fired_at: eval_timestamp,
                        base_arguments: arguments,
                    }));
                }
                Observation::Firing { .. } => {}
                // The alert is currently open, but the observation shows it as resolved
                Observation::Resolved { arguments } => {
                    actions.push(AlertAction::Resolve(ResolveAlert {
                        id,
                        catalog_name,
                        alert_type,
                        resolved_at: eval_timestamp,
                        base_resolved_arguments: arguments,
                    }));
                }
                Observation::ResolvedSilently => {
                    actions.push(AlertAction::ResolveSilently {
                        id,
                        catalog_name,
                        alert_type,
                    });
                }
            }
        } else {
            // The alert is not currently open, so if the observation shows it as
            // firing, then we need to fire the alert now.
            if let Observation::Firing { arguments, .. } = observation {
                let (catalog_name, alert_type) = key;
                let id = id_gen.next();
                actions.push(AlertAction::Fire(FireAlert {
                    id,
                    catalog_name,
                    alert_type,
                    fired_at: eval_timestamp,
                    base_arguments: arguments,
                }));
            }
        }
    }
    actions
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone as _;

    #[test]
    fn actions_follow_observations() {
        let now = Utc.with_ymd_and_hms(2026, 5, 1, 0, 0, 0).unwrap();
        let arguments = |value: &str| ArgsObject::from([("value".to_string(), value.into())]);

        let open_alerts = [
            ("acmeCo/firing", AlertType::ShardFailed),
            ("acmeCo/firing", AlertType::TaskIdle),
            ("acmeCo/resolved", AlertType::ShardFailed),
            ("acmeCo/resolvedWithArguments", AlertType::ShardFailed),
            ("acmeCo/resolvedSilently", AlertType::ShardFailed),
            ("acmeCo/unobserved", AlertType::ShardFailed),
            ("acmeCo/firedBeforePeriod", AlertType::ShardFailed),
            ("acmeCo/firedAtPeriodStart", AlertType::ShardFailed),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, (catalog_name, alert_type))| Alert {
            id: models::Id::new([index as u8 + 1; 8]),
            alert_type,
            catalog_name: catalog_name.to_string(),
            fired_at: now,
            resolved_at: None,
            arguments: async_graphql::Json(arguments("fired")),
            resolved_arguments: None,
        })
        .collect();

        let firing = |value| Observation::Firing {
            arguments: arguments(value),
            period_start: None,
        };
        let firing_since = |value, period_start| Observation::Firing {
            arguments: arguments(value),
            period_start: Some(period_start),
        };
        let resolved = |value: Option<&str>| Observation::Resolved {
            arguments: value.map(arguments),
        };
        let observed = [
            ("acmeCo/firing", firing("firing")),
            ("acmeCo/resolved", resolved(None)),
            ("acmeCo/resolvedWithArguments", resolved(Some("resolved"))),
            ("acmeCo/resolvedSilently", Observation::ResolvedSilently),
            ("acmeCo/new", firing("new")),
            ("acmeCo/notOpen", resolved(None)),
            ("acmeCo/notOpenSilently", Observation::ResolvedSilently),
            (
                "acmeCo/firedBeforePeriod",
                firing_since("nextPeriod", now + chrono::TimeDelta::days(1)),
            ),
            ("acmeCo/firedAtPeriodStart", firing_since("samePeriod", now)),
        ]
        .into_iter()
        .map(|(catalog_name, observation)| {
            (
                (catalog_name.to_string(), AlertType::ShardFailed),
                observation,
            )
        })
        .collect();

        let json = |value| serde_json::to_string(&value).unwrap();
        let actions =
            evaluate_alert_actions(now, &mut models::IdGenerator::new(1), open_alerts, observed)
                .into_iter()
                .map(|action| match action {
                    AlertAction::Fire(fire) => {
                        format!(
                            "fire {} {}",
                            fire.catalog_name,
                            json(Some(fire.base_arguments))
                        )
                    }
                    AlertAction::Resolve(resolve) => format!(
                        "resolve {} {}",
                        resolve.catalog_name,
                        json(resolve.base_resolved_arguments)
                    ),
                    AlertAction::ResolveSilently { catalog_name, .. } => {
                        format!("resolveSilently {catalog_name}")
                    }
                })
                .collect::<Vec<_>>();
        insta::assert_snapshot!(actions.join("\n"));
    }
}
