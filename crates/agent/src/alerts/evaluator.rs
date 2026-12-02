use std::collections::{BTreeMap, HashSet};

use chrono::{DateTime, Utc};
use control_plane_api::alerts::{Alert, AlertAction, ArgsObject, FireAlert, ResolveAlert};
use models::status::AlertType;

/// What an evaluation observed about an alert.
pub enum Observation {
    /// An open alert fired before `period_start` resolves, and the alert fires
    /// again, so that each period's alert notifies.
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

/// Returns the actions that bring `open_alerts` in line with the observations,
/// which are keyed by catalog name and alert type. Open alerts without an
/// observation are left as they are: another evaluation owns them, or this
/// one couldn't observe them.
pub fn evaluate_alert_actions(
    eval_timestamp: DateTime<Utc>,
    id_gen: &mut models::IdGenerator,
    open_alerts: Vec<Alert>,
    observed: BTreeMap<(String, AlertType), Observation>,
) -> Vec<AlertAction> {
    let mut actions = Vec::new();
    let mut still_open = HashSet::new();

    for alert in open_alerts {
        let key = (alert.catalog_name, alert.alert_type);
        let base_resolved_arguments = match observed.get(&key) {
            None => continue,
            Some(Observation::Firing {
                period_start: Some(start),
                ..
            }) if alert.fired_at < *start => None,
            Some(Observation::Firing { .. }) => {
                still_open.insert(key);
                continue;
            }
            Some(Observation::Resolved { arguments }) => arguments.clone(),
            Some(Observation::ResolvedSilently) => {
                let (catalog_name, alert_type) = key;
                actions.push(AlertAction::ResolveSilently {
                    id: alert.id,
                    catalog_name,
                    alert_type,
                });
                continue;
            }
        };
        let (catalog_name, alert_type) = key;
        actions.push(AlertAction::Resolve(ResolveAlert {
            id: alert.id,
            catalog_name,
            alert_type,
            resolved_at: eval_timestamp,
            base_resolved_arguments,
        }));
    }

    // Fires follow resolutions, so an alert of an earlier period resolves
    // before the alert of the current one fires.
    for (key, observation) in observed {
        let Observation::Firing { arguments, .. } = observation else {
            continue;
        };
        if still_open.contains(&key) {
            continue;
        }
        let (catalog_name, alert_type) = key;
        actions.push(AlertAction::Fire(FireAlert {
            id: id_gen.next(),
            catalog_name,
            alert_type,
            fired_at: eval_timestamp,
            base_arguments: arguments,
        }));
    }
    actions
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone as _;

    #[test]
    fn actions_follow_observations() {
        let at = |hour| Utc.with_ymd_and_hms(2026, 5, 1, hour, 0, 0).unwrap();
        let arguments = |value: &str| ArgsObject::from([("value".to_string(), value.into())]);

        let open_alerts = [
            ("acmeCo/firing", AlertType::ShardFailed, at(0)),
            ("acmeCo/firing", AlertType::TaskIdle, at(0)),
            ("acmeCo/resolved", AlertType::ShardFailed, at(0)),
            (
                "acmeCo/resolvedWithArguments",
                AlertType::ShardFailed,
                at(0),
            ),
            ("acmeCo/resolvedSilently", AlertType::ShardFailed, at(0)),
            ("acmeCo/earlierPeriod", AlertType::ShardFailed, at(0)),
            ("acmeCo/currentPeriod", AlertType::ShardFailed, at(2)),
            ("acmeCo/unobserved", AlertType::ShardFailed, at(0)),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, (catalog_name, alert_type, fired_at))| Alert {
            id: models::Id::new([index as u8 + 1; 8]),
            alert_type,
            catalog_name: catalog_name.to_string(),
            fired_at,
            resolved_at: None,
            arguments: async_graphql::Json(arguments("fired")),
            resolved_arguments: None,
        })
        .collect();

        let firing = |value, period_start| Observation::Firing {
            arguments: arguments(value),
            period_start,
        };
        let observed = [
            ("acmeCo/firing", firing("firing", None)),
            ("acmeCo/resolved", Observation::Resolved { arguments: None }),
            (
                "acmeCo/resolvedWithArguments",
                Observation::Resolved {
                    arguments: Some(arguments("resolved")),
                },
            ),
            ("acmeCo/resolvedSilently", Observation::ResolvedSilently),
            ("acmeCo/earlierPeriod", firing("next period", Some(at(1)))),
            ("acmeCo/currentPeriod", firing("same period", Some(at(1)))),
            ("acmeCo/new", firing("new", None)),
            ("acmeCo/notOpen", Observation::Resolved { arguments: None }),
            ("acmeCo/notOpenSilently", Observation::ResolvedSilently),
        ]
        .into_iter()
        .map(|(catalog_name, observation)| {
            (
                (catalog_name.to_string(), AlertType::ShardFailed),
                observation,
            )
        })
        .collect();

        let actions = evaluate_alert_actions(
            at(3),
            &mut models::IdGenerator::new(1),
            open_alerts,
            observed,
        );
        let actions = actions
            .into_iter()
            .map(|action| match action {
                AlertAction::Fire(fire) => serde_json::json!({
                    "fire": fire.catalog_name,
                    "arguments": fire.base_arguments,
                }),
                AlertAction::Resolve(resolve) => serde_json::json!({
                    "resolve": resolve.catalog_name,
                    "id": resolve.id,
                    "arguments": resolve.base_resolved_arguments,
                }),
                AlertAction::ResolveSilently {
                    id, catalog_name, ..
                } => serde_json::json!({
                    "resolveSilently": catalog_name,
                    "id": id,
                }),
            })
            .collect::<Vec<_>>();
        insta::assert_json_snapshot!(actions);
    }
}
