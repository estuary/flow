use std::collections::{BTreeMap, HashSet};

use chrono::{DateTime, Utc};
use control_plane_api::alerts::{Alert, AlertAction, ArgsObject, FireAlert, ResolveAlert};
use models::status::AlertType;

/// What an evaluation observed about an alert.
pub enum Observation {
    /// An alert that isn't open fires with `arguments`.
    Firing { arguments: ArgsObject },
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

    for (key, observation) in observed {
        let Observation::Firing { arguments } = observation else {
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
        let now = Utc.with_ymd_and_hms(2026, 5, 1, 0, 0, 0).unwrap();
        let arguments = |value: &str| ArgsObject::from([("value".to_string(), value.into())]);

        let open_alerts = [
            ("acmeCo/firing", AlertType::ShardFailed),
            ("acmeCo/firing", AlertType::TaskIdle),
            ("acmeCo/resolved", AlertType::ShardFailed),
            ("acmeCo/resolvedWithArguments", AlertType::ShardFailed),
            ("acmeCo/resolvedSilently", AlertType::ShardFailed),
            ("acmeCo/unobserved", AlertType::ShardFailed),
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
