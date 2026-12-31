//! Estuary image connector integration.
//!
//! This module maps the inspection of an image into its declarations, and
//! dispatches an ordinary image endpoint to Docker (`container`) or to
//! bubblewrap (`bwrap`).

use anyhow::Context;
use proto_flow::flow;
use std::collections::BTreeMap;

/// Required image label selecting the connector protocol spoken at runtime.
const RUNTIME_PROTO_LABEL: &str = "FLOW_RUNTIME_PROTOCOL";
/// Optional image label selecting the usage rate after first-party validation.
pub(crate) const USAGE_RATE_LABEL: &str = "dev.estuary.usage-rate";
/// Prefix of per-port labels opting a connector port into public exposure.
const PORT_PUBLIC_LABEL_PREFIX: &str = "dev.estuary.port-public.";
/// Prefix of per-port labels describing the application protocol being exposed.
const PORT_PROTO_LABEL_PREFIX: &str = "dev.estuary.port-proto.";
/// Optional image label declaring the non-sibling secrets the connector may
/// access: a JSON object mapping each secret name to the JSON pointer of the
/// endpoint configuration location where it must be merged.
pub(crate) const SECRETS_LABEL: &str = "dev.estuary.secrets";

/// Estuary declarations carried by an inspected connector image.
#[derive(Debug, serde::Serialize)]
pub(crate) struct Declarations {
    pub runtime_protocol: crate::RuntimeProtocol,
    pub advertised_ports: Vec<flow::NetworkPort>,
    /// A rate declared by the image. [`crate::policy`] decides whether it is trusted.
    pub declared_usage_rate: Option<f32>,
    /// Declared image-owned secrets, and the location each must merge at.
    pub secrets: BTreeMap<String, String>,
}

impl Declarations {
    pub(crate) fn parse(inspected: &connector_init::inspect::Image) -> anyhow::Result<Self> {
        let labels = &inspected.config.labels;
        let mut advertised_ports = Vec::new();

        for exposed_port in inspected.config.exposed_ports.keys() {
            // Connector networking does not support UDP.
            if exposed_port.ends_with("/udp") {
                continue;
            }
            let exposed_port = exposed_port.strip_suffix("/tcp").unwrap_or(exposed_port);
            let number = exposed_port.parse::<u16>().with_context(|| {
                format!("invalid key in inspected Config.ExposedPorts '{exposed_port}'")
            })?;

            let protocol_label = format!("{PORT_PROTO_LABEL_PREFIX}{number}");
            let protocol = labels.get(&protocol_label).cloned().unwrap_or_default();

            let public_label = format!("{PORT_PUBLIC_LABEL_PREFIX}{number}");
            let public = labels
                .get(&public_label)
                .map(String::as_str)
                .unwrap_or("false");
            let public = public.parse::<bool>().with_context(|| {
                format!(
                    "invalid '{public_label}' label value: '{public}', must be either 'true' or 'false'"
                )
            })?;

            advertised_ports.push(flow::NetworkPort {
                number: number as u32,
                protocol,
                public,
            });
        }

        let Some(runtime_protocol) = labels.get(RUNTIME_PROTO_LABEL) else {
            anyhow::bail!("image is missing required '{RUNTIME_PROTO_LABEL}' label");
        };
        let runtime_protocol =
            crate::RuntimeProtocol::from_image_label(runtime_protocol).map_err(|unknown| {
                anyhow::anyhow!(
                    "image labels specify unknown protocol {RUNTIME_PROTO_LABEL}={unknown}"
                )
            })?;

        let declared_usage_rate = labels
            .get(USAGE_RATE_LABEL)
            .map(|value| {
                value
                    .parse::<f32>()
                    .with_context(|| format!("invalid '{USAGE_RATE_LABEL}' value {value:?}"))
            })
            .transpose()?;

        // A container start can't surface this: `flow-connector-init` signals
        // that it's ready before it reads the image's argv.
        _ = inspected.get_argv()?;

        Ok(Self {
            runtime_protocol,
            advertised_ports,
            declared_usage_rate,
            secrets: parse_secrets_label(labels.get(SECRETS_LABEL).map(String::as_str))?,
        })
    }
}

/// Connect an ordinary image endpoint, after its reference-only policy has
/// been checked: under bubblewrap where `bwrap::use_bwrap` selects it, and
/// otherwise through Docker.
pub(super) async fn connect<P: crate::protocol::Protocol>(
    ctx: &crate::protocol::StartContext,
    image: String,
    policy: &crate::policy::Image,
    env: BTreeMap<String, String>,
    mount: &std::path::Path,
    secrets: &std::collections::BTreeMap<String, String>,
    network_ports: Vec<u32>,
    requests: tokio_stream::wrappers::ReceiverStream<crate::proto::Request>,
) -> anyhow::Result<crate::Transport> {
    if crate::bwrap::use_bwrap(ctx.plane) {
        crate::bwrap::connect::<P>(ctx, image, policy, env, mount, secrets, requests).await
    } else {
        crate::container::connect::<P>(
            ctx,
            image,
            policy,
            env,
            mount,
            secrets,
            network_ports,
            requests,
        )
        .await
    }
}

/// Parse the secrets declaration of an image: a JSON object of secret catalog
/// names to JSON pointers, like the `secrets` stanza of a task. A blank label
/// declares nothing, as Docker offers no way to remove a label inherited from a
/// base image other than overriding it.
fn parse_secrets_label(label: Option<&str>) -> anyhow::Result<BTreeMap<String, String>> {
    let Some(label) = label.map(str::trim).filter(|label| !label.is_empty()) else {
        return Ok(BTreeMap::new());
    };

    let declared: BTreeMap<models::Secret, models::JsonPointer> = serde_json::from_str(label)
        .with_context(|| {
            format!(
                "image label '{SECRETS_LABEL}' must be a JSON object of secret names to JSON pointers: {label:?}"
            )
        })?;

    declared
        .into_iter()
        .map(|(name, pointer)| {
            // `err` renders as ": {value} doesn't match pattern ...", restating the value.
            if let Err(err) = validator::Validate::validate(&name) {
                anyhow::bail!("image label '{SECRETS_LABEL}' has an invalid secret name{err}");
            }
            if let Err(err) = validator::Validate::validate(&pointer) {
                anyhow::bail!("image label '{SECRETS_LABEL}' has an invalid JSON pointer{err}");
            }
            Ok((name.into(), pointer.into()))
        })
        .collect()
}

#[cfg(test)]
mod test {
    use super::{Declarations, parse_secrets_label};
    use proto_flow::flow;
    use serde_json::json;

    #[test]
    fn parses_flow_image_declarations() {
        let fixture = json!([{
            "Id": "test-image-id",
            "Created": "2024-02-02T14:39:11.958Z",
            "Config": {
                "Cmd": ["connector"],
                "Env": [],
                "ExposedPorts": {"567/tcp": {}, "123/udp": {}, "789": {}},
                "Labels": {
                    "FLOW_RUNTIME_CODEC": "json",
                    "FLOW_RUNTIME_PROTOCOL": "derive",
                    "dev.estuary.port-public.567": "true",
                    "dev.estuary.port-proto.789": "h2",
                    "dev.estuary.usage-rate": "1.3",
                    "dev.estuary.secrets": r#" {"acmeVendor/oauth/connectors/ghcr.io/acmeVendor/source-widgets/oauth-client": "/credentials", "acmeVendor/other": ""} "#
                }
            }
        }]);
        let inspected =
            connector_init::inspect::Image::parse_from_json_slice(fixture.to_string().as_bytes())
                .unwrap();
        let declarations = Declarations::parse(&inspected).unwrap();

        assert_eq!(
            declarations.advertised_ports,
            [
                flow::NetworkPort {
                    number: 567,
                    protocol: String::new(),
                    public: true,
                },
                flow::NetworkPort {
                    number: 789,
                    protocol: "h2".to_string(),
                    public: false,
                },
            ]
        );
        assert_eq!(Some(1.3), declarations.declared_usage_rate);
        insta::assert_debug_snapshot!(declarations.secrets, @r###"
        {
            "acmeVendor/oauth/connectors/ghcr.io/acmeVendor/source-widgets/oauth-client": "/credentials",
            "acmeVendor/other": "",
        }
        "###);
    }

    #[test]
    fn parses_secrets_declaration() {
        let cases = [
            None,
            Some(""),
            Some("   "),
            Some("{}"),
            Some(r#"{"acmeCo/one": "/credentials"}"#),
            Some(r#" {"acmeCo/one": "/credentials", "acmeCo/two": ""} "#),
            // Two secrets may merge at one location.
            Some(r#"{"acmeCo/one": "/credentials", "acmeCo/two": "/credentials"}"#),
            // The former comma-delimited form of names alone.
            Some("acmeCo/one,acmeCo/two"),
            Some(r#"["acmeCo/one"]"#),
            Some(r#"{"acmeCo/one": 42}"#),
            Some(r#"{"acmeCo/bad name": "/credentials"}"#),
            Some(r#"{"acmeCo/one": "credentials"}"#),
        ];
        let outcomes: Vec<_> = cases
            .into_iter()
            .map(|label| {
                (
                    label,
                    parse_secrets_label(label).map_err(|err| format!("{err:#}")),
                )
            })
            .collect();

        insta::assert_debug_snapshot!(outcomes);
    }

    #[test]
    fn rejects_invalid_flow_declarations() {
        let fixtures = [
            json!([{"Id": "test-image-id", "Config": {"Labels": {}, "Env": []}}]),
            json!([{"Id": "test-image-id", "Config": {
                "Labels": {"FLOW_RUNTIME_PROTOCOL": "derive"},
                "Env": [],
                "ExposedPorts": {"whoops": {}}
            }}]),
            json!([{"Id": "test-image-id", "Config": {
                "Labels": {
                    "FLOW_RUNTIME_PROTOCOL": "derive",
                    "dev.estuary.port-public.111": "whoops"
                },
                "Env": [],
                "ExposedPorts": {"111/tcp": {}}
            }}]),
            json!([{"Id": "test-image-id", "Config": {
                "Labels": {"FLOW_RUNTIME_PROTOCOL": "derive"},
                "Env": []
            }}]),
        ];
        let outcomes: Vec<_> = fixtures
            .into_iter()
            .map(|fixture| {
                let inspected = connector_init::inspect::Image::parse_from_json_slice(
                    fixture.to_string().as_bytes(),
                )
                .unwrap();
                Declarations::parse(&inspected).map_err(|err| format!("{err:#}"))
            })
            .collect();

        insta::assert_debug_snapshot!(outcomes);
    }
}
