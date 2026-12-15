use crate::graphql::*;
use crate::ops::TaskSelector;
use anyhow::Context;

#[derive(graphql_client::GraphQLQuery)]
#[graphql(
    schema_path = "../control-plane-api/control-plane-api.graphql",
    query_path = "src/task/network-ports.graphql",
    response_derives = "Debug,Clone,Serialize"
)]
struct FetchNetworkPorts;

pub type NetworkPort = fetch_network_ports::FetchNetworkPortsLiveSpecsEdgesNodeLiveSpecNetworkPorts;

pub async fn do_ports(
    ctx: &mut crate::CliContext,
    TaskSelector { task }: &TaskSelector,
) -> anyhow::Result<()> {
    let ports = fetch(ctx, task).await?;
    ctx.write_all(ports, ())
}

/// Fetch the network ports of `task`, which must exist.
pub async fn fetch(ctx: &crate::CliContext, task: &str) -> anyhow::Result<Vec<NetworkPort>> {
    let response = post_graphql::<FetchNetworkPorts>(
        &ctx.rest,
        ctx.access_token().as_deref(),
        fetch_network_ports::Variables {
            name: models::Name::new(task),
        },
    )
    .await
    .with_context(|| format!("fetching the network ports of '{task}'"))?;

    let live_spec = response
        .live_specs
        .edges
        .into_iter()
        .next()
        .and_then(|edge| edge.node.live_spec)
        .with_context(|| format!("task '{task}' was not found"))?;

    Ok(live_spec.network_ports)
}

impl crate::output::CliOutput for NetworkPort {
    type TableAlt = ();
    type CellValue = String;

    fn table_headers(_alt: Self::TableAlt) -> Vec<&'static str> {
        vec!["Port", "Public", "Protocol", "Address"]
    }

    fn into_table_row(self, _alt: Self::TableAlt) -> Vec<Self::CellValue> {
        vec![
            self.number.to_string(),
            self.public.to_string(),
            self.protocol.unwrap_or_default(),
            self.address,
        ]
    }
}
