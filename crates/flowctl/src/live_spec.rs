//! Fetches one live spec by catalog name, for commands which act on its
//! built spec or its data-plane.

use crate::graphql::*;
use anyhow::Context;

#[derive(graphql_client::GraphQLQuery)]
#[graphql(
    schema_path = "../control-plane-api/control-plane-api.graphql",
    query_path = "src/live-spec.graphql",
    extern_enums("CatalogType")
)]
struct FetchLiveSpec;

pub type LiveSpec = fetch_live_spec::FetchLiveSpecLiveSpecsEdgesNodeLiveSpec;

/// Fetch the live spec of `name`, or None if there isn't one.
///
/// The request fails if the caller lacks `CatalogRead` on `name`, and the
/// error names the access to request. So None means the spec doesn't exist.
pub async fn fetch(ctx: &crate::CliContext, name: &str) -> anyhow::Result<Option<LiveSpec>> {
    let response = post_graphql::<FetchLiveSpec>(
        &ctx.rest,
        ctx.access_token().as_deref(),
        fetch_live_spec::Variables {
            name: models::Name::new(name),
        },
    )
    .await
    .with_context(|| format!("fetching the live spec of '{name}'"))?;

    Ok(response
        .live_specs
        .edges
        .into_iter()
        .next()
        .and_then(|edge| edge.node.live_spec))
}

/// Fetch and parse the built spec of collection `name`: its key, schema, and
/// partition template.
pub async fn fetch_built_collection(
    ctx: &crate::CliContext,
    name: &str,
) -> anyhow::Result<proto_flow::flow::CollectionSpec> {
    let Some(live) = fetch(ctx, name).await? else {
        anyhow::bail!("collection '{name}' was not found");
    };
    anyhow::ensure!(
        live.catalog_type == models::CatalogType::Collection,
        "'{name}' is a {}, not a collection",
        live.catalog_type,
    );
    let built_spec = live
        .built_spec
        .with_context(|| format!("collection '{name}' exists but has no built spec"))?;

    serde_json::from_str(built_spec.get()).context("parsing built CollectionSpec")
}
