//! GraphQL API
//!
//! The `QueryRoot`
use async_graphql::{Schema, types::connection};
use axum::response::IntoResponse;
use chrono::{DateTime, Utc};

/// A `CursorType` that is just a RFC3339 UTC timestamp.
/// Used by any paginated connection that cursors on `created_at` or similar.
pub struct TimestampCursor(pub DateTime<Utc>);
impl connection::CursorType for TimestampCursor {
    type Error = chrono::ParseError;

    fn decode_cursor(s: &str) -> Result<Self, Self::Error> {
        let dt = DateTime::parse_from_rfc3339(s)?;
        Ok(Self(dt.to_utc()))
    }

    fn encode_cursor(&self) -> String {
        self.0.to_rfc3339()
    }
}

mod alert_configs;
mod alert_subscriptions;
mod alert_types;
mod alerts;
mod authorization;
mod authorized_prefixes;
use authorization::{verify_authorization, verify_masks};
pub(crate) mod billing;
mod catalog_stats;
mod data_planes;
mod discovers;
mod drafts;
mod filters;
pub(crate) use data_planes::parse_data_plane_name;
mod connectors;
pub mod id;
mod invite_links;
mod legal_terms;
mod live_spec_refs;
mod live_specs;
mod logs;
mod prefixes;
mod publication_history;
mod publications;
mod refresh_tokens;
mod restricted_tokens;
mod scalars;
mod secrets;
mod service_accounts;
pub mod status;
mod storage_mappings;
mod stream;
pub(crate) mod task_logs;
pub(crate) use stream::graphql_stream;
pub(crate) mod tenant;

pub(crate) use scalars::{Sensitive, UInt64};

/// Whether the current user holds the `required` capability bits on `name`, as
/// a pure check against the request's authorization Snapshot.
///
/// This is the visibility gate: use it to hide a field or filter a list,
/// failing closed to an empty or default value when it returns `false`. Unlike
/// [`verify_authorization`] it neither errors nor refreshes the Snapshot on a
/// negative result, because momentarily hiding a field against a slightly-stale
/// Snapshot is the correct, low-cost behavior.
///
/// `required` accepts a `models::authz::CapabilityBundle`, an orthogonal
/// `models::authz::CapabilityBit` bit, or a `models::authz::CapabilityBits`.
fn may_access(
    ctx: &async_graphql::Context<'_>,
    name: &str,
    required: impl Into<models::authz::CapabilityBits>,
) -> async_graphql::Result<bool> {
    let env = ctx.data::<crate::Envelope>()?;
    Ok(env
        .snapshot()
        .is_user_authorized(env.subject()?, name, required))
}

/// A JSON object, the shape of which is opaque to the graphql schema
pub type JsonObject = async_graphql::Json<Box<serde_json::value::RawValue>>;

// This type represents the complete graphql schema.
pub type GraphQLSchema = Schema<QueryRoot, MutationRoot, task_logs::SubscriptionRoot>;

pub struct PgDataLoader(pub sqlx::PgPool);

// Represents the portion of the GraphQL schema that deals with read-only
// queries. This is a composition of the queries from various modules here. Note
// that the repetition in those names is intentional, because async-graphql does
// not accept, for example `live_specs::Query` and `prefixes::Query`. Each query
// struct must have a unique name.
#[derive(Debug, Default, async_graphql::MergedObject)]
pub struct QueryRoot(
    live_spec_refs::LiveSpecsQuery,
    alerts::AlertsQuery,
    alert_configs::AlertConfigsQuery,
    alert_types::AlertTypesQuery,
    prefixes::PrefixesQuery,
    alert_subscriptions::AlertSubscriptionsQuery,
    storage_mappings::StorageMappingsQuery,
    data_planes::DataPlanesQuery,
    invite_links::InviteLinksQuery,
    connectors::ConnectorsQuery,
    tenant::TenantQuery,
    legal_terms::LegalTermsQuery,
    refresh_tokens::RefreshTokensQuery,
    service_accounts::ServiceAccountsQuery,
    secrets::SecretsQuery,
    drafts::DraftsQuery,
    catalog_stats::CatalogStatsQuery,
    discovers::DiscoversQuery,
    publications::PublicationsQuery,
    task_logs::TaskLogsQuery,
);

// Represents the portion of the GraphQL schema that deals with mutations.
#[derive(Debug, Default, async_graphql::MergedObject)]
pub struct MutationRoot(
    tenant::TenantMutation,
    legal_terms::LegalTermsMutation,
    billing::BillingMutation,
    storage_mappings::StorageMappingsMutation,
    alert_configs::AlertConfigsMutation,
    alert_subscriptions::AlertSubscriptionsMutation,
    invite_links::InviteLinksMutation,
    data_planes::DataPlanesMutation,
    refresh_tokens::RefreshTokensMutation,
    restricted_tokens::RestrictedTokensMutation,
    service_accounts::ServiceAccountsMutation,
    secrets::SecretsMutation,
    drafts::DraftsMutation,
    discovers::DiscoversMutation,
    publications::PublicationsMutation,
);

pub fn create_schema(alert_config_defaults: models::AlertConfig) -> GraphQLSchema {
    Schema::build(
        QueryRoot::default(),
        MutationRoot::default(),
        task_logs::SubscriptionRoot,
    )
    .data(alert_config_defaults)
    .extension(authorization::AuthorizationErrors)
    .finish()
}

/// A GraphQL-over-HTTP request body. It wraps `async_graphql::Request` so that
/// the OpenAPI spec can describe it, as that type has no `schemars::JsonSchema`.
#[derive(serde::Deserialize)]
#[serde(transparent)]
pub(crate) struct GraphQLRequest(async_graphql::Request);

impl schemars::JsonSchema for GraphQLRequest {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "GraphQLRequest".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "A GraphQL operation to execute.",
            "type": "object",
            "required": ["query"],
            "properties": {
                "query": {
                    "type": "string",
                    "description": "GraphQL document containing the operation.",
                },
                "operationName": {
                    "type": "string",
                    "description": "Operation of `query` to execute, when it has several.",
                },
                "variables": {
                    "type": "object",
                    "description": "Values of the operation's variables.",
                },
            },
        })
    }
}

#[axum::debug_handler(state=std::sync::Arc<crate::App>)]
pub(crate) async fn graphql_handler(
    axum::extract::State(app): axum::extract::State<std::sync::Arc<crate::App>>,
    axum::Extension(schema): axum::Extension<GraphQLSchema>,
    env: crate::Envelope,
    axum::extract::Json(GraphQLRequest(mut req)): axum::extract::Json<GraphQLRequest>,
) -> axum::response::Response {
    if req.parsed_query().is_ok_and(|doc| {
        doc.operations
            .iter()
            .any(|(_, op)| op.node.ty == async_graphql::parser::types::OperationType::Subscription)
    }) {
        return axum::http::StatusCode::BAD_REQUEST.into_response();
    }
    let pg_pool = env.pg_pool.clone();

    let mut request =
        req.data(app.clone())
            .data(env)
            .data(async_graphql::dataloader::DataLoader::new(
                PgDataLoader(pg_pool.clone()),
                tokio::spawn,
            ));

    if let Some(ref billing_provider) = app.billing_provider {
        request = request
            .data(billing_provider.clone())
            .data(async_graphql::dataloader::DataLoader::new(
                billing::StripeInvoiceLoader(billing_provider.clone()),
                tokio::spawn,
            ))
            .data(async_graphql::dataloader::DataLoader::new(
                billing::ChargeDataLoader(billing_provider.clone()),
                tokio::spawn,
            ))
            .data(async_graphql::dataloader::DataLoader::new(
                billing::CustomerDataLoader {
                    pg_pool: pg_pool.clone(),
                    provider: billing_provider.clone(),
                },
                tokio::spawn,
            ));
    }

    if let Some(ref catalog_stats) = app.catalog_stats {
        // No DataLoader (batching) is needed because a whole `catalogStats`
        // query is served using one Bigtable scan.
        request = request.data(catalog_stats.clone());
    }

    let response = schema.execute(request).await;

    authorization_retry(&response).unwrap_or_else(|| axum::Json(response).into_response())
}

fn authorization_retry(response: &async_graphql::Response) -> Option<axum::response::Response> {
    response
        .errors
        .iter()
        .find_map(|error| match error.source::<crate::ApiError>() {
            Some(crate::ApiError::AuthZRetry(retry)) => Some(retry.to_response()),
            _ => None,
        })
}

/// Returns an HTML page for the GraphiQL interface, which allows users to
/// explore and interact with the GraphQL API. The html was copied from the
/// official example at:
/// https://github.com/graphql/graphiql/blob/0d9e51aa6452de1a1dee1ff1d1dae6df923f389f/examples/graphiql-cdn/index.html
/// The version of GraphiQL that's bundled with the `async_graphql` crate is out
/// of date, which is why we're using this html instead.
/// Changes from original:
///     1. Added default auth header
///     2. Added inputValueDeprecation: true
pub async fn graphql_graphiql() -> impl axum::response::IntoResponse {
    axum::response::Html(
        r#"
        <!doctype html>
        <html lang="en">
          <head>
            <meta charset="UTF-8" />
            <meta name="viewport" content="width=device-width, initial-scale=1.0" />
            <title>GraphiQL 5 with React 19 and GraphiQL Explorer</title>
            <style>
              body {
                margin: 0;
              }

              #graphiql {
                height: 100dvh;
              }

              .loading {
                height: 100%;
                display: flex;
                align-items: center;
                justify-content: center;
                font-size: 4rem;
              }
            </style>
            <link rel="stylesheet" href="https://esm.sh/graphiql/dist/style.css" />
            <link
              rel="stylesheet"
              href="https://esm.sh/@graphiql/plugin-explorer/dist/style.css"
            />
            <!--
             * Note:
             * The ?standalone flag bundles the module along with all of its `dependencies`, excluding `peerDependencies`, into a single JavaScript file.
             * `@emotion/is-prop-valid` is a shim to remove the console error ` module "@emotion /is-prop-valid" not found`. Upstream issue: https://github.com/motiondivision/motion/issues/3126
            -->
            <script type="importmap">
              {
                "imports": {
                  "react": "https://esm.sh/react@19.1.0",
                  "react/": "https://esm.sh/react@19.1.0/",

                  "react-dom": "https://esm.sh/react-dom@19.1.0",
                  "react-dom/": "https://esm.sh/react-dom@19.1.0/",

                  "graphiql": "https://esm.sh/graphiql?standalone&external=react,react-dom,@graphiql/react,graphql",
                  "graphiql/": "https://esm.sh/graphiql/",
                  "@graphiql/plugin-explorer": "https://esm.sh/@graphiql/plugin-explorer?standalone&external=react,@graphiql/react,graphql",
                  "@graphiql/react": "https://esm.sh/@graphiql/react?standalone&external=react,react-dom,graphql,@graphiql/toolkit,@emotion/is-prop-valid",

                  "@graphiql/toolkit": "https://esm.sh/@graphiql/toolkit?standalone&external=graphql",
                  "graphql": "https://esm.sh/graphql@16.11.0",
                  "@emotion/is-prop-valid": "data:text/javascript,"
                }
              }
            </script>
            <script type="module">
              import React from 'react';
              import ReactDOM from 'react-dom/client';
              import { GraphiQL, HISTORY_PLUGIN } from 'graphiql';
              import { createGraphiQLFetcher } from '@graphiql/toolkit';
              import { explorerPlugin } from '@graphiql/plugin-explorer';
              import 'graphiql/setup-workers/esm.sh';

              const fetcher = createGraphiQLFetcher({
                url: '/api/graphql',
              });
              const plugins = [HISTORY_PLUGIN, explorerPlugin()];

              function App() {
                return React.createElement(GraphiQL, {
                  fetcher,
                  plugins,
                  defaultEditorToolsVisibility: true,
                  // Ask for deprecated input fields/arguments in the
                  // introspection query, so they show (struck through) in the
                  // docs instead of being silently hidden.
                  inputValueDeprecation: true,
                  // ---------- auth header customization ----------
                  defaultHeaders : (()=>{
                    const access_token = new URLSearchParams(window.location.search).get('access_token');

                    // If we have a access_token use it - otherwise make it easy to past in
                    const bearerToken = `Bearer ${access_token && access_token.length > 0 ? access_token : ''}`

                    return JSON.stringify({
                        Authorization: bearerToken,
                    });
                  })()
                  // ---------- auth header customization ----------
                });
              }

              const container = document.getElementById('graphiql');
              const root = ReactDOM.createRoot(container);
              root.render(React.createElement(App));
            </script>
          </head>
          <body>
            <div id="graphiql">
              <div class="loading">Loading…</div>
            </div>
          </body>
        </html>
        "#,
    )
}

// It's critical that we preserve the order of fields within the endpoint config
// of task specs, or we'll invalidate sops encrypted configs. This property is
// guaranteed by the use of `IndexMap` to represent objects inside an
// `async_graphql::Value`. This test ensures that we'll catch it if that ever
// changes.
#[test]
fn graphql_json_values_preserves_field_order() {
    let json_str = r#"{"b": "b", "a": {"az": "az", "ab": "ab", "aZ": "aZ" }, "Z": "Z", "A": "A"}"#;
    let parsed: async_graphql::Value = serde_json::from_str(json_str).unwrap();
    let round_tripped = serde_json::to_string(&parsed).unwrap();
    assert_eq!(json_str.replace(' ', ""), round_tripped);
}

// flowctl compiles its GraphQL queries against the checked-in SDL, and embeds
// it for `flowctl raw graphql-schema`. On drift this test regenerates the SDL
// in place, so a failure is fixed by reviewing and committing the file.
#[test]
fn checked_in_sdl_is_current() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("control-plane-api.graphql");
    let sdl = create_schema(models::AlertConfig::default()).sdl();
    let committed = std::fs::read_to_string(&path).unwrap();

    if committed != sdl {
        std::fs::write(&path, sdl).unwrap();
        panic!(
            "checked-in GraphQL SDL was out of date; it has been regenerated in place -- review and commit {}",
            path.display()
        );
    }
}

#[sqlx::test(migrations = "../../supabase/migrations")]
async fn schema_route_serves_sdl_without_auth(pool: sqlx::PgPool) {
    let _guard = crate::test_server::init();
    let server = crate::test_server::TestServer::start(
        pool.clone(),
        crate::test_server::snapshot(pool.clone(), true).await,
    )
    .await;

    let response = reqwest::get(server.base_url().join("/api/graphql/schema").unwrap())
        .await
        .unwrap();

    assert_eq!(response.status(), 200);
    assert_eq!(
        response.headers()[reqwest::header::CONTENT_TYPE],
        "text/plain; charset=utf-8"
    );
    assert_eq!(
        response.text().await.unwrap(),
        create_schema(models::AlertConfig::default()).sdl()
    );
}

#[sqlx::test(migrations = "../../supabase/migrations")]
async fn graphql_routes_are_documented(pool: sqlx::PgPool) {
    let _guard = crate::test_server::init();
    let server = crate::test_server::TestServer::start(
        pool.clone(),
        crate::test_server::snapshot(pool.clone(), true).await,
    )
    .await;

    let spec: serde_json::Value =
        reqwest::get(server.base_url().join("/api/v1/openapi.json").unwrap())
            .await
            .unwrap()
            .json()
            .await
            .unwrap();

    insta::assert_json_snapshot!(serde_json::json!({
        "/api/graphql": spec["paths"]["/api/graphql"],
        "/api/graphql/stream": spec["paths"]["/api/graphql/stream"],
        "/api/graphql/schema": spec["paths"]["/api/graphql/schema"],
        "GraphQLRequest": spec["components"]["schemas"]["GraphQLRequest"],
    }));
}
