use super::filters;
use async_graphql::{Context, types::connection};

/// A grant a role holds on another prefix.
#[derive(Debug, Clone, async_graphql::SimpleObject)]
pub struct RoleGrant {
    /// The grant's ID.
    pub id: models::Id,
    /// The role holding the grant.
    pub subject_role: models::Prefix,
    /// The prefix the grant applies to.
    pub object_role: models::Prefix,
    /// Capability bundles the grant conveys.
    pub capability_bundles: Vec<models::authz::CapabilityBundle>,
    /// Optional description of the grant.
    pub detail: Option<String>,
    /// When the grant was created.
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// When the grant was last updated.
    pub updated_at: chrono::DateTime<chrono::Utc>,
}

pub type PaginatedRoleGrants = connection::Connection<
    models::Id,
    RoleGrant,
    connection::EmptyFields,
    connection::EmptyFields,
    connection::DefaultConnectionName,
    connection::DefaultEdgeName,
    connection::DisableNodesField,
>;

/// Composable filter for the `roleGrants` query. Every field only narrows
/// the result set.
#[derive(Debug, Clone, Default, async_graphql::InputObject)]
pub struct RoleGrantsFilter {
    /// Grants whose subject or object role matches, e.g.
    /// `startsWith: "acmeCo/"` for the grants of a tenant.
    pub prefix: Option<filters::PrefixFilter>,
}

#[derive(Debug, Default)]
pub struct RoleGrantsQuery;

const DEFAULT_PAGE_SIZE: usize = 25;

#[async_graphql::Object]
impl RoleGrantsQuery {
    /// Role grants visible to the caller, optionally narrowed by `filter`.
    async fn role_grants(
        &self,
        ctx: &Context<'_>,
        filter: Option<RoleGrantsFilter>,
        after: Option<String>,
        first: Option<i32>,
    ) -> async_graphql::Result<PaginatedRoleGrants> {
        let env = ctx.data::<crate::Envelope>()?;
        let snapshot = env.snapshot();
        let subject = env.subject()?;

        // Managed prefixes aren't capped, as the UI and flowctl expect.
        // Support users may manage many; cap them if that becomes slow.
        // The filter can't narrow the managed prefixes: a grant visible by its
        // subject may match the filter by its object, or the reverse.
        let managed = super::authorized_prefixes::authorized_prefixes(
            snapshot,
            subject,
            models::authz::CapabilityBit::CreateGrant | models::authz::CapabilityBit::DeleteGrant,
            None,
        );
        let (prefix_starts_with, prefix_in) = match filter.and_then(|f| f.prefix) {
            Some(prefix) => prefix.into_parts("filter.prefix")?,
            None => (None, None),
        };

        connection::query_with::<models::Id, _, _, _, async_graphql::Error>(
            after,
            None,
            first,
            None,
            |after, _, first, _| async move {
                let (rows, has_next) = crate::grants::fetch_role_grants_page(
                    &env.pg_pool,
                    &managed,
                    prefix_starts_with.as_deref(),
                    prefix_in.as_deref(),
                    after,
                    first.unwrap_or(DEFAULT_PAGE_SIZE),
                )
                .await?;

                let edges: Vec<_> = rows.into_iter().map(role_grant_edge).collect();
                let mut conn = connection::Connection::new(after.is_some(), has_next);
                conn.edges = edges;

                Ok(conn)
            },
        )
        .await
    }
}

fn role_grant_edge(
    r: crate::grants::RoleGrantRow,
) -> connection::Edge<models::Id, RoleGrant, connection::EmptyFields> {
    connection::Edge::new(
        r.id,
        RoleGrant {
            id: r.id,
            subject_role: r.subject_role,
            object_role: r.object_role,
            capability_bundles: r.capability_bundles,
            detail: r.detail,
            created_at: r.created_at,
            updated_at: r.updated_at,
        },
    )
}

#[cfg(test)]
mod test {
    use crate::test_server;
    use serde_json::json;

    const ALICE: uuid::Uuid = uuid::Uuid::from_bytes([0x11; 16]);
    const BOB: uuid::Uuid = uuid::Uuid::from_bytes([0x22; 16]);
    const CAROL: uuid::Uuid = uuid::Uuid::from_bytes([0x33; 16]);

    const LIST_ROLE_GRANTS: &str = r#"
        query($filter: RoleGrantsFilter, $after: String, $first: Int) {
            roleGrants(filter: $filter, after: $after, first: $first) {
                pageInfo { hasNextPage }
                edges { node { id } }
            }
        }"#;

    /// The outcome a case expects from `roleGrants`.
    enum Expect {
        /// The grant ids of the page, in order, and whether a next page follows.
        Page(&'static [&'static str], bool),
        /// An error whose message contains this text.
        Error(&'static str),
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "role_grants"))
    )]
    async fn test_role_grants_visibility(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), false).await,
        )
        .await;

        let alice = server.make_access_token(ALICE, Some("alice@example.com"));
        let bob = server.make_access_token(BOB, Some("bob@example.com"));
        let carol = server.make_access_token(CAROL, Some("carol@example.com"));
        let bob_restricted = server.make_restricted_access_token(
            BOB,
            Some("bob@example.com"),
            None,
            Some(vec!["bobCo/shared/".to_string()]),
        );
        let alice_viewer = server.make_restricted_access_token(
            ALICE,
            Some("alice@example.com"),
            Some(vec!["Viewer".to_string()]),
            None,
        );

        let cases: Vec<(&str, &str, serde_json::Value, Expect)> = vec![
            (
                "alice lists grants whose subject or object is under acmeCo/",
                &alice,
                json!({}),
                Expect::Page(
                    &[
                        "0000000000000201",
                        "0000000000000202",
                        "0000000000000203",
                        "0000000000000206",
                        "0000000000000207",
                    ],
                    false,
                ),
            ),
            (
                "bob lists bobCo/ grants, including acmeCo/'s share into bobCo/shared/",
                &bob,
                json!({}),
                Expect::Page(&["0000000000000203", "0000000000000204"], false),
            ),
            (
                "carol administers nothing",
                &carol,
                json!({}),
                Expect::Page(&[], false),
            ),
            (
                "alice filters to grants with a side under bobCo/",
                &alice,
                json!({"filter": {"prefix": {"startsWith": "bobCo/"}}}),
                Expect::Page(&["0000000000000203"], false),
            ),
            (
                "alice filters to grants with a side under ops/, matched by object",
                &alice,
                json!({"filter": {"prefix": {"startsWith": "ops/"}}}),
                Expect::Page(&["0000000000000202"], false),
            ),
            (
                "alice filters to grants with a side exactly acmeCo/",
                &alice,
                json!({"filter": {"prefix": {"in": ["acmeCo/"]}}}),
                Expect::Page(
                    &[
                        "0000000000000201",
                        "0000000000000202",
                        "0000000000000203",
                        "0000000000000207",
                    ],
                    false,
                ),
            ),
            (
                "alice sets both startsWith and in",
                &alice,
                json!({"filter": {"prefix": {"startsWith": "acmeCo/", "in": ["acmeCo/"]}}}),
                Expect::Error("mutually exclusive"),
            ),
            (
                "alice pages: first page",
                &alice,
                json!({"first": 2}),
                Expect::Page(&["0000000000000201", "0000000000000202"], true),
            ),
            (
                "alice pages: second page",
                &alice,
                json!({"first": 2, "after": "0000000000000202"}),
                Expect::Page(&["0000000000000203", "0000000000000206"], true),
            ),
            (
                "bob's token restricted to bobCo/shared/ lists only grants touching it",
                &bob_restricted,
                json!({}),
                Expect::Page(&["0000000000000203"], false),
            ),
            (
                "alice's token restricted to Viewer manages nothing",
                &alice_viewer,
                json!({}),
                Expect::Page(&[], false),
            ),
        ];

        for (label, token, variables, expect) in cases {
            let response: serde_json::Value = server
                .graphql(
                    &json!({"query": LIST_ROLE_GRANTS, "variables": variables}),
                    Some(token),
                )
                .await;
            let error = response["errors"][0]["message"].as_str();

            match expect {
                Expect::Page(ids, has_next) => {
                    assert_eq!(error, None, "{label}");
                    let connection = &response["data"]["roleGrants"];
                    let actual: Vec<&str> = connection["edges"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|edge| edge["node"]["id"].as_str().unwrap())
                        .collect();
                    assert_eq!(actual, ids, "{label}");
                    assert_eq!(
                        connection["pageInfo"]["hasNextPage"].as_bool(),
                        Some(has_next),
                        "{label}"
                    );
                }
                Expect::Error(text) => {
                    let message = error.unwrap_or_else(|| panic!("{label}: expected an error"));
                    assert!(message.contains(text), "{label}: {message}");
                }
            }
        }
    }
}
