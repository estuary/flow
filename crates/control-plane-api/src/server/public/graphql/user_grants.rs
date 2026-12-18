use super::filters;
use async_graphql::{Context, types::connection};

/// A user of the platform.
#[derive(Debug, Clone, async_graphql::SimpleObject)]
pub struct User {
    pub id: uuid::Uuid,
    pub email: Option<String>,
    pub full_name: Option<String>,
    pub avatar_url: Option<String>,
}

/// A grant a user holds on a prefix.
#[derive(Debug, Clone, async_graphql::SimpleObject)]
pub struct UserGrant {
    /// The grant's ID.
    pub id: models::Id,
    /// The user holding the grant.
    pub user: User,
    /// The prefix the grant applies to.
    pub prefix: models::Prefix,
    /// Capability bundles the grant conveys.
    pub capability_bundles: Vec<models::authz::CapabilityBundle>,
    /// Optional description of the grant.
    pub detail: Option<String>,
    /// When the grant was created.
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// When the grant was last updated.
    pub updated_at: chrono::DateTime<chrono::Utc>,
}

pub type PaginatedUserGrants = connection::Connection<
    models::Id,
    UserGrant,
    connection::EmptyFields,
    connection::EmptyFields,
    connection::DefaultConnectionName,
    connection::DefaultEdgeName,
    connection::DisableNodesField,
>;

/// Composable filter for the `userGrants` query. Every field only narrows
/// the result set.
#[derive(Debug, Clone, Default, async_graphql::InputObject)]
pub struct UserGrantsFilter {
    /// Grants whose prefix matches, e.g. `startsWith: "acmeCo/"` for the
    /// grants of a tenant.
    pub prefix: Option<filters::PrefixFilter>,
}

#[derive(Debug, Default)]
pub struct UserGrantsQuery;

const DEFAULT_PAGE_SIZE: usize = 25;

#[async_graphql::Object]
impl UserGrantsQuery {
    /// User grants visible to the caller, optionally narrowed by `filter`.
    async fn user_grants(
        &self,
        ctx: &Context<'_>,
        filter: Option<UserGrantsFilter>,
        after: Option<String>,
        first: Option<i32>,
    ) -> async_graphql::Result<PaginatedUserGrants> {
        let env = ctx.data::<crate::Envelope>()?;
        let snapshot = env.snapshot();
        let subject = env.subject()?;

        // Managed prefixes aren't capped, as the UI and flowctl expect.
        // Support users may manage many; cap them if that becomes slow.
        let prefix_filter = filter.as_ref().and_then(|f| f.prefix.clone());
        let (managed, prefix_starts_with, prefix_in) =
            super::authorized_prefixes::filtered_authorized_prefixes(
                snapshot,
                subject,
                models::authz::CapabilityBit::CreateGrant
                    | models::authz::CapabilityBit::DeleteGrant,
                prefix_filter,
                "filter.prefix",
            )?;

        // A restricted token's masks bound what it may see, so it doesn't
        // list the user's own grants beyond those masks.
        let own_user_id = (subject.capability_mask.is_none() && subject.prefix_mask.is_none())
            .then_some(subject.user_id);

        connection::query_with::<models::Id, _, _, _, async_graphql::Error>(
            after,
            None,
            first,
            None,
            |after, _, first, _| async move {
                let (rows, has_next) = crate::grants::fetch_user_grants_page(
                    &env.pg_pool,
                    &managed,
                    own_user_id,
                    prefix_starts_with.as_deref(),
                    prefix_in.as_deref(),
                    after,
                    first.unwrap_or(DEFAULT_PAGE_SIZE),
                )
                .await?;

                let edges: Vec<_> = rows.into_iter().map(user_grant_edge).collect();
                let mut conn = connection::Connection::new(after.is_some(), has_next);
                conn.edges = edges;

                Ok(conn)
            },
        )
        .await
    }
}

fn user_grant_edge(
    r: crate::grants::UserGrantRow,
) -> connection::Edge<models::Id, UserGrant, connection::EmptyFields> {
    connection::Edge::new(
        r.id,
        UserGrant {
            id: r.id,
            user: User {
                id: r.user_id,
                email: r.email,
                full_name: r.full_name,
                avatar_url: r.avatar_url,
            },
            prefix: r.prefix,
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

    const LIST_USER_GRANTS: &str = r#"
        query($filter: UserGrantsFilter, $after: String, $first: Int) {
            userGrants(filter: $filter, after: $after, first: $first) {
                pageInfo { hasNextPage }
                edges { node { id } }
            }
        }"#;

    /// The outcome a case expects from `userGrants`.
    enum Expect {
        /// The grant ids of the page, in order, and whether a next page follows.
        Page(&'static [&'static str], bool),
        /// An error whose message contains this text.
        Error(&'static str),
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "user_grants"))
    )]
    async fn test_user_grants_visibility(pool: sqlx::PgPool) {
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
            Some(vec!["bobCo/".to_string()]),
        );

        let cases: Vec<(&str, &str, serde_json::Value, Expect)> = vec![
            (
                "alice lists grants she administers, including via a role grant",
                &alice,
                json!({}),
                Expect::Page(
                    &[
                        "0000000000000101",
                        "0000000000000102",
                        "0000000000000103",
                        "0000000000000106",
                    ],
                    false,
                ),
            ),
            (
                "bob lists bobCo/ grants and his own acmeCo/ grant",
                &bob,
                json!({}),
                Expect::Page(&["0000000000000102", "0000000000000104"], false),
            ),
            (
                "carol administers nothing and lists her own grants",
                &carol,
                json!({}),
                Expect::Page(&["0000000000000103", "0000000000000107"], false),
            ),
            (
                "alice narrows to a subtree",
                &alice,
                json!({"filter": {"prefix": {"startsWith": "acmeCo/team/"}}}),
                Expect::Page(&["0000000000000103"], false),
            ),
            (
                "alice narrows to an exact prefix",
                &alice,
                json!({"filter": {"prefix": {"in": ["acmeCo/"]}}}),
                Expect::Page(&["0000000000000101", "0000000000000102"], false),
            ),
            (
                "alice filters to a prefix she can't see",
                &alice,
                json!({"filter": {"prefix": {"startsWith": "otherCo/"}}}),
                Expect::Page(&[], false),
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
                Expect::Page(&["0000000000000101", "0000000000000102"], true),
            ),
            (
                "alice pages: second page",
                &alice,
                json!({"first": 2, "after": "0000000000000102"}),
                Expect::Page(&["0000000000000103", "0000000000000106"], false),
            ),
            (
                "bob's token restricted to bobCo/ omits his own acmeCo/ grant",
                &bob_restricted,
                json!({}),
                Expect::Page(&["0000000000000104"], false),
            ),
        ];

        for (label, token, variables, expect) in cases {
            let response: serde_json::Value = server
                .graphql(
                    &json!({"query": LIST_USER_GRANTS, "variables": variables}),
                    Some(token),
                )
                .await;
            let error = response["errors"][0]["message"].as_str();

            match expect {
                Expect::Page(ids, has_next) => {
                    assert_eq!(error, None, "{label}");
                    let connection = &response["data"]["userGrants"];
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
