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
