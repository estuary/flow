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
