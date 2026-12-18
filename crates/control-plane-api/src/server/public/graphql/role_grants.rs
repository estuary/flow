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

#[async_graphql::Object]
impl RoleGrantsQuery {
    /// Role grants visible to the caller, optionally narrowed by `filter`.
    async fn role_grants(
        &self,
        _ctx: &Context<'_>,
        _filter: Option<RoleGrantsFilter>,
        _after: Option<String>,
        _first: Option<i32>,
    ) -> async_graphql::Result<PaginatedRoleGrants> {
        Err(async_graphql::Error::new(
            "roleGrants is not implemented yet",
        ))
    }
}
