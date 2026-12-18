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
    String,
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

#[async_graphql::Object]
impl UserGrantsQuery {
    /// User grants visible to the caller, optionally narrowed by `filter`.
    async fn user_grants(
        &self,
        _ctx: &Context<'_>,
        _filter: Option<UserGrantsFilter>,
        _after: Option<String>,
        _first: Option<i32>,
    ) -> async_graphql::Result<PaginatedUserGrants> {
        Err(async_graphql::Error::new(
            "userGrants is not implemented yet",
        ))
    }
}
