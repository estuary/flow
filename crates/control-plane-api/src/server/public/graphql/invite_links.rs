use super::{TimestampCursor, filters};
use async_graphql::{Context, types::connection};

/// An invite link that grants access to a catalog prefix.
#[derive(Debug, Clone, async_graphql::SimpleObject)]
#[graphql(complex)]
pub struct InviteLink {
    /// The secret token for this invite link.
    pub token: uuid::Uuid,
    /// The catalog prefix this invite link grants access to.
    pub catalog_prefix: models::Prefix,
    /// The legacy tier granted by this invite link.
    #[graphql(
        name = "capability",
        deprecation = "Use `InviteLink.capabilityBundles` instead."
    )]
    pub legacy_tier: models::authz::LegacyTier,
    /// Whether this invite link can only be used once.
    pub single_use: bool,
    /// Optional description of this invite link.
    pub detail: Option<String>,
    /// When this invite link was created.
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// The SSO provider ID for the invite's tenant, if any.
    /// When present, the frontend should route the user directly into the SSO
    /// flow using this provider ID (e.g. via `supabase.auth.signInWithSSO`).
    pub sso_provider_id: Option<uuid::Uuid>,
}

#[async_graphql::ComplexObject]
impl InviteLink {
    /// Capability bundles granted by this invite link.
    async fn capability_bundles(&self) -> Vec<models::authz::CapabilityBundle> {
        self.legacy_tier.bundle().into_iter().collect()
    }
}

/// Result of redeeming an invite link.
#[derive(Debug, Clone, async_graphql::SimpleObject)]
#[graphql(complex)]
pub struct RedeemInviteLinkResult {
    /// The catalog prefix that was granted.
    pub catalog_prefix: models::Prefix,
    /// The legacy tier that was granted.
    #[graphql(
        name = "capability",
        deprecation = "Use `RedeemInviteLinkResult.capabilityBundles` instead."
    )]
    pub legacy_tier: models::authz::LegacyTier,
}

#[async_graphql::ComplexObject]
impl RedeemInviteLinkResult {
    /// Capability bundles that were granted.
    async fn capability_bundles(&self) -> Vec<models::authz::CapabilityBundle> {
        self.legacy_tier.bundle().into_iter().collect()
    }
}

pub type PaginatedInviteLinks = connection::Connection<
    TimestampCursor,
    InviteLink,
    connection::EmptyFields,
    connection::EmptyFields,
    connection::DefaultConnectionName,
    connection::DefaultEdgeName,
    connection::DisableNodesField,
>;

/// Composable filter for the `inviteLinks` query. Every field is optional and
/// only narrows the result set; the caller's admin scope is enforced
/// independently, so a filter can never widen what a caller may see.
#[derive(Debug, Clone, Default, async_graphql::InputObject)]
pub struct InviteLinksFilter {
    pub single_use: Option<filters::BoolFilter>,
    pub catalog_prefix: Option<filters::PrefixFilter>,
}

#[derive(Debug, Default)]
pub struct InviteLinksQuery;

const DEFAULT_PAGE_SIZE: usize = 25;
const MAX_PREFIXES: usize = 20;

#[async_graphql::Object]
impl InviteLinksQuery {
    /// List invite links the caller manages.
    ///
    /// Returns invite links under all prefixes where the caller holds the
    /// `ManageInviteLinks` capability bit, optionally narrowed by a prefix
    /// filter — a subtree (`startsWith`) or an exact set (`in`), not both.
    async fn invite_links(
        &self,
        ctx: &Context<'_>,
        filter: Option<InviteLinksFilter>,
        after: Option<String>,
        first: Option<i32>,
    ) -> async_graphql::Result<PaginatedInviteLinks> {
        let env = ctx.data::<crate::Envelope>()?;

        let single_use_eq = filter
            .as_ref()
            .and_then(|f| f.single_use.as_ref())
            .and_then(|f| f.eq);
        let snapshot = env.snapshot();
        let (admin_prefixes, prefix_starts_with, prefix_in) =
            super::authorized_prefixes::filtered_authorized_prefixes(
                snapshot,
                env.subject()?,
                models::authz::CapabilityBit::ManageInviteLinks,
                filter.and_then(|f| f.catalog_prefix),
                "filter.catalogPrefix",
            )?;

        if admin_prefixes.is_empty() {
            return Ok(PaginatedInviteLinks::new(false, false));
        }
        if admin_prefixes.len() > MAX_PREFIXES {
            return Err(async_graphql::Error::new(
                "Too many admin prefixes; narrow results with a prefix filter",
            ));
        }

        connection::query_with::<TimestampCursor, _, _, _, async_graphql::Error>(
            after,
            None,
            first,
            None,
            |after, _, first, _| async move {
                let after_created_at = after.map(|c| c.0);
                let limit = first.unwrap_or(DEFAULT_PAGE_SIZE);

                let rows = sqlx::query!(
                    r#"
                SELECT
                    il.token,
                    il.catalog_prefix AS "catalog_prefix!: String",
                    il.capability AS "legacy_tier!: models::authz::LegacyTier",
                    il.single_use AS "single_use!: bool",
                    il.detail,
                    il.created_at AS "created_at!: chrono::DateTime<chrono::Utc>",
                    t.sso_provider_id
                FROM internal.invite_links il
                LEFT JOIN tenants t ON il.catalog_prefix::text ^@ t.tenant
                WHERE il.catalog_prefix::text ^@ ANY($1)
                  AND ($5::text IS NULL OR il.catalog_prefix::text ^@ $5)
                  AND ($6::text[] IS NULL OR il.catalog_prefix::text = ANY($6))
                  AND ($4::bool IS NULL OR il.single_use = $4)
                  AND ($2::timestamptz IS NULL OR il.created_at < $2)
                ORDER BY il.created_at DESC
                LIMIT $3 + 1
                "#,
                    &admin_prefixes,
                    after_created_at,
                    limit as i64,
                    single_use_eq,
                    prefix_starts_with.as_deref(),
                    prefix_in.as_deref(),
                )
                .fetch_all(&env.pg_pool)
                .await?;

                let has_next = rows.len() > limit;

                let edges: Vec<_> = rows
                    .into_iter()
                    .take(limit)
                    .map(|r| {
                        connection::Edge::new(
                            TimestampCursor(r.created_at),
                            InviteLink {
                                token: r.token,
                                catalog_prefix: models::Prefix::new(&r.catalog_prefix),
                                legacy_tier: r.legacy_tier,
                                single_use: r.single_use,
                                detail: r.detail,
                                created_at: r.created_at,
                                sso_provider_id: r.sso_provider_id,
                            },
                        )
                    })
                    .collect();

                let mut conn = connection::Connection::new(after_created_at.is_some(), has_next);
                conn.edges = edges;
                Ok(conn)
            },
        )
        .await
    }
}

#[derive(Debug, Default)]
pub struct InviteLinksMutation;

#[async_graphql::Object]
impl InviteLinksMutation {
    /// Create an invite link that grants access to a catalog prefix.
    ///
    /// The caller must hold the `ManageInviteLinks` capability bit on the
    /// catalog prefix. `capability` is the legacy tier the link grants.
    /// The prefix's tenant must be paid. A self-serve tenant is paid once it
    /// has a payment method.
    /// Share the returned token with the intended recipient out-of-band.
    pub async fn create_invite_link(
        &self,
        ctx: &Context<'_>,
        catalog_prefix: models::Prefix,
        // TODO: add a `capabilityBundles` argument and deprecate `capability`.
        // `internal.invite_links` stores only a legacy tier, so that needs a
        // bundles column, and redemption must merge bundles into the grant.
        // It also needs a policy for which bundles a caller may grant.
        #[graphql(name = "capability")] legacy_tier: models::authz::LegacyTier,
        #[graphql(default = true)] single_use: bool,
        detail: Option<String>,
    ) -> async_graphql::Result<InviteLink> {
        let env = ctx.data::<crate::Envelope>()?;
        let claims = env.claims()?;

        if legacy_tier == models::authz::LegacyTier::None {
            return Err(async_graphql::Error::new(
                "capability must be one of: read, write, admin",
            ));
        }

        if let Err(err) = validator::Validate::validate(&catalog_prefix) {
            return Err(async_graphql::Error::new(format!(
                "invalid catalog prefix: {err}"
            )));
        }

        super::verify_authorization(
            env,
            [&catalog_prefix],
            models::authz::CapabilityBit::ManageInviteLinks,
        )
        .await?;
        super::billing::require_paid_tenant(ctx, &catalog_prefix).await?;

        let row = sqlx::query!(
            r#"
            INSERT INTO internal.invite_links (catalog_prefix, capability, single_use, detail)
            VALUES ($1::text::catalog_prefix, $2, $3, $4)
            RETURNING token, created_at AS "created_at!: chrono::DateTime<chrono::Utc>"
            "#,
            catalog_prefix.as_str(),
            legacy_tier as models::authz::LegacyTier,
            single_use,
            detail.as_deref(),
        )
        .fetch_one(&env.pg_pool)
        .await?;

        // Look up the tenant's SSO provider so the frontend can route the
        // invite recipient directly into the correct SSO flow.
        let tenant = models::tenant_from(catalog_prefix.as_str());

        let sso_provider_id = sqlx::query_scalar!(
            r#"
            SELECT t.sso_provider_id
            FROM tenants t
            WHERE t.tenant = $1
            "#,
            tenant,
        )
        .fetch_optional(&env.pg_pool)
        .await?
        .flatten();

        tracing::info!(
            %catalog_prefix,
            ?legacy_tier,
            %claims.sub,
            "created invite link"
        );

        Ok(InviteLink {
            token: row.token,
            catalog_prefix,
            legacy_tier,
            single_use,
            detail,
            created_at: row.created_at,
            sso_provider_id,
        })
    }

    /// Redeem an invite link token, granting the caller the link's legacy tier
    /// on its catalog prefix.
    ///
    /// The invite link's tenant must be paid.
    pub async fn redeem_invite_link(
        &self,
        ctx: &Context<'_>,
        token: uuid::Uuid,
    ) -> async_graphql::Result<RedeemInviteLinkResult> {
        let env = ctx.data::<crate::Envelope>()?;
        let claims = env.claims()?;

        // Redeeming adds a grant to the user, and a restricted token mustn't
        // widen the user's own authority.
        if claims.is_restricted() {
            return Err(async_graphql::Error::new(
                "Restricted tokens cannot redeem invite links",
            ));
        }

        // The paid check may call the billing provider, so it runs before the
        // transaction locks the invite link.
        let Some(catalog_prefix) = sqlx::query_scalar!(
            r#"
            SELECT catalog_prefix AS "catalog_prefix!: String"
            FROM internal.invite_links
            WHERE token = $1
            "#,
            token,
        )
        .fetch_optional(&env.pg_pool)
        .await?
        else {
            return Err(async_graphql::Error::new("Invalid invite link"));
        };
        super::billing::require_paid_tenant(ctx, &catalog_prefix).await?;

        let mut txn = env.pg_pool.begin().await?;

        // Look up and lock the invite link (single-use links are deleted upon redemption).
        let invite = sqlx::query!(
            r#"
            SELECT
                catalog_prefix AS "catalog_prefix!: String",
                capability AS "legacy_tier!: models::authz::LegacyTier",
                single_use AS "single_use!: bool"
            FROM internal.invite_links
            WHERE token = $1
            FOR UPDATE
            "#,
            token,
        )
        .fetch_optional(&mut *txn)
        .await?;

        let invite = match invite {
            Some(row) => row,
            None => {
                return Err(async_graphql::Error::new("Invalid invite link"));
            }
        };

        // If the invite's tenant enforces SSO, verify the redeeming user has
        // an identity linked to that tenant's SSO provider.
        //
        // We check auth.identities rather than session-level claims (e.g. amr)
        // because Supabase Auth excludes SAML SSO from identity linking — a user
        // with an SSO identity row can only have obtained it by authenticating
        // through SAML. If this assumption changes, we should check the JWT's
        // amr claim to verify the current session used SSO.
        let tenant = models::tenant_from(&invite.catalog_prefix);

        let sso_requirement_not_satisfied = sqlx::query_scalar!(
            r#"
            SELECT true AS "exists!"
            FROM tenants t
            WHERE t.tenant = $1
              AND t.enforce_sso IS TRUE
              AND NOT EXISTS (
                SELECT 1 FROM auth.identities ai
                WHERE ai.user_id = $2
                  AND ai.provider = 'sso:' || t.sso_provider_id::text
              )
            "#,
            tenant,
            claims.sub,
        )
        .fetch_optional(&mut *txn)
        .await?;

        if sso_requirement_not_satisfied.is_some() {
            return Err(async_graphql::Error::new(format!(
                "This organization requires SSO authentication. Please sign in via SSO to redeem this invite."
            )));
        }

        // Delete single-use invite links upon redemption.
        if invite.single_use {
            sqlx::query!("DELETE FROM internal.invite_links WHERE token = $1", token,)
                .execute(&mut *txn)
                .await?;
        }

        // Upsert the user grant (only upgrades capability, never downgrades).
        crate::grants::upsert_user_grant(
            claims.sub,
            &invite.catalog_prefix,
            invite.legacy_tier,
            Some("granted via invite link".to_string()),
            &mut txn,
        )
        .await?;

        txn.commit().await?;

        tracing::info!(
            %claims.sub,
            %invite.catalog_prefix,
            ?invite.legacy_tier,
            "redeemed invite link"
        );

        Ok(RedeemInviteLinkResult {
            catalog_prefix: models::Prefix::new(&invite.catalog_prefix),
            legacy_tier: invite.legacy_tier,
        })
    }

    /// Delete an invite link, revoking it so it can no longer be redeemed.
    ///
    /// The caller must hold the `ManageInviteLinks` capability bit on the
    /// invite link's catalog prefix.
    pub async fn delete_invite_link(
        &self,
        ctx: &Context<'_>,
        token: uuid::Uuid,
    ) -> async_graphql::Result<bool> {
        let env = ctx.data::<crate::Envelope>()?;
        let claims = env.claims()?;

        let mut txn = env.pg_pool.begin().await?;

        // Look up the invite link to verify authorization.
        let invite = sqlx::query!(
            r#"
            SELECT catalog_prefix AS "catalog_prefix!: String"
            FROM internal.invite_links
            WHERE token = $1
            FOR UPDATE
            "#,
            token,
        )
        .fetch_optional(&mut *txn)
        .await?;

        let invite = match invite {
            Some(row) => row,
            None => return Err(async_graphql::Error::new("Invalid invite link")),
        };

        super::verify_authorization(
            env,
            [&invite.catalog_prefix],
            models::authz::CapabilityBit::ManageInviteLinks,
        )
        .await?;

        sqlx::query!("DELETE FROM internal.invite_links WHERE token = $1", token,)
            .execute(&mut *txn)
            .await?;

        txn.commit().await?;

        tracing::info!(
            %token,
            %invite.catalog_prefix,
            %claims.sub,
            "deleted invite link"
        );

        Ok(true)
    }
}

#[cfg(test)]
mod test {
    use crate::test_server;

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_invite_link_create_and_redeem(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
        )
        .await;

        let alice_token = server.make_access_token(
            uuid::Uuid::from_bytes([0x11; 16]),
            Some("alice@example.test"),
        );

        // Create a bob user who will redeem the invite.
        sqlx::query("INSERT INTO auth.users (id, email) VALUES ('22222222-2222-2222-2222-222222222222', 'bob@example.test')")
            .execute(&pool)
            .await
            .unwrap();

        let bob_token =
            server.make_access_token(uuid::Uuid::from_bytes([0x22; 16]), Some("bob@example.test"));

        // Alice creates an invite link for aliceCo/data/ with write capability.
        let create_response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($prefix: Prefix!, $capability: Capability!) {
                        createInviteLink(
                            catalogPrefix: $prefix
                            capability: $capability
                            singleUse: false
                            detail: "for bob"
                        ) {
                            token
                            catalogPrefix
                            capabilityBundles
                        }
                    }"#,
                    "variables": {
                        "prefix": "aliceCo/",
                        "capability": "write"
                    }
                }),
                Some(&alice_token),
            )
            .await;

        // Extract the token from the response.
        let invite_token = create_response["data"]["createInviteLink"]["token"]
            .as_str()
            .expect("should have token");

        insta::assert_json_snapshot!("create_invite", create_response, {
            ".data.createInviteLink.token" => "[token]"
        });

        let redeem = serde_json::json!({
            "query": r#"
            mutation($token: UUID!) {
                redeemInviteLink(token: $token) { catalogPrefix }
            }"#,
            "variables": { "token": invite_token }
        });
        let bob_restricted = server.make_restricted_access_token(
            uuid::Uuid::from_bytes([0x22; 16]),
            Some("bob@example.test"),
            Some(vec!["CatalogRead".to_string()]),
            Some(vec!["aliceCo/".to_string()]),
        );
        let refused: serde_json::Value = server.graphql(&redeem, Some(&bob_restricted)).await;
        insta::assert_json_snapshot!("redeem_invite_restricted", refused);

        // Bob redeems the invite link.
        let redeem_response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        redeemInviteLink(token: $token) {
                            catalogPrefix
                            capabilityBundles
                        }
                    }"#,
                    "variables": {
                        "token": invite_token
                    }
                }),
                Some(&bob_token),
            )
            .await;

        insta::assert_json_snapshot!("redeem_invite", redeem_response);

        // Multi-use link survives the first redemption — Bob can redeem again.
        let redeem_again: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        redeemInviteLink(token: $token) {
                            catalogPrefix
                            capability
                        }
                    }"#,
                    "variables": {
                        "token": invite_token
                    }
                }),
                Some(&bob_token),
            )
            .await;

        insta::assert_json_snapshot!("redeem_multi_use_again", redeem_again);

        // Verify the link still exists in the DB (was not deleted).
        let link_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM internal.invite_links WHERE token = $1::uuid")
                .bind(invite_token)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(link_count, 1, "multi-use link should not be deleted");

        // --- Capability upgrade/downgrade tests ---

        // Bob currently has write on aliceCo/ from the redemption above.
        // Redeeming a read invite should NOT downgrade Bob's capability.
        let read_invite: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($prefix: Prefix!, $capability: Capability!) {
                        createInviteLink(
                            catalogPrefix: $prefix
                            capability: $capability
                            singleUse: true
                        ) { token }
                    }"#,
                    "variables": {
                        "prefix": "aliceCo/",
                        "capability": "read"
                    }
                }),
                Some(&alice_token),
            )
            .await;

        let read_token = read_invite["data"]["createInviteLink"]["token"]
            .as_str()
            .unwrap();

        let _: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        redeemInviteLink(token: $token) { catalogPrefix capability }
                    }"#,
                    "variables": { "token": read_token }
                }),
                Some(&bob_token),
            )
            .await;

        let bob_legacy_tier: String = sqlx::query_scalar(
            "SELECT capability::text FROM user_grants WHERE user_id = $1 AND object_role = $2",
        )
        .bind(uuid::Uuid::from_bytes([0x22; 16]))
        .bind("aliceCo/")
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            bob_legacy_tier, "write",
            "redeeming a read invite must not downgrade an existing write grant"
        );

        // Redeeming an admin invite SHOULD upgrade Bob's capability from write to admin.
        let admin_invite: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($prefix: Prefix!, $capability: Capability!) {
                        createInviteLink(
                            catalogPrefix: $prefix
                            capability: $capability
                            singleUse: true
                        ) { token }
                    }"#,
                    "variables": {
                        "prefix": "aliceCo/",
                        "capability": "admin"
                    }
                }),
                Some(&alice_token),
            )
            .await;

        let admin_token = admin_invite["data"]["createInviteLink"]["token"]
            .as_str()
            .unwrap();

        let _: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        redeemInviteLink(token: $token) { catalogPrefix capability }
                    }"#,
                    "variables": { "token": admin_token }
                }),
                Some(&bob_token),
            )
            .await;

        let bob_legacy_tier: String = sqlx::query_scalar(
            "SELECT capability::text FROM user_grants WHERE user_id = $1 AND object_role = $2",
        )
        .bind(uuid::Uuid::from_bytes([0x22; 16]))
        .bind("aliceCo/")
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            bob_legacy_tier, "admin",
            "redeeming an admin invite must upgrade an existing write grant"
        );
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_invite_link_errors(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
        )
        .await;

        let alice_token = server.make_access_token(
            uuid::Uuid::from_bytes([0x11; 16]),
            Some("alice@example.test"),
        );

        sqlx::query("INSERT INTO auth.users (id, email) VALUES ('22222222-2222-2222-2222-222222222222', 'bob@example.test')")
            .execute(&pool)
            .await
            .unwrap();

        let bob_token =
            server.make_access_token(uuid::Uuid::from_bytes([0x22; 16]), Some("bob@example.test"));

        // Creating an invite link with an invalid prefix (no trailing slash) returns an error.
        let invalid_prefix: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation {
                        createInviteLink(
                            catalogPrefix: "noTrailingSlash"
                            capability: read
                        ) { token }
                    }"#
                }),
                Some(&alice_token),
            )
            .await;

        insta::assert_json_snapshot!("create_invalid_prefix", invalid_prefix);

        // Alice cannot create an invite link for a prefix she doesn't admin.
        let unauthorized_response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation {
                        createInviteLink(
                            catalogPrefix: "notAlice/"
                            capability: read
                        ) { token }
                    }"#
                }),
                Some(&alice_token),
            )
            .await;

        insta::assert_json_snapshot!("create_unauthorized", unauthorized_response);

        // Invalid token returns error.
        let bad_token_response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation {
                        redeemInviteLink(
                            token: "00000000-0000-0000-0000-000000000000"
                        ) { catalogPrefix capability }
                    }"#
                }),
                Some(&bob_token),
            )
            .await;

        insta::assert_json_snapshot!("redeem_bad_token", bad_token_response);

        // Create a single-use invite and exhaust it.
        let create_response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation {
                        createInviteLink(
                            catalogPrefix: "aliceCo/"
                            capability: read
                            singleUse: true
                        ) { token }
                    }"#
                }),
                Some(&alice_token),
            )
            .await;

        let invite_token = create_response["data"]["createInviteLink"]["token"]
            .as_str()
            .unwrap();

        // First redemption succeeds (and deletes the row).
        let _: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        redeemInviteLink(token: $token) { catalogPrefix capability }
                    }"#,
                    "variables": { "token": invite_token }
                }),
                Some(&bob_token),
            )
            .await;

        // Second redemption fails (row was deleted).
        let exhausted_response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        redeemInviteLink(token: $token) { catalogPrefix capability }
                    }"#,
                    "variables": { "token": invite_token }
                }),
                Some(&bob_token),
            )
            .await;

        insta::assert_json_snapshot!("redeem_exhausted", exhausted_response);
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_delete_invite_link(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
        )
        .await;

        let alice_token = server.make_access_token(
            uuid::Uuid::from_bytes([0x11; 16]),
            Some("alice@example.test"),
        );

        sqlx::query("INSERT INTO auth.users (id, email) VALUES ('22222222-2222-2222-2222-222222222222', 'bob@example.test')")
            .execute(&pool)
            .await
            .unwrap();

        let bob_token =
            server.make_access_token(uuid::Uuid::from_bytes([0x22; 16]), Some("bob@example.test"));

        // Alice creates an invite link.
        let create_response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation {
                        createInviteLink(
                            catalogPrefix: "aliceCo/"
                            capability: read
                        ) { token }
                    }"#
                }),
                Some(&alice_token),
            )
            .await;

        let invite_token = create_response["data"]["createInviteLink"]["token"]
            .as_str()
            .unwrap();

        // Alice deletes the invite link.
        let delete_response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        deleteInviteLink(token: $token)
                    }"#,
                    "variables": { "token": invite_token }
                }),
                Some(&alice_token),
            )
            .await;

        insta::assert_json_snapshot!("delete_invite", delete_response);

        // Attempting to redeem the deleted link fails.
        let redeem_response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        redeemInviteLink(token: $token) { catalogPrefix capability }
                    }"#,
                    "variables": { "token": invite_token }
                }),
                Some(&bob_token),
            )
            .await;

        insta::assert_json_snapshot!("redeem_after_delete", redeem_response);

        // Bob cannot delete alice's invite links.
        let create_response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation {
                        createInviteLink(
                            catalogPrefix: "aliceCo/"
                            capability: read
                        ) { token }
                    }"#
                }),
                Some(&alice_token),
            )
            .await;

        let invite_token = create_response["data"]["createInviteLink"]["token"]
            .as_str()
            .unwrap();

        let unauthorized_delete: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        deleteInviteLink(token: $token)
                    }"#,
                    "variables": { "token": invite_token }
                }),
                Some(&bob_token),
            )
            .await;

        insta::assert_json_snapshot!("delete_unauthorized", unauthorized_delete);

        // Deleting a nonexistent token returns an error.
        let bad_delete: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation {
                        deleteInviteLink(
                            token: "00000000-0000-0000-0000-000000000000"
                        )
                    }"#
                }),
                Some(&alice_token),
            )
            .await;

        insta::assert_json_snapshot!("delete_bad_token", bad_delete);
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_invite_links_query(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
        )
        .await;

        let alice_token = server.make_access_token(
            uuid::Uuid::from_bytes([0x11; 16]),
            Some("alice@example.test"),
        );

        // Create several invite links with different capabilities and single_use settings.
        for (cap, single_use, detail) in [
            ("read", true, Some("read-only single-use")),
            ("write", false, Some("write multi-use")),
            ("admin", true, None),
        ] {
            let _: serde_json::Value = server
                .graphql(
                    &serde_json::json!({
                        "query": r#"
                        mutation($prefix: Prefix!, $capability: Capability!, $singleUse: Boolean!, $detail: String) {
                            createInviteLink(
                                catalogPrefix: $prefix
                                capability: $capability
                                singleUse: $singleUse
                                detail: $detail
                            ) { token }
                        }"#,
                        "variables": {
                            "prefix": "aliceCo/",
                            "capability": cap,
                            "singleUse": single_use,
                            "detail": detail,
                        }
                    }),
                    Some(&alice_token),
                )
                .await;
        }

        // List all invite links for aliceCo/.
        let list_response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    query {
                        inviteLinks(filter: { catalogPrefix: { startsWith: "aliceCo/" } }) {
                            edges {
                                node {
                                    catalogPrefix
                                    capability
                                    singleUse
                                    detail
                                }
                            }
                        }
                    }"#
                }),
                Some(&alice_token),
            )
            .await;

        // All three links should be returned. Mask tokens/timestamps but verify structure.
        let edges = list_response["data"]["inviteLinks"]["edges"]
            .as_array()
            .expect("should have edges");
        assert_eq!(edges.len(), 3, "should list all 3 invite links");

        // Filter to only single-use links.
        let filtered_response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    query {
                        inviteLinks(filter: { catalogPrefix: { startsWith: "aliceCo/" }, singleUse: { eq: true } }) {
                            edges {
                                node {
                                    catalogPrefix
                                    capability
                                    singleUse
                                    detail
                                }
                            }
                        }
                    }"#
                }),
                Some(&alice_token),
            )
            .await;

        let filtered_edges = filtered_response["data"]["inviteLinks"]["edges"]
            .as_array()
            .expect("should have edges");
        assert_eq!(
            filtered_edges.len(),
            2,
            "should list only 2 single-use links"
        );
        for edge in filtered_edges {
            assert_eq!(edge["node"]["singleUse"], true);
        }

        // Pagination: request first 2, then page forward.
        let page1: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    query {
                        inviteLinks(first: 2) {
                            edges {
                                cursor
                                node { capability }
                            }
                            pageInfo { hasNextPage hasPreviousPage }
                        }
                    }"#
                }),
                Some(&alice_token),
            )
            .await;

        let page1_edges = page1["data"]["inviteLinks"]["edges"]
            .as_array()
            .expect("should have edges");
        assert_eq!(page1_edges.len(), 2);
        assert_eq!(
            page1["data"]["inviteLinks"]["pageInfo"]["hasNextPage"],
            true
        );

        let last_cursor = page1_edges[1]["cursor"].as_str().unwrap();

        let page2: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    query($after: String) {
                        inviteLinks(first: 2, after: $after) {
                            edges {
                                node { capability }
                            }
                            pageInfo { hasNextPage hasPreviousPage }
                        }
                    }"#,
                    "variables": {
                        "after": last_cursor,
                    }
                }),
                Some(&alice_token),
            )
            .await;

        let page2_edges = page2["data"]["inviteLinks"]["edges"]
            .as_array()
            .expect("should have edges");
        assert_eq!(page2_edges.len(), 1);
        assert_eq!(
            page2["data"]["inviteLinks"]["pageInfo"]["hasNextPage"],
            false
        );
        assert_eq!(
            page2["data"]["inviteLinks"]["pageInfo"]["hasPreviousPage"],
            true
        );

        // Bob cannot list alice's invite links.
        sqlx::query("INSERT INTO auth.users (id, email) VALUES ('22222222-2222-2222-2222-222222222222', 'bob@example.test')")
            .execute(&pool)
            .await
            .unwrap();

        let bob_token =
            server.make_access_token(uuid::Uuid::from_bytes([0x22; 16]), Some("bob@example.test"));

        // Bob has no admin prefixes, so listing returns empty results.
        let bob_list: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    query {
                        inviteLinks(filter: { catalogPrefix: { startsWith: "aliceCo/" } }) {
                            edges { node { catalogPrefix } }
                        }
                    }"#
                }),
                Some(&bob_token),
            )
            .await;

        let bob_edges = bob_list["data"]["inviteLinks"]["edges"]
            .as_array()
            .expect("should have edges");
        assert_eq!(bob_edges.len(), 0, "bob should see no invite links");

        // Create an invite link under a sub-prefix to exercise the filter mechanism:
        // Alice has an admin grant on "aliceCo/", the filter is "aliceCo/data/", and
        // the invite link is at "aliceCo/data/invite/". The Rust filter includes the
        // "aliceCo/" grant (because "aliceCo/data/" starts with "aliceCo/") and the
        // SQL filter narrows to catalog_prefix ^@ "aliceCo/data/".
        let _: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($prefix: Prefix!, $capability: Capability!) {
                        createInviteLink(
                            catalogPrefix: $prefix
                            capability: $capability
                            singleUse: true
                        ) { token }
                    }"#,
                    "variables": {
                        "prefix": "aliceCo/data/invite/",
                        "capability": "write"
                    }
                }),
                Some(&alice_token),
            )
            .await;

        let sub_prefix_list: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    query {
                        inviteLinks(filter: { catalogPrefix: { startsWith: "aliceCo/data/" } }) {
                            edges { node { catalogPrefix } }
                        }
                    }"#
                }),
                Some(&alice_token),
            )
            .await;

        let sub_prefix_edges = sub_prefix_list["data"]["inviteLinks"]["edges"]
            .as_array()
            .expect("should have edges");
        assert_eq!(
            sub_prefix_edges.len(),
            1,
            "sub-prefix filter returns the invite link under aliceCo/data/"
        );
        assert_eq!(
            sub_prefix_edges[0]["node"]["catalogPrefix"],
            "aliceCo/data/invite/"
        );

        // Complementary scenario: filter prefix is a parent of the grant.
        // User grant is "aliceCo/", filter is "alice" — the grant starts with
        // the filter, so it's included, and all invite links under "aliceCo/"
        // are returned (the original 3 plus the one at "aliceCo/data/invite/").
        let parent_filter_list: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    query {
                        inviteLinks(filter: { catalogPrefix: { startsWith: "alice" } }) {
                            edges { node { catalogPrefix } }
                        }
                    }"#
                }),
                Some(&alice_token),
            )
            .await;

        let parent_filter_edges = parent_filter_list["data"]["inviteLinks"]["edges"]
            .as_array()
            .expect("should have edges");
        assert_eq!(
            parent_filter_edges.len(),
            4,
            "parent prefix filter returns all invite links under the grant"
        );

        // `in` matches an exact set of prefixes. Helper: run an `in` filter and
        // return the count of returned links, asserting no GraphQL errors.
        async fn in_filter_count(
            server: &test_server::TestServer,
            token: &str,
            prefixes: serde_json::Value,
        ) -> usize {
            let response: serde_json::Value = server
                .graphql(
                    &serde_json::json!({
                        "query": r#"
                        query($in: [String!]) {
                            inviteLinks(filter: { catalogPrefix: { in: $in } }) {
                                edges { node { catalogPrefix } }
                            }
                        }"#,
                        "variables": { "in": prefixes },
                    }),
                    Some(token),
                )
                .await;
            assert!(
                response.get("errors").is_none(),
                "unexpected errors: {response}"
            );
            response["data"]["inviteLinks"]["edges"]
                .as_array()
                .expect("should have edges")
                .len()
        }

        // An exact `in` entry matches only links at exactly that prefix, not the
        // whole subtree — the three links created at "aliceCo/", but not the one
        // under "aliceCo/data/invite/".
        assert_eq!(
            in_filter_count(&server, &alice_token, serde_json::json!(["aliceCo/"])).await,
            3,
            "`in: [aliceCo/]` returns only the exact-prefix links"
        );

        // The sub-prefix entry is authorized because it descends from Alice's
        // "aliceCo/" admin grant (the retain keeps that grant), and the SQL
        // exact-match then selects just the one link under it.
        assert_eq!(
            in_filter_count(
                &server,
                &alice_token,
                serde_json::json!(["aliceCo/data/invite/"])
            )
            .await,
            1,
            "`in` narrows to an exact sub-prefix authorized via a broader grant"
        );

        // A cross-tenant entry Alice cannot admin is dropped rather than
        // widening scope, leaving no authorized prefixes and an empty result.
        assert_eq!(
            in_filter_count(&server, &alice_token, serde_json::json!(["otherCo/"])).await,
            0,
            "an unauthorized `in` entry is dropped, not honored"
        );

        // `startsWith` and `in` are mutually exclusive prefix-scoping modes;
        // providing both is rejected rather than intersected.
        let both: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    query {
                        inviteLinks(filter: { catalogPrefix: { startsWith: "aliceCo/", in: ["aliceCo/"] } }) {
                            edges { node { catalogPrefix } }
                        }
                    }"#
                }),
                Some(&alice_token),
            )
            .await;
        assert!(
            both["errors"]
                .as_array()
                .is_some_and(|errors| !errors.is_empty()),
            "combining `startsWith` and `in` should be rejected: {both}"
        );

        // An empty `in` set is rejected at input validation.
        let empty_in: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    query {
                        inviteLinks(filter: { catalogPrefix: { in: [] } }) {
                            edges { node { catalogPrefix } }
                        }
                    }"#
                }),
                Some(&alice_token),
            )
            .await;
        assert!(
            empty_in["errors"]
                .as_array()
                .is_some_and(|errors| !errors.is_empty()),
            "empty `in` should be rejected: {empty_in}"
        );
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "sso_tenant"))
    )]
    async fn test_redeem_invite_sso_enforcement(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
        )
        .await;

        let alice_token =
            server.make_access_token(uuid::Uuid::from_bytes([0x11; 16]), Some("alice@acme.co"));
        let bob_token =
            server.make_access_token(uuid::Uuid::from_bytes([0x22; 16]), Some("bob@other.co"));
        let carol_token = server.make_access_token(
            uuid::Uuid::from_bytes([0x33; 16]),
            Some("carol@example.com"),
        );

        // The fixture's tenants are sent invoices, so they are paid without a
        // payment method.
        sqlx::query("UPDATE tenants SET collection_method = 'send_invoice'")
            .execute(&pool)
            .await
            .unwrap();

        // Alice (matching SSO) creates an invite link for acmeCo/.
        // The response should include ssoProviderId.
        let create_response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($prefix: Prefix!, $capability: Capability!) {
                        createInviteLink(
                            catalogPrefix: $prefix
                            capability: $capability
                            singleUse: false
                        ) { token ssoProviderId }
                    }"#,
                    "variables": {
                        "prefix": "acmeCo/",
                        "capability": "write"
                    }
                }),
                Some(&alice_token),
            )
            .await;

        let invite_token = create_response["data"]["createInviteLink"]["token"]
            .as_str()
            .expect("should have token");

        // ssoProviderId should be the acme provider UUID.
        assert_eq!(
            create_response["data"]["createInviteLink"]["ssoProviderId"],
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            "invite for SSO tenant should include ssoProviderId"
        );

        // Bob (SSO identity for a different provider) is rejected.
        let bob_redeem: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        redeemInviteLink(token: $token) { catalogPrefix capability }
                    }"#,
                    "variables": { "token": invite_token }
                }),
                Some(&bob_token),
            )
            .await;

        insta::assert_json_snapshot!("redeem_sso_wrong_provider", bob_redeem);

        // Carol (no SSO identity) is rejected.
        let carol_redeem: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        redeemInviteLink(token: $token) { catalogPrefix capability }
                    }"#,
                    "variables": { "token": invite_token }
                }),
                Some(&carol_token),
            )
            .await;

        insta::assert_json_snapshot!("redeem_sso_no_identity", carol_redeem);

        // Alice (matching SSO identity) succeeds.
        let alice_redeem: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        redeemInviteLink(token: $token) { catalogPrefix capability }
                    }"#,
                    "variables": { "token": invite_token }
                }),
                Some(&alice_token),
            )
            .await;

        insta::assert_json_snapshot!("redeem_sso_matching", alice_redeem);

        // Create an invite on openCo/ (no SSO) — Bob can redeem it.
        // Insert directly since Bob lacks admin on openCo.
        let open_token: uuid::Uuid = sqlx::query_scalar(
            "INSERT INTO internal.invite_links (catalog_prefix, capability, single_use) \
             VALUES ('openCo/', 'read', false) RETURNING token",
        )
        .fetch_one(&pool)
        .await
        .unwrap();

        let bob_open_redeem: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        redeemInviteLink(token: $token) { catalogPrefix capability }
                    }"#,
                    "variables": { "token": open_token }
                }),
                Some(&bob_token),
            )
            .await;

        insta::assert_json_snapshot!("redeem_no_sso_enforcement", bob_open_redeem);

        // Sub-prefix invite: acmeCo/production/ should still be covered by
        // the SSO enforcement on tenant acmeCo/.
        let sub_prefix_token: uuid::Uuid = sqlx::query_scalar(
            "INSERT INTO internal.invite_links (catalog_prefix, capability, single_use) \
             VALUES ('acmeCo/production/', 'read', false) RETURNING token",
        )
        .fetch_one(&pool)
        .await
        .unwrap();

        // Bob (wrong SSO provider) is rejected for the sub-prefix too.
        let bob_sub_prefix: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        redeemInviteLink(token: $token) { catalogPrefix capability }
                    }"#,
                    "variables": { "token": sub_prefix_token }
                }),
                Some(&bob_token),
            )
            .await;

        insta::assert_json_snapshot!("redeem_sso_sub_prefix_rejected", bob_sub_prefix);

        // Alice (matching SSO) succeeds for the sub-prefix.
        let alice_sub_prefix: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        redeemInviteLink(token: $token) { catalogPrefix capability }
                    }"#,
                    "variables": { "token": sub_prefix_token }
                }),
                Some(&alice_token),
            )
            .await;

        insta::assert_json_snapshot!("redeem_sso_sub_prefix_allowed", alice_sub_prefix);

        // Verify createInviteLink for a non-SSO tenant returns null ssoProviderId.
        // Alice already has admin on openCo/ via fixture.
        let open_create: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($prefix: Prefix!, $capability: Capability!) {
                        createInviteLink(
                            catalogPrefix: $prefix
                            capability: $capability
                        ) { token ssoProviderId }
                    }"#,
                    "variables": {
                        "prefix": "openCo/",
                        "capability": "read"
                    }
                }),
                Some(&alice_token),
            )
            .await;

        assert!(
            open_create["data"]["createInviteLink"]["ssoProviderId"].is_null(),
            "invite for non-SSO tenant should have null ssoProviderId"
        );

        // createInviteLink for a sub-prefix under an SSO tenant should still
        // return the tenant's ssoProviderId (the tenant lookup strips to the
        // root prefix before the first '/').
        let sub_create: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($prefix: Prefix!, $capability: Capability!) {
                        createInviteLink(
                            catalogPrefix: $prefix
                            capability: $capability
                        ) { token ssoProviderId }
                    }"#,
                    "variables": {
                        "prefix": "acmeCo/production/",
                        "capability": "read"
                    }
                }),
                Some(&alice_token),
            )
            .await;

        assert_eq!(
            sub_create["data"]["createInviteLink"]["ssoProviderId"],
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            "invite for sub-prefix under SSO tenant should include ssoProviderId"
        );

        // Single-use invite on SSO tenant: rejection should NOT consume the
        // invite. Create a single-use invite, have a non-SSO user attempt to
        // redeem it (rejected), then verify the matching SSO user can still
        // redeem it successfully.
        let single_use_create: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($prefix: Prefix!, $capability: Capability!) {
                        createInviteLink(
                            catalogPrefix: $prefix
                            capability: $capability
                            singleUse: true
                        ) { token }
                    }"#,
                    "variables": {
                        "prefix": "acmeCo/",
                        "capability": "read"
                    }
                }),
                Some(&alice_token),
            )
            .await;

        let single_use_token = single_use_create["data"]["createInviteLink"]["token"]
            .as_str()
            .expect("should have token");

        // Carol (no SSO identity) is rejected — invite should survive.
        let carol_single_use: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        redeemInviteLink(token: $token) { catalogPrefix capability }
                    }"#,
                    "variables": { "token": single_use_token }
                }),
                Some(&carol_token),
            )
            .await;

        assert!(
            carol_single_use["errors"].is_array(),
            "non-SSO user should be rejected for SSO tenant single-use invite"
        );

        // Alice (matching SSO) can still redeem the single-use invite,
        // proving the earlier rejection did not consume it.
        let alice_single_use: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    mutation($token: UUID!) {
                        redeemInviteLink(token: $token) { catalogPrefix capability }
                    }"#,
                    "variables": { "token": single_use_token }
                }),
                Some(&alice_token),
            )
            .await;

        assert!(
            alice_single_use["data"]["redeemInviteLink"]["catalogPrefix"]
                .as_str()
                .is_some(),
            "matching SSO user should redeem single-use invite after prior SSO rejection"
        );
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_invite_links_require_a_paid_tenant(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let provider = std::sync::Arc::new(crate::billing::InMemoryBillingProvider::new());
        provider.add_customer("aliceCo/", "cus_alice", None);
        let server = test_server::TestServer::start_with(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
            test_server::Options {
                billing_provider: Some(provider.clone()),
                ..Default::default()
            },
        )
        .await;
        let alice_token = server.make_access_token(
            uuid::Uuid::from_bytes([0x11; 16]),
            Some("alice@example.test"),
        );

        // Bob redeems a link that exists before the tenant is refused.
        sqlx::query("INSERT INTO auth.users (id, email) VALUES ('22222222-2222-2222-2222-222222222222', 'bob@example.test')")
            .execute(&pool)
            .await
            .unwrap();
        let bob_token =
            server.make_access_token(uuid::Uuid::from_bytes([0x22; 16]), Some("bob@example.test"));
        let existing_link: uuid::Uuid = sqlx::query_scalar(
            "INSERT INTO internal.invite_links (catalog_prefix, capability, single_use) VALUES ('aliceCo/data/', 'read', false) RETURNING token",
        )
        .fetch_one(&pool)
        .await
        .unwrap();

        // The error of a refused mutation, or the data of an accepted one.
        async fn outcome(
            server: &test_server::TestServer,
            token: &str,
            query: serde_json::Value,
        ) -> String {
            let response: serde_json::Value = server
                .graphql(&serde_json::json!({"query": query}), Some(token))
                .await;
            match response["errors"][0]["message"].as_str() {
                Some(message) => message.to_string(),
                None => response["data"].to_string(),
            }
        }
        let create = serde_json::json!(
            r#"mutation { createInviteLink(catalogPrefix: "aliceCo/data/", capability: read) { catalogPrefix } }"#
        );
        let redeem = serde_json::json!(format!(
            r#"mutation {{ redeemInviteLink(token: "{existing_link}") {{ catalogPrefix }} }}"#
        ));

        let set_payment_method = |payment_method: Option<&'static str>| {
            let provider = provider.clone();
            async move {
                crate::billing::BillingProvider::update_customer_default_payment_method(
                    provider.as_ref(),
                    &"cus_alice".parse().unwrap(),
                    payment_method,
                )
                .await
                .unwrap();
            }
        };

        // Each step changes aliceCo/ before Alice creates a link and Bob
        // redeems the existing one.
        let steps = [
            "INSERT INTO tenants (tenant) VALUES ('aliceCo/')",
            "UPDATE tenants SET stripe_customer_id = 'cus_alice' WHERE tenant = 'aliceCo/'",
            "UPDATE tenants SET collection_method = 'send_invoice' WHERE tenant = 'aliceCo/'",
            "UPDATE tenants SET collection_method = 'charge_default_payment_method', plan_kind = 'contract', payment_provider = 'stripe' WHERE tenant = 'aliceCo/'",
            "UPDATE tenants SET plan_kind = 'internal' WHERE tenant = 'aliceCo/'",
            "UPDATE tenants SET plan_kind = 'self_serve' WHERE tenant = 'aliceCo/'",
            "the customer sets a default payment method",
        ];
        let mut results = Vec::new();
        for step in steps {
            if step.starts_with("the customer") {
                set_payment_method(Some("pm_alice")).await;
            } else {
                sqlx::query(step).execute(&pool).await.unwrap();
            }
            results.push(serde_json::json!({
                "step": step,
                "create": outcome(&server, &alice_token, create.clone()).await,
                "redeem": outcome(&server, &bob_token, redeem.clone()).await,
            }));
        }

        insta::assert_json_snapshot!(results);
    }
}
