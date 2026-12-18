use sqlx::types::Uuid;

pub async fn upsert_user_grant(
    user: Uuid,
    prefix: &str,
    legacy_tier: models::authz::LegacyTier,
    detail: Option<String>,
    txn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> sqlx::Result<()> {
    sqlx::query!(
        r#"insert into user_grants (user_id, object_role, capability, detail)
          values ($1, $2, $3, $4)
        on conflict (user_id, object_role) do update set
          capability = $3,
          updated_at = now(),
          detail = $4
        where user_grants.capability < $3
        "#,
        user,
        prefix as &str,
        legacy_tier as models::authz::LegacyTier,
        detail as Option<String>,
    )
    .execute(&mut **txn)
    .await?;

    Ok(())
}

/// Upsert a user grant, unconditionally replacing the legacy tier and detail of
/// any existing grant. Unlike [`upsert_user_grant`], this does not guard against
/// downgrades: the supplied `legacy_tier` always wins.
pub async fn overwrite_user_grant(
    user: Uuid,
    prefix: &str,
    legacy_tier: models::authz::LegacyTier,
    detail: Option<String>,
    txn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> sqlx::Result<()> {
    sqlx::query!(
        r#"insert into user_grants (user_id, object_role, capability, detail)
          values ($1, $2, $3, $4)
        on conflict (user_id, object_role) do update set
          capability = $3,
          updated_at = now(),
          detail = $4
        "#,
        user,
        prefix as &str,
        legacy_tier as models::authz::LegacyTier,
        detail as Option<String>,
    )
    .execute(&mut **txn)
    .await?;

    Ok(())
}

/// A user_grant, with the profile of the user who holds it.
#[derive(Debug, Clone)]
pub struct UserGrantRow {
    pub id: models::Id,
    pub user_id: Uuid,
    pub email: Option<String>,
    pub full_name: Option<String>,
    pub avatar_url: Option<String>,
    pub prefix: models::Prefix,
    pub legacy_tier: models::authz::LegacyTier,
    /// Capability bundles the grant conveys: the equivalent bundle of its
    /// legacy tier, and its other bundles.
    pub capability_bundles: Vec<models::authz::CapabilityBundle>,
    pub detail: Option<String>,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub updated_at: chrono::DateTime<chrono::Utc>,
}

/// Fetch a page of user grants ordered by id, and whether more follow it.
/// A grant is included if its prefix is under one of `managed`, or if it is
/// held by `own_user_id`. `prefix_starts_with` and `prefix_in` narrow either.
pub async fn fetch_user_grants_page(
    pool: &sqlx::PgPool,
    managed: &[String],
    own_user_id: Option<Uuid>,
    prefix_starts_with: Option<&str>,
    prefix_in: Option<&[String]>,
    after: Option<models::Id>,
    limit: usize,
) -> sqlx::Result<(Vec<UserGrantRow>, bool)> {
    let mut rows = sqlx::query_as!(
        UserGrantRow,
        r#"
        SELECT
            g.id AS "id!: models::Id",
            g.user_id,
            u.email AS "email?: String",
            u.full_name AS "full_name?: String",
            u.avatar_url AS "avatar_url?: String",
            g.object_role AS "prefix!: models::Prefix",
            g.capability AS "legacy_tier!: models::authz::LegacyTier",
            g.bundles AS "capability_bundles!: Vec<models::authz::CapabilityBundle>",
            g.detail,
            g.created_at AS "created_at!: chrono::DateTime<chrono::Utc>",
            g.updated_at AS "updated_at!: chrono::DateTime<chrono::Utc>"
        FROM public.user_grants g
        LEFT JOIN internal.user_profiles u ON u.user_id = g.user_id
        WHERE g.id IN (
                SELECT m.id
                FROM unnest($1::text[]) p(prefix)
                -- Match grants whose prefix is under one of the managed prefixes
                JOIN public.user_grants m ON m.object_role::text ^@ p.prefix
                -- Include grants held by the caller's own user id
                UNION ALL
                SELECT o.id FROM public.user_grants o WHERE o.user_id = $2::uuid
              )
          AND ($3::text IS NULL OR g.object_role::text ^@ $3)
          AND ($4::text[] IS NULL OR g.object_role::text = ANY($4))
          AND ($5::flowid IS NULL OR g.id > $5::flowid)
        ORDER BY g.id
        LIMIT $6 + 1
        "#,
        managed,
        own_user_id,
        prefix_starts_with,
        prefix_in,
        after as Option<models::Id>,
        limit as i64,
    )
    .fetch_all(pool)
    .await?;

    let has_next = rows.len() > limit;
    rows.truncate(limit);

    for row in &mut rows {
        add_tier_bundle(row.legacy_tier, &mut row.capability_bundles);
    }
    Ok((rows, has_next))
}

/// A role_grant.
#[derive(Debug, Clone)]
pub struct RoleGrantRow {
    pub id: models::Id,
    pub subject_role: models::Prefix,
    pub object_role: models::Prefix,
    pub legacy_tier: models::authz::LegacyTier,
    /// Capability bundles the grant conveys: the equivalent bundle of its
    /// legacy tier, and its other bundles.
    pub capability_bundles: Vec<models::authz::CapabilityBundle>,
    pub detail: Option<String>,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub updated_at: chrono::DateTime<chrono::Utc>,
}

/// Fetch a page of role grants ordered by id, and whether more follow it.
/// A grant is included if its subject or object role is under one of
/// `managed`. `prefix_starts_with` and `prefix_in` narrow it to grants whose
/// subject or object role matches.
pub async fn fetch_role_grants_page(
    pool: &sqlx::PgPool,
    managed: &[String],
    prefix_starts_with: Option<&str>,
    prefix_in: Option<&[String]>,
    after: Option<models::Id>,
    limit: usize,
) -> sqlx::Result<(Vec<RoleGrantRow>, bool)> {
    let mut rows = sqlx::query_as!(
        RoleGrantRow,
        r#"
        SELECT
            g.id AS "id!: models::Id",
            g.subject_role AS "subject_role!: models::Prefix",
            g.object_role AS "object_role!: models::Prefix",
            g.capability AS "legacy_tier!: models::authz::LegacyTier",
            g.bundles AS "capability_bundles!: Vec<models::authz::CapabilityBundle>",
            g.detail,
            g.created_at AS "created_at!: chrono::DateTime<chrono::Utc>",
            g.updated_at AS "updated_at!: chrono::DateTime<chrono::Utc>"
        FROM public.role_grants g
        WHERE g.id IN (
                SELECT s.id
                FROM unnest($1::text[]) p(prefix)
                JOIN public.role_grants s ON s.subject_role::text ^@ p.prefix
                UNION ALL
                SELECT o.id
                FROM unnest($1::text[]) p(prefix)
                JOIN public.role_grants o ON o.object_role::text ^@ p.prefix
              )
          AND ($2::text IS NULL OR g.subject_role::text ^@ $2 OR g.object_role::text ^@ $2)
          AND ($3::text[] IS NULL OR g.subject_role::text = ANY($3) OR g.object_role::text = ANY($3))
          AND ($4::flowid IS NULL OR g.id > $4::flowid)
        ORDER BY g.id
        LIMIT $5 + 1
        "#,
        managed,
        prefix_starts_with,
        prefix_in,
        after as Option<models::Id>,
        limit as i64,
    )
    .fetch_all(pool)
    .await?;

    let has_next = rows.len() > limit;
    rows.truncate(limit);

    for row in &mut rows {
        add_tier_bundle(row.legacy_tier, &mut row.capability_bundles);
    }

    Ok((rows, has_next))
}

/// Puts the equivalent bundle of a grant's legacy tier first in its
/// `bundles`, unless they already include it, so that the bundles describe
/// all the grant conveys.
fn add_tier_bundle(
    legacy_tier: models::authz::LegacyTier,
    bundles: &mut Vec<models::authz::CapabilityBundle>,
) {
    if let Some(tier) = legacy_tier.bundle()
        && !bundles.contains(&tier)
    {
        bundles.insert(0, tier);
    }
}
