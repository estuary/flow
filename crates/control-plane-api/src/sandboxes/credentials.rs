//! Credential approvals of `internal.sandbox_credentials`.
//!
//! An approval is consent, not a secret: under a name, for one sandbox, its
//! approver allows commands to act with the approver's authority narrowed by
//! capability and prefix masks, until `expires_at`. Any command of the sandbox
//! may name the credential, whatever its workspace. A command which names it
//! receives a token minted afresh from its caller's own credentials and the
//! approval's masks.

use anyhow::Context;

/// Bounds of an approval's duration, in minutes.
pub const DURATION_MINUTES: std::ops::RangeInclusive<i32> = 1..=480;

#[derive(Debug, Clone, PartialEq)]
pub struct Credential {
    /// Name of the credential within its sandbox.
    pub name: String,
    /// Capability bundles to which minted tokens are restricted.
    pub capability_mask: Vec<models::authz::CapabilityBundle>,
    /// Catalog prefixes to which minted tokens are restricted.
    pub prefix_mask: Vec<String>,
    /// User who approved the credential.
    pub approved_by: uuid::Uuid,
    /// When the approval lapses. No token is minted from it afterwards.
    pub expires_at: chrono::DateTime<chrono::Utc>,
}

/// Checks the arguments of an approval, except for its masks.
pub fn validate(name: &str, duration_minutes: i32) -> Result<(), String> {
    // Credential names follow the pattern of workspace names.
    if !sandbox_init::is_valid_workspace(name) {
        return Err(format!(
            "invalid credential name {name:?}: must match {}",
            sandbox_init::WORKSPACE_PATTERN
        ));
    }
    if !DURATION_MINUTES.contains(&duration_minutes) {
        return Err(format!(
            "durationMinutes must be between {} and {}, not {duration_minutes}",
            DURATION_MINUTES.start(),
            DURATION_MINUTES.end()
        ));
    }
    Ok(())
}

/// Returns the tenants which must have accepted the sandbox agreement before
/// tokens restricted to `prefix_mask` may be minted for sandbox commands.
///
/// Each prefix must be a catalog prefix. Data-plane prefixes under `ops/` are
/// limited to the public data planes (which need no consent) and the private
/// data planes of a tenant (which need the consent of that tenant).
pub fn consent_tenants(prefix_mask: &[String]) -> Result<Vec<String>, String> {
    models::authz::parse_prefix_mask(prefix_mask)?;
    let mut tenants = Vec::new();

    for prefix in prefix_mask {
        let parts: Vec<&str> = prefix.split('/').collect();

        if parts.starts_with(&["ops", "dp", "public"]) {
            continue;
        }
        if parts[0] != "ops" {
            tenants.push(format!("{}/", parts[0]));
            continue;
        }
        // `parts` ends with an empty part, so a tenant's private data planes
        // have at least five.
        if !parts.starts_with(&["ops", "dp", "private"]) || parts.len() < 5 {
            return Err(format!(
                "Unsupported prefix {prefix:?}: use ops/dp/public/ or ops/dp/private/<tenant>/ for data-plane access."
            ));
        }
        tenants.push(format!("{}/", parts[3]));
    }
    tenants.sort();
    tenants.dedup();
    Ok(tenants)
}

/// Inserts the approval, replacing any of the same sandbox and name. It
/// expires `duration_minutes` from now.
pub async fn approve(
    pool: &sqlx::PgPool,
    sandbox_id: models::Id,
    name: &str,
    capability_mask: &[models::authz::CapabilityBundle],
    prefix_mask: &[String],
    approved_by: uuid::Uuid,
    duration_minutes: i32,
) -> anyhow::Result<Credential> {
    sqlx::query_as!(
        Credential,
        r#"
        insert into internal.sandbox_credentials (
            sandbox_id, name, capability_mask, prefix_mask, approved_by, expires_at
        )
        values ($1, $2, $3, $4, $5, now() + make_interval(mins => $6))
        on conflict (sandbox_id, name) do update set
            capability_mask = excluded.capability_mask,
            prefix_mask = excluded.prefix_mask,
            approved_by = excluded.approved_by,
            created_at = now(),
            expires_at = excluded.expires_at
        returning
            name,
            capability_mask as "capability_mask: Vec<models::authz::CapabilityBundle>",
            prefix_mask,
            approved_by,
            expires_at
        "#,
        sandbox_id as models::Id,
        name,
        capability_mask as &[models::authz::CapabilityBundle],
        prefix_mask,
        approved_by,
        duration_minutes,
    )
    .fetch_one(pool)
    .await
    .context("storing sandbox credential approval")
}

/// Fetches the approval of `name` for the sandbox, which may have expired.
pub async fn fetch(
    pool: &sqlx::PgPool,
    sandbox_id: models::Id,
    name: &str,
) -> anyhow::Result<Option<Credential>> {
    sqlx::query_as!(
        Credential,
        r#"
        select
            name,
            capability_mask as "capability_mask: Vec<models::authz::CapabilityBundle>",
            prefix_mask,
            approved_by,
            expires_at
        from internal.sandbox_credentials
        where sandbox_id = $1 and name = $2
        "#,
        sandbox_id as models::Id,
        name,
    )
    .fetch_optional(pool)
    .await
    .context("fetching sandbox credential approval")
}

#[cfg(test)]
mod test {
    #[test]
    fn test_consent_tenants() {
        let cases = [
            vec![],
            vec!["acmeCo/", "acmeCo/nested/", "otherCo/x/"],
            vec!["ops/dp/public/", "ops/dp/public/gcp-us-central1/"],
            vec!["ops/dp/private/acmeCo/", "ops/dp/private/otherCo/aws-eu/"],
            vec!["ops/"],
            vec!["ops/dp/"],
            vec!["ops/dp/private/"],
            vec!["ops/dp/publicX/"],
            vec!["ops/tasks/"],
            vec!["acmeCo"],
            vec![""],
            vec!["/"],
            vec!["acmeCo//"],
            vec!["/acmeCo/"],
            vec!["acme Co/"],
            vec!["acme*Co/"],
            vec!["äcme-Co_1.2/"],
        ];
        let outcomes: Vec<_> = cases
            .into_iter()
            .map(|mask| {
                let mask: Vec<String> = mask.into_iter().map(String::from).collect();
                let outcome = super::consent_tenants(&mask)
                    .map(|tenants| tenants.into_iter().collect::<Vec<_>>());
                (mask, outcome)
            })
            .collect();

        insta::assert_debug_snapshot!(outcomes);
    }

    #[test]
    fn test_validate() {
        let long = "a".repeat(64);
        let outcomes = [
            ("cred", 1),
            ("cred", 480),
            ("0cred-1_a", 60),
            ("Cred", 60),
            ("-cred", 60),
            (long.as_str(), 60),
            ("cred", 0),
            ("cred", 481),
        ]
        .map(|(name, minutes)| super::validate(name, minutes));

        insta::assert_debug_snapshot!(outcomes);
    }
}
