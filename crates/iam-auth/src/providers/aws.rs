use anyhow::Context;
use aws_sdk_sts::error::ProvideErrorMetadata;
use zeroize::Zeroize;

use crate::config::AWSConfig;
use crate::providers::gcp::google_sign_jwt;
use crate::tokens::AWSTokens;

/// Generate AWS temporary credentials using STS AssumeRoleWithWebIdentity
pub async fn generate_tokens(config: &AWSConfig, task_name: &str) -> anyhow::Result<AWSTokens> {
    use aws_config::Region;

    // Step 1: Sign JWT using Google's signJWT API with task_name as subject
    let mut signed_jwt = google_sign_jwt(task_name, task_name, &config.aws_role_arn).await?;

    // Step 2: Use the signed JWT with AssumeRoleWithWebIdentity
    let aws_config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(Region::new(config.aws_region.clone()))
        .load()
        .await;

    let sts_client = aws_sdk_sts::Client::new(&aws_config);

    let assume_role_request = sts_client
        .assume_role_with_web_identity()
        .role_arn(&config.aws_role_arn)
        .role_session_name(&format!(
            "flow.{}@{}",
            truncate_task_name(task_name),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs()
        ))
        .duration_seconds(12 * 3600) // 12 hour maximum duration for connectors
        .web_identity_token(&signed_jwt);

    let response = match assume_role_request.send().await {
        Ok(response) => response,
        Err(e) => anyhow::bail!(
            "failed to assume AWS role with web identity {} ({}): {}",
            config.aws_role_arn,
            e.code().unwrap_or_default(),
            e.message().unwrap_or_default()
        ),
    };

    signed_jwt.zeroize();

    let credentials = response
        .credentials()
        .context("no credentials returned from STS AssumeRoleWithWebIdentity")?;

    let expires_at = std::time::SystemTime::try_from(*credentials.expiration())
        .context("STS credential expiration is not a valid timestamp")?;

    Ok(AWSTokens {
        access_key_id: credentials.access_key_id().to_string(),
        secret_access_key: credentials.secret_access_key().to_string(),
        session_token: credentials.session_token().to_string(),
        expires_at,
    })
}

/// Sanitize and truncate `task_name` to fit within an AWS role session name.
/// Session names are at most 64 chars and must match `[\w+=,.@-]*`.
/// They're formatted as "flow.{task_name}@{timestamp}", leaving 48 bytes for the task name.
fn truncate_task_name(task_name: &str) -> String {
    let sanitized = task_name.replace('/', ".");
    if sanitized.len() <= 48 {
        return sanitized;
    }
    // Round up to a char boundary: `len() - 48` may fall inside a multi-byte character.
    let start = sanitized.ceil_char_boundary(sanitized.len() - 48);
    sanitized[start..].to_string()
}

#[cfg(test)]
mod tests {
    #[test]
    fn test_truncate_task_name() {
        let cases = [
            // A short name is kept whole.
            "acmeCo/orders",
            // A long name keeps its last 48 bytes.
            "acmeCo/a-long-prefix/another-long-prefix/source-postgres/orders",
            // The 48 byte cut falls inside of `é`, which is dropped.
            "acmeCo/é/another-long-prefix/source-postgres/orders-v10",
        ];
        insta::assert_debug_snapshot!(cases.map(super::truncate_task_name), @r#"
        [
            "acmeCo.orders",
            "refix.another-long-prefix.source-postgres.orders",
            ".another-long-prefix.source-postgres.orders-v10",
        ]
        "#);
    }
}
