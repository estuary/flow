use anyhow::Context as _;
use sha2::Digest as _;
use sqlx::{Connection as _, Executor as _, SqlSafeStr as _};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut db = sqlx::PgConnection::connect(&std::env::var("DATABASE_URL")?).await?;
    // Match the planner setting SQLx's online query macro uses to infer nullability.
    db.execute("SET plan_cache_mode = force_generic_plan")
        .await?;

    for path in std::env::args().skip(1) {
        let prepared: serde_json::Value = serde_json::from_slice(&std::fs::read(&path)?)?;
        let query = prepared["query"].as_str().context("missing prepared SQL")?;
        let hash = format!("{:x}", sha2::Sha256::digest(query));
        anyhow::ensure!(
            path.ends_with(&format!("/query-{hash}.json")),
            "query hash mismatch in {path}"
        );
        let description = db
            .describe(sqlx::AssertSqlSafe(query.to_owned()).into_sql_str())
            .await
            .with_context(|| format!("describing {path}"))?;
        let expected = serde_json::json!({
            "db_name": "PostgreSQL", "query": query, "hash": hash, "describe": description
        });
        anyhow::ensure!(
            expected == prepared,
            "{path} differs from the migrated schema; run mise run build:sqlx-prepare"
        );
    }
    Ok(())
}
