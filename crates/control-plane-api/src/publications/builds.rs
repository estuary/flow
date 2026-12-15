use crate::{connectors::ConnectorFactory, jobs, logs};
use anyhow::Context;
use models::Id;
use rand::RngCore;
use sqlx::types::Uuid;
use std::path;

#[async_trait::async_trait]
pub trait Builder: Send + Sync + std::fmt::Debug {
    async fn build(
        &self,
        snapshot: &crate::Snapshot,
        builds_root: &url::Url,
        draft: tables::DraftCatalog,
        live: tables::LiveCatalog,
        pub_id: Id,
        build_id: Id,
        tmpdir: &path::Path,
        logs_tx: logs::Tx,
        logs_token: sqlx::types::Uuid,
    ) -> anyhow::Result<build::Output>;
}

#[derive(Debug)]
pub struct BuilderImpl {
    connector_factory: std::sync::Arc<dyn ConnectorFactory>,
}

impl BuilderImpl {
    pub fn new(connector_factory: std::sync::Arc<dyn ConnectorFactory>) -> Self {
        Self { connector_factory }
    }
}

#[async_trait::async_trait]
impl Builder for BuilderImpl {
    async fn build(
        &self,
        snapshot: &crate::Snapshot,
        builds_root: &url::Url,
        draft: tables::DraftCatalog,
        live: tables::LiveCatalog,
        pub_id: Id,
        build_id: Id,
        tmpdir: &path::Path,
        logs_tx: logs::Tx,
        logs_token: sqlx::types::Uuid,
    ) -> anyhow::Result<build::Output> {
        let connectors = self
            .connector_factory
            .make_connectors(snapshot, "build", logs_token);
        // A collection may be placed in any data plane and still write to its
        // tenant's trial store, so resolve trial stores of all data planes.
        let trial_stores = crate::server::public::graphql::tenant::storage::trial_stores(
            snapshot
                .data_planes()
                .map(|plane| plane.data_plane_name.as_str()),
        );

        build_catalog(
            builds_root,
            draft,
            live,
            pub_id,
            build_id,
            tmpdir,
            logs_tx,
            logs_token,
            connectors.as_ref(),
            &trial_stores,
        )
        .await
    }
}

/// Create a new Builder instance
pub fn new_builder(connector_factory: std::sync::Arc<dyn ConnectorFactory>) -> Box<dyn Builder> {
    Box::new(BuilderImpl::new(connector_factory))
}

async fn build_catalog(
    builds_root: &url::Url,
    draft: tables::DraftCatalog,
    live: tables::LiveCatalog,
    pub_id: Id,
    build_id: Id,
    tmpdir: &path::Path,
    logs_tx: logs::Tx,
    logs_token: sqlx::types::Uuid,
    connectors: &validation::Connectors<'_>,
    trial_stores: &std::collections::BTreeSet<String>,
) -> anyhow::Result<build::Output> {
    // Stage the build database under a ./builds/ subdirectory of the working
    // temporary directory; it is uploaded to `builds_root` further below.
    let builds_dir = tmpdir.join("builds");
    std::fs::create_dir(&builds_dir).context("creating builds directory")?;
    tracing::debug!(?builds_dir, "using build directory");

    let build_id_str = build_id.to_string();
    let db_path = builds_dir.join(&build_id_str);
    let source = url::Url::parse("file:///flow.json").unwrap();

    // Generate a random initialization vector for the validation.
    // It's used to derive the redact salts and shard hostnames of tasks
    // which don't already have them.
    let mut init_vector: [u8; 16] = Default::default();
    rand::rng().fill_bytes(&mut init_vector);

    let built = validation::validate(
        pub_id,
        build_id,
        connectors,
        &draft,
        &live,
        true,  // Fail_fast.
        false, // Don't no-op capture validation.
        false, // Don't no-op derivation validation.
        false, // Don't no-op materialization validation.
        &init_vector,
        trial_stores,
    )
    .await;
    let output = build::Output { draft, live, built };

    // Persist the build before we do anything else.
    build::persist(
        proto_flow::flow::build_api::Config {
            build_db: db_path.to_string_lossy().to_string(),
            build_id: build_id_str.clone(),
            source: source.into(),
            source_type: proto_flow::flow::ContentType::Catalog as i32,
            ..Default::default()
        },
        &db_path,
        &output,
    )?;
    let dest_url = builds_root.join(&build_id_str)?;

    // The gsutil job needs to access the GOOGLE_APPLICATION_CREDENTIALS environment variable,
    // so we cannot use `jobs::run` here.
    let persist_job = jobs::run_without_removing_env(
        "persist",
        &logs_tx,
        logs_token,
        &mut if dest_url.scheme() == "file" {
            // Allow tests to run in environments without `gsutil`.
            let mut cmd = async_process::Command::new("cp");
            cmd.arg(&db_path).arg(dest_url.path());
            cmd
        } else {
            let mut cmd = async_process::Command::new("gsutil");
            cmd.arg("-q")
                .arg("cp")
                .arg(&db_path)
                .arg(dest_url.to_string());
            cmd
        },
    )
    .await
    .with_context(|| format!("persisting built sqlite DB {db_path:?}"))?;

    if !persist_job.success() {
        anyhow::bail!("persist of {db_path:?} exited with an error");
    }
    Ok(output)
}

/// Run a built catalog's tests, returning a `tables::Error` per test case that
/// failed — or that never ran because an earlier failure ended the run.
///
/// The test harness runs here in the agent, while each connector runs wherever
/// `connector_router` sends it. The publisher supplies a router which maps
/// derivations to their owning data planes.
///
/// Derivations execute as resident runtime-next sessions, split across two
/// shards to exercise multi-shard key routing. Connector and runtime logs stream
/// to the publication's job logs, gated by each task's own `shards: {logLevel}`.
/// A user who wants a derivation's debug output in their publication logs raises
/// that task's level.
pub async fn test_catalog(
    logs_token: Uuid,
    logs_tx: &logs::Tx,
    catalog: &build::Output,
    connector_router: std::sync::Arc<dyn proto_grpc::connector::Router>,
) -> anyhow::Result<tables::Errors> {
    let mut errors = tables::Errors::default();

    if catalog.built.built_tests.is_empty() {
        return Ok(errors);
    }

    // Stream ops logs to the publication's job logs under the "test" stream
    // name that existing log consumers already select on.
    let ops_handler = logs::ops_handler(logs_tx.clone(), "test".to_string(), logs_token);
    let options = catalog_tests::Options {
        connector_router,
        splits: 2, // Exercise multi-shard key routing.
        log_handler: std::sync::Arc::new(move |log: &ops::Log| {
            ::ops::LogHandler::log(&ops_handler, log)
        }),
        timeouts: catalog_tests::Timeouts::default(),
    };

    let results = catalog_tests::run_tests(&catalog.built, options)
        .await
        .context("running catalog tests")?;

    for outcome in &results.outcomes {
        let error = match &outcome.status {
            catalog_tests::TestStatus::Passed => continue,
            catalog_tests::TestStatus::Failed { error } => {
                anyhow::anyhow!("test {} failed:\n{error}", outcome.name)
            }
            // A case a preceding failure prevented from running is reported
            // too, so the publication never silently understates coverage.
            catalog_tests::TestStatus::NotRun { reason } => {
                anyhow::anyhow!("test {} was not run: {reason}", outcome.name)
            }
        };
        // The scope is the failing step's source URL with a JSON-pointer
        // fragment, so a failure anchors to the exact test step.
        let scope = url::Url::parse(&outcome.scope)
            .unwrap_or_else(|_| url::Url::parse("flow://publication/test").unwrap());
        errors.insert(tables::Error { error, scope });
    }

    Ok(errors)
}

/*
5y/o Abby walks in while Johnny's working in this code, he types / she reads:
Abigail!!!!

Your name is Abby. Kadabby. Bobaddy. Fi Fi Momaddy Abby.

Hey hey! Hey! Hey! Hey!

I love you!! Let's play together. Oh it's fun. I said "oh it's fun".
We are laughing! Together! I was scared of the audio book.
What was the book about?
It was dragons love tacos part 2.

Oh and was there a fire alarm in the audio book? Yes.

Is that what was scary ?  You still remember it.

I know you're not kidding my love.

I think it's time to get back in bed.
You need your rest and sleep.
Otherwise you'll be soooo sleepy tomorrow!

Good job!
You're an amazing reader.

Okay kiddo, I'll walk you back to bed. Let's do it!
*/
