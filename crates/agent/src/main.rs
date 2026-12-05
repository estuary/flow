#![recursion_limit = "256"] // Rust 1.94 fails to compile agent without this
// Links in the allocator crate, which sets the global allocator to jemalloc
extern crate allocator;

use anyhow::Context;
use axum::http;
use clap::Parser;
use control_plane_api::{App, publications::Publisher};
use futures::FutureExt;
use sqlx::{ConnectOptions, Connection};
use std::sync::Arc;

/// Agent is a daemon which runs server-side tasks of the Flow control-plane.
#[derive(derive_more::Debug, Parser)]
#[clap(author, version, about, long_about = None)]
struct Args {
    /// URL of the postgres database.
    #[debug(skip)]
    #[clap(
        long = "database",
        env = "DATABASE_URL",
        default_value = "postgres://flow:flow@127.0.0.1:5432/control_development"
    )]
    database_url: url::Url,
    /// Path to CA certificate of the database.
    #[clap(long = "database-ca", env = "DATABASE_CA")]
    database_ca: Option<String>,
    /// URL endpoint into which build database are placed.
    #[clap(long = "builds-root", env = "BUILDS_ROOT")]
    builds_root: url::Url,
    /// Email address of user which provisions and maintains tenant accounts.
    #[clap(long = "accounts-email", default_value = "support@estuary.dev")]
    accounts_email: String,
    /// The port to listen on for API requests.
    #[clap(long, default_value = "8080", env = "API_PORT")]
    api_port: u16,
    /// Stripe secret API key. When provided, the billing GraphQL queries and
    /// mutations that interact with Stripe are enabled. Without this, those
    /// operations return an error indicating billing is not configured.
    #[debug(skip)]
    #[clap(long = "stripe-api-key", env = "STRIPE_API_KEY")]
    stripe_api_key: Option<String>,
    #[command(flatten)]
    sandboxes: control_plane_api::sandboxes::Config,
    /// Signing secret for verifying inbound Stripe webhook deliveries. When
    /// unset, the Stripe webhook endpoint fails closed. Intentionally has no
    /// default: production must set it explicitly, and never silently falls back
    /// to the source-tree dev fixture.
    #[debug(skip)]
    #[clap(long = "stripe-webhook-secret", env = "STRIPE_WEBHOOK_SECRET")]
    stripe_webhook_secret: Option<String>,
    /// Optional control-plane OAuth service.
    #[debug(skip)]
    #[command(flatten)]
    oauth_config: Option<control_plane_api::server::public::oauth::Config>,
    /// Whether to serve job handlers within this agent instance.
    #[clap(long = "serve-handlers", env = "SERVE_HANDLERS")]
    serve_handlers: bool,
    /// Origin to allow in CORS contexts. May be specified multiple times.
    #[clap(long = "allow-origin")]
    allow_origin: Vec<String>,
    /// Maximum number of concurrent controller automations to run.
    /// The default value of 0 disables running controller automations.
    /// Otherwise, --sandbox-provider and --sandbox-snapshots-root are required.
    #[clap(
        long = "controller-max-jobs",
        env = "CONTROLLER_MAX_JOBS",
        default_value = "0"
    )]
    max_automations: u32,
    /// Interval between polls for dequeue-able tasks when otherwise idle.
    #[clap(
        long = "dequeue-interval",
        env = "CONTROLLER_DEQUEUE_INTERVAL",
        default_value = "5s"
    )]
    #[arg(value_parser = humantime::parse_duration)]
    dequeue_interval: std::time::Duration,
    /// Interval before a running task poll is presumed to have failed.
    /// Tasks updated their heartbeats every half of this interval.
    #[clap(
        long = "heartbeat-timeout",
        env = "CONTROLLER_HEARTBEAT_TIMEOUT",
        default_value = "300s"
    )]
    #[arg(value_parser = humantime::parse_duration)]
    heartbeat_timeout: std::time::Duration,

    #[clap(long = "log-format", env = "LOG_FORMAT", default_value = "json")]
    log_format: LogFormat,

    /// Probability of running an auto-discover when one is due, expressed as a
    /// decimal value between 0 and 1. 1 means a 100% chance of running an
    /// auto-discover when one is due, and 0 disables auto-discovers completely.
    /// This is intended to allow globally throttling down our overall rate of
    /// auto-discover tasks, or to disable them entirely.
    #[clap(
        long = "auto-discover-probability",
        env = "AUTO_DISCOVER_PROBABILITY",
        default_value = "1.0"
    )]
    auto_discover_probability: f64,

    /// Minimum duration between two controller-initiated publications of
    /// the same live spec. This is used to maintain overall system performance
    /// in the face of bursty demands that get placed on our automation.
    #[clap(
        long = "controller-publication-cooldown",
        env = "CONTROLLER_PUBLICATION_COOLDOWN",
        default_value = "0s"
    )]
    #[arg(value_parser = humantime::parse_duration)]
    controller_publication_cooldown: std::time::Duration,

    /// Whether to serve the alert notifcations handler. Set to false (default)
    /// to disable the automations job that sends alert notifications. Note that
    /// there's a separate way to disable sending emails, by setting
    /// `RESEND_API_KEY=''`. Disabling via this flag will prevent the alert
    /// notifications handlers from ever running, giving us a means of pausing
    /// the sending of alert notifications and resuming later.
    #[clap(long, env, default_value = "false")]
    serve_alert_notifications: bool,

    /// Optional api key for sending alert notification emails via resend. If
    /// not provided, then sending alert emails will be disabled, and any alert
    /// emails that would be sent will instead be logged as warnings.
    #[debug(skip)]
    #[clap(
        long,
        env,
        requires = "email_from_address",
        requires = "email_reply_to_address"
    )]
    resend_api_key: Option<String>,

    /// Sender address for any emails that we send
    #[clap(long, env)]
    email_from_address: Option<String>,

    /// Reply-to address for any emails that we send
    #[clap(long, env)]
    email_reply_to_address: Option<String>,

    /// Base URL of the agent API, which sandboxes pass to flowctl.
    #[clap(
        long = "agent-url",
        env = "FLOW_AGENT_URL",
        default_value = flow_client_next::DEFAULT_AGENT_URL.as_str()
    )]
    agent_url: url::Url,
    /// Base URL of the dashboard UI, which alert emails link to and sandboxes
    /// pass to flowctl. Defaults to production.
    #[clap(long = "dashboard-url", env = "FLOW_DASHBOARD_URL")]
    dashboard_url: Option<url::Url>,
    /// Base URL of the config-encryption service, which sandboxes pass to
    /// flowctl.
    #[clap(
        long = "config-encryption-url",
        env = "FLOW_CONFIG_ENCRYPTION_URL",
        default_value = flow_client_next::DEFAULT_CONFIG_ENCRYPTION_URL.as_str()
    )]
    config_encryption_url: url::Url,

    // TRANSITIONAL(flow-url-names): legacy name of `dashboard_url`.
    #[clap(long = "dashboard-base-url", env = "DASHBOARD_BASE_URL", hide = true)]
    legacy_dashboard_base_url: Option<url::Url>,

    /// When `true`, any *newly-created* capture without an explicit
    /// `enable-runtime-v2` shard flag is published onto runtime v2. Existing
    /// captures are unaffected, and an explicit per-task flag always takes
    /// precedence.
    #[clap(long, env = "RUNTIME_V2_NEW_CAPTURES", default_value = "false")]
    runtime_v2_new_captures: bool,

    /// When `true`, any *newly-created* materialization without an explicit
    /// `enable-runtime-v2` shard flag is published onto runtime v2. Existing
    /// materializations are unaffected, and an explicit per-task flag always
    /// takes precedence.
    #[clap(long, env = "RUNTIME_V2_NEW_MATERIALIZATIONS", default_value = "false")]
    runtime_v2_new_materializations: bool,

    /// When `true`, any *newly-created* derivation without an explicit
    /// `enable-runtime-v2` shard flag is published onto runtime v2. Existing
    /// derivations are unaffected, and an explicit per-task flag always takes
    /// precedence.
    #[clap(long, env = "RUNTIME_V2_NEW_DERIVATIONS", default_value = "false")]
    runtime_v2_new_derivations: bool,

    /// When `true`, any derivation that a user publication creates or updates
    /// without an explicit `enable-runtime-v2` shard flag is published onto
    /// runtime v2. An update keeps the live task's explicit flag, if it has one.
    #[clap(long, env = "RUNTIME_V2_ALL_DERIVATIONS", default_value = "false")]
    runtime_v2_all_derivations: bool,

    /// Required BigTable configuration for controller and GraphQL stats.
    #[command(flatten)]
    catalog_stats_config: control_plane_api::catalog_stats::CatalogStatsConfig,

    #[command(flatten)]
    controller_config: agent::controllers::ControllerConfig,
}

#[derive(Debug, Clone, Copy, PartialEq, clap::ValueEnum)]
enum LogFormat {
    Text,
    Json,
}

fn main() -> Result<(), anyhow::Error> {
    // Required in order for libraries to use `rustls` for TLS.
    // See: https://docs.rs/rustls/latest/rustls/crypto/struct.CryptoProvider.html
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("failed to install default crypto provider");

    let args = Args::parse();

    // Use reasonable defaults for printing structured logs to stderr.
    let builder = tracing_subscriber::FmtSubscriber::builder()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env());
    if args.log_format == LogFormat::Json {
        tracing::subscriber::set_global_default(builder.json().finish())
            .expect("setting tracing default failed");
    } else {
        let no_color = matches!(std::env::var("NO_COLOR"), Ok(v) if v == "1");
        tracing::subscriber::set_global_default(builder.with_ansi(!no_color).finish())
            .expect("setting tracing default failed");
    };
    tracing::info!(?args, "started!");

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    let task = runtime.spawn(async move { async_main(args).await });
    let result = runtime.block_on(task);

    tracing::info!(?result, "main function completed, shutting down runtime");
    runtime.shutdown_timeout(std::time::Duration::from_secs(5));
    result?
}

async fn async_main(args: Args) -> Result<(), anyhow::Error> {
    // The HOSTNAME variable will be set to the name of the pod in k8s
    let application_name = std::env::var("HOSTNAME").unwrap_or_else(|_| "agent".to_string());
    let pg_options = args
        .database_url
        .as_str()
        .parse::<sqlx::postgres::PgConnectOptions>()
        .context("parsing database URL")?
        .application_name(&application_name)
        .log_slow_statements(
            tracing::log::LevelFilter::Warn,
            std::time::Duration::from_secs(10),
        );

    // If a database CA was provided, require that we use TLS with full cert verification.
    let pg_options = if let Some(ca) = &args.database_ca {
        pg_options
            .ssl_mode(sqlx::postgres::PgSslMode::VerifyFull)
            .ssl_root_cert(ca)
    } else {
        // Otherwise, prefer TLS but don't require it.
        pg_options.ssl_mode(sqlx::postgres::PgSslMode::Prefer)
    };

    let pg_pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(std::time::Duration::from_secs(5))
        .after_release(|conn, meta| {
            let fut = async move {
                let r = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    conn.ping()
                });
                if let Err(err) = r.await {
                    tracing::warn!(error = ?err, conn_meta = ?meta, "connection was put back in a bad state, removing from the pool");
                    Ok(false)
                } else {
                    Ok(true) // connection is good
                }
            };
            fut.boxed()
        })
        .connect_lazy_with(pg_options);

    // Periodically log information about the connection pool to aid in debugging.
    let pool_copy = pg_pool.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(120));
        loop {
            interval.tick().await;
            let total_connections = pool_copy.size();
            let idle_connections = pool_copy.num_idle();
            tracing::info!(
                total_connections,
                idle_connections,
                "db connection pool stats"
            );
        }
    });

    // A fresh Cloud Run instance with direct VPC egress can take tens of seconds
    // before its network interface passes outbound traffic. Retry transient
    // failures of this first query against a generous deadline, rather than
    // raising the pool's acquire_timeout, which also bounds request-path
    // acquires at runtime. Non-transient errors (bad credentials, TLS or query
    // failures) exit immediately so that misconfiguration surfaces fast.
    let startup_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
    let system_user_id = loop {
        match control_plane_api::get_user_id_for_email(&args.accounts_email, &pg_pool).await {
            Ok(user_id) => break user_id,
            Err(err @ (sqlx::Error::PoolTimedOut | sqlx::Error::Io(_)))
                if tokio::time::Instant::now() < startup_deadline =>
            {
                tracing::warn!(error = ?err, "initial database query failed; retrying");
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
            Err(err) => {
                return Err(anyhow::Error::new(err).context("querying for agent user id"));
            }
        }
    };
    let jwt_secret: String =
        std::env::var("CONTROL_PLANE_JWT_SECRET").context("missing CONTROL_PLANE_JWT_SECRET")?;

    // Start a logs sink into which agent loops may stream logs.
    let (logs_tx, logs_rx) = tokio::sync::mpsc::channel(8192);
    let logs_sink = control_plane_api::logs::serve_sink(pg_pool.clone(), logs_rx);
    let logs_sink = async move { anyhow::Result::Ok(logs_sink.await?) };

    let connector_factory =
        Arc::new(control_plane_api::connectors::ControlPlaneConnectorFactory::new(logs_tx.clone()));
    let discover_handler =
        control_plane_api::discovers::DiscoverHandler::new(connector_factory.clone());

    let builder = control_plane_api::publications::builds::new_builder(connector_factory.clone());
    let publisher = Publisher::new(
        &args.builds_root,
        &logs_tx,
        pg_pool.clone(),
        agent::id_generator::with_random_shard(),
        builder,
    );

    // Share-able future which completes when the agent should exit.
    // Cloud Run and Kubernetes signal shutdown with SIGTERM; SIGINT covers
    // interactive use.
    let shutdown = async {
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = sigterm.recv() => {},
        }
    }
    .shared();

    // Create the snapshot source and start the refresh loop.
    // Snapshot fetches retry internally forever, so a persistent failure (a
    // broken query, sops / KMS breakage) would otherwise hang here with the
    // port unbound and nothing logged at error level. Bound the wait so that
    // startup fails visibly, and fits within Cloud Run's 240s startup probe
    // window even after the database retry budget above.
    let snapshot_source = control_plane_api::snapshot::PgSnapshotSource::new(pg_pool.clone());
    let snapshot_watch = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        tokens::watch(snapshot_source).ready_owned(),
    )
    .await
    .context("timed out fetching the initial authorization snapshot")?;

    let controller_publication_cooldown =
        chrono::Duration::from_std(args.controller_publication_cooldown)?;
    let alert_config_defaults = args.controller_config.alert_config_defaults();
    let catalog_stats =
        control_plane_api::catalog_stats::connect(args.catalog_stats_config).await?;
    let control_plane = agent::PGControlPlane::new(
        pg_pool.clone(),
        system_user_id,
        publisher.clone(),
        discover_handler.clone(),
        logs_tx.clone(),
        snapshot_watch.clone(),
        args.auto_discover_probability,
        controller_publication_cooldown,
        args.controller_config,
        catalog_stats.clone(),
    );

    let billing_provider: Option<Arc<dyn control_plane_api::billing::BillingProvider>> =
        args.stripe_api_key.map(|api_key| {
            Arc::new(control_plane_api::billing::StripeBillingProvider::new(
                api_key,
            )) as Arc<dyn control_plane_api::billing::BillingProvider>
        });
    let tenant_controller_billing_provider = billing_provider.clone();
    let tenant_controller_catalog_stats = catalog_stats.clone();

    // TRANSITIONAL(flow-url-names): DASHBOARD_BASE_URL is accepted until
    // deployments use FLOW_DASHBOARD_URL.
    if args.legacy_dashboard_base_url.is_some() {
        tracing::warn!("DASHBOARD_BASE_URL is deprecated: use FLOW_DASHBOARD_URL");
    }
    let dashboard_url = (args.dashboard_url)
        .or(args.legacy_dashboard_base_url)
        .unwrap_or_else(|| flow_client_next::DEFAULT_DASHBOARD_URL.clone());

    let sandbox_idle_timeout = args.sandboxes.idle_timeout;
    let (sandbox_providers, sandbox_snapshots) =
        control_plane_api::sandboxes::Providers::from_config(
            args.sandboxes,
            &args.agent_url,
            &dashboard_url,
            &args.config_encryption_url,
        )?;
    let sandbox_providers = Arc::new(sandbox_providers);
    let mut api_app = App::new(
        agent::id_generator::with_random_shard(),
        billing_provider,
        Some(catalog_stats),
        dashboard_url.clone(),
        jwt_secret.as_bytes(),
        pg_pool.clone(),
        publisher.clone(),
        snapshot_watch.clone(),
        sandbox_providers.clone(),
        args.stripe_webhook_secret,
    );
    if let Some(config) = args.oauth_config {
        config.validate()?;
        api_app.oauth = Some(Arc::new(config));
    }
    let api_app = Arc::new(api_app);
    let api_router = control_plane_api::build_router(
        api_app.clone(),
        &args.allow_origin,
        alert_config_defaults,
    )?;

    let automations_fut = if args.max_automations > 0 {
        let connector_tags_executor =
            agent::TagExecutor::new(connector_factory, snapshot_watch.clone());
        let mut automations_server = automations::Server::new()
            .register(agent::controllers::LiveSpecControllerExecutor::new(
                control_plane,
            ))
            .register(agent::publications::PublicationsExecutor {
                publisher,
                pg_pool: pg_pool.clone(),
                snapshot_watch: snapshot_watch.clone(),
                runtime_v2_new_captures: args.runtime_v2_new_captures,
                runtime_v2_new_materializations: args.runtime_v2_new_materializations,
                runtime_v2_new_derivations: args.runtime_v2_new_derivations,
                runtime_v2_all_derivations: args.runtime_v2_all_derivations,
            })
            .register(agent::DiscoverExecutor {
                handler: discover_handler,
                snapshot_watch: snapshot_watch.clone(),
            })
            .register(connector_tags_executor)
            .register(migrate::automation::MigrationExecutor { snapshot_watch })
            .register(agent::tenant_controller::TenantController::new(
                tenant_controller_billing_provider,
                tenant_controller_catalog_stats,
            ));

        // Every agent which runs automations runs sandbox controllers.
        anyhow::ensure!(
            sandbox_providers.default_provider().is_some(),
            "--controller-max-jobs requires --sandbox-provider"
        );
        let Some(sandbox_snapshots) = sandbox_snapshots else {
            anyhow::bail!("--controller-max-jobs requires --sandbox-snapshots-root");
        };
        automations_server =
            automations_server.register(control_plane_api::sandboxes::controller::Controller {
                providers: sandbox_providers,
                snapshots: Arc::new(sandbox_snapshots),
                idle_timeout: sandbox_idle_timeout,
                probe_window: control_plane_api::sandboxes::controller::PROBE_WINDOW,
            });

        if args.serve_alert_notifications {
            let sender = if let Some(api_key) = &args.resend_api_key {
                // These two are required if api-key is provided, so clap should have ensured they are present
                let from_email = args
                    .email_from_address
                    .clone()
                    .expect("missing email-from-address");
                let reply_to_email = args
                    .email_reply_to_address
                    .clone()
                    .expect("missing email-reply-to-address");
                tracing::info!(%from_email, %reply_to_email, "Sending of alert emails is enabled");
                agent::alerts::Sender::resend(
                    api_key,
                    from_email,
                    reply_to_email,
                    new_http_client()?,
                )
            } else {
                // Hopefully this is a local env
                tracing::warn!("Sending of alert emails is disabled");
                agent::alerts::Sender::Disabled
            };
            let alert_notifications =
                agent::alerts::AlertNotifications::new(dashboard_url.as_str(), sender)?;
            automations_server = automations_server.register(alert_notifications);
        }

        automations_server
            .serve(
                args.max_automations,
                pg_pool.clone(),
                args.dequeue_interval,
                args.heartbeat_timeout,
                shutdown.clone(),
            )
            .map(|()| anyhow::Result::<()>::Ok(()))
            .boxed()
    } else {
        futures::future::ready(Ok(())).boxed()
    };

    // Bind only now that the database is connected and we're able to serve.
    // Cloud Run's TCP startup probe gates traffic on this port being open:
    // binding earlier routes requests to an instance that cannot yet serve them.
    let api_listener = tokio::net::TcpListener::bind(format!("[::]:{}", args.api_port))
        .await
        .context("failed to bind server port")?;
    let api_server = axum::serve(api_listener, api_router).with_graceful_shutdown(shutdown.clone());
    let api_server = async move { anyhow::Result::Ok(api_server.await?) };

    std::mem::drop(logs_tx);

    // Don't join on the logs sink: it completes only once every sender clone
    // has dropped, and several are owned by locals of this function (App,
    // Publisher, and friends), so joining deadlocks the graceful-shutdown
    // path and the process must be SIGKILLed. Instead serve until shutdown,
    // surfacing an early sink failure as fatal, then give the sink a bounded
    // window to drain logs buffered in the channel before exiting.
    tokio::pin!(logs_sink);
    tokio::select! {
        result = async { tokio::try_join!(api_server, automations_fut) } => {
            let ((), ()) = result?;
        }
        result = &mut logs_sink => {
            return result.and(Err(anyhow::anyhow!("logs sink stopped while serving")));
        }
    }
    let _ = tokio::time::timeout(std::time::Duration::from_secs(5), logs_sink).await;

    Ok(())
}

/// Creates a new http client. We probably ought to use this same client in all/most
/// places in the app, but for now it's only use is just for sending alert notifications.
fn new_http_client() -> anyhow::Result<reqwest::Client> {
    let mut map = http::HeaderMap::new();
    let version = env!("CARGO_PKG_VERSION");
    let user_agent = format!("estuary-control-plane-agent:{version}");
    map.append(
        http::header::USER_AGENT,
        http::HeaderValue::from_str(&user_agent)?,
    );

    let c = reqwest::Client::builder().default_headers(map).build()?;
    Ok(c)
}
