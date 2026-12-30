use clap::Parser;
use std::fmt::Debug;

mod alerts;
mod auth;
mod catalog;
mod collection;
pub mod config;
mod dataplane;
mod discover;
mod draft;
mod generate;
mod graphql;
mod live_spec;
mod local_connector;
pub mod local_specs;
mod ops;
mod output;
mod overlay;
mod poll;
pub mod raw;
mod secret;
mod shuffle_read;
pub mod task;
mod version;

use models::authorizations::ControlClaims;
use output::{Output, OutputType};

/// A command-line tool for working with Estuary.
#[derive(Debug, Parser)]
#[command(author, about, version, next_display_order = None)]
pub struct Cli {
    /// Configuration profile to use.
    ///
    /// Profile are distinct configurations of the `flowctl` tool, and are
    /// completely optional. Use multiple profiles to track multiple accounts
    /// or development endpoints.
    #[clap(long, default_value = "default", env = "FLOWCTL_PROFILE")]
    profile: String,
    /// Docker network used by locally-run connector images.
    #[clap(long = "network", global = true, default_value = "bridge")]
    connector_network: String,

    #[clap(subcommand)]
    cmd: Command,

    #[clap(flatten)]
    output: Output,
}

#[derive(Debug, clap::Subcommand)]
#[clap(rename_all = "kebab-case")]
pub enum Command {
    /// View and manage alert subscriptions and per-prefix alert configuration
    Alerts(alerts::Alerts),
    /// View and manage subscriptions to alerts and notifications.
    /// (Deprecated: use `flowctl alerts subscriptions` instead.)
    #[clap(hide = true)]
    AlertSubscriptions(alerts::subscriptions::AlertSubscriptions),
    /// Authenticate with Flow.
    Auth(auth::Auth),
    /// Work with the current Flow catalog.
    Catalog(catalog::Catalog),
    /// Work with Flow collections.
    Collections(collection::Collections),
    /// Discover capture bindings from an endpoint.
    ///
    /// Discover runs a discovery operation against a capture's endpoint,
    /// submitting the job to the control plane which runs it on a data-plane.
    /// The discovered bindings are then written to your local Flow catalog files.
    Discover(discover::Discover),
    /// Generate connector project files and implementation stubs.
    ///
    /// Generate loads your local Flow catalog source file and its imports,
    /// and selects the capture, derivation, or materialization given by --task.
    /// It writes stubs for the task's missing endpoint and resource configs.
    /// It then validates the task with its connector, which may connect to its
    /// endpoint. Any project files and supplemental type implementations
    /// the connector generates are written into the task's project directory,
    /// which is the directory of the specification file that defines it.
    ///
    /// The connector runs without a VMM sandbox or egress enforcement:
    /// flowctl ignores the task's `vmm` and `egress`.
    Generate(generate::Generate),
    /// Locally run and preview a capture, derivation, or materialization.
    ///
    /// Preview runs a temporary, local instance of your task.
    /// Capture tasks emit captured data to stdout.
    /// Derivations read documents from your source collections, run them
    /// through your derivation connector, and emit the results to stdout.
    /// Materializations read documents from your source collection and
    /// update the configured endpoint system.
    ///
    /// When reading live collection data, preview will process all of your
    /// historical source data and thereafter will emit ongoing updates.
    /// Or, derivations and materializations may alternatively provide a data
    /// --fixture of collection documents to derive or materialize, which is
    /// useful in automated testing contexts.
    ///
    /// Preview provides various knobs for tuning timeouts, simulating back
    /// pressure, and running multiple sessions to exercise connector resumption
    /// and crash recovery, which may be helpful when developing connectors.
    ///
    /// WARNING: previews of captures and materializations make live changes
    /// to their configured endpoints. Be sure that your task does not conflict
    /// or collide with a live task running in the Flow managed service.
    ///
    /// The connector runs without a VMM sandbox or egress enforcement:
    /// flowctl ignores the task's `vmm` and `egress`.
    // Still homed under `raw` while `crates/runtime-local` is in flight; see
    // the TODO on `raw::Command::PreviewNext`.
    Preview(raw::preview_next::Preview),
    /// Work with your Flow catalog drafts.
    ///
    /// Drafts are in-progress specifications which are not yet "live".
    /// They can be edited, developed, and tested while still a draft.
    /// Then when you're ready, publish your draft to make your changes live.
    Draft(draft::Draft),
    /// Read operational logs of your tasks (captures, derivations, and materializations).
    // Former name of `task logs`.
    #[clap(hide = true)]
    Logs(ops::Logs),
    /// Advanced, low-level, and experimental commands which are less common.
    Raw(raw::Advanced),
    /// Manage the secrets which your tasks draw credentials from.
    ///
    /// A secret is a named catalog entity which lives apart from the
    /// specifications that use it: a task names its secrets in a `secrets`
    /// stanza, and the runtime resolves them as it starts. The value itself
    /// is never part of a published specification.
    #[clap(name = "secret", alias = "secrets")]
    Secrets(secret::Secrets),
    /// Work with your running tasks (captures, derivations, and materializations).
    ///
    /// Read a task's logs, see the status of its shards, or connect to the
    /// network ports of its connector.
    Task(task::Task),
}

pub struct CliContext {
    /// Base PostgREST client carrying the public `apikey` header. The user's
    /// bearer token is applied per-request via `access_token()`.
    pg: postgrest::Postgrest,
    /// REST client for the control-plane agent API.
    rest: flow_client_next::rest::Client,
    /// Live, auto-refreshing watch of the user's access & refresh tokens.
    user_tokens: tokens::PendingWatch<flow_client_next::user_auth::UserToken>,
    /// Router shared by data-plane (journal/shard) clients.
    router: gazette::Router,
    /// Loaded configuration of the active profile (endpoints, tokens, selected draft).
    config: config::Config,
    /// Selected output format (table / JSON / YAML) for command results.
    output: output::Output,
    /// Tracks in-flight work units across local connector services and runtimes.
    registry: service_kit::Registry,
    /// Shared router for all locally-run connectors in this invocation.
    connector_router: std::sync::Arc<dyn proto_grpc::connector::Router>,
    /// Command which replaces this process, once flowctl is done and has
    /// persisted its configuration.
    exec: Option<std::process::Command>,
}

impl CliContext {
    /// Client of the profile's config-encryption service, which wraps and
    /// unwraps secrets.
    pub(crate) fn config_encryption_client(&self) -> flow_client_next::rest::Client {
        flow_client_next::rest::Client {
            base_url: self.config.get_config_encryption_url().clone(),
            http_client: self.rest.http_client.clone(),
        }
    }

    pub(crate) fn local_connector_router(
        &self,
    ) -> std::sync::Arc<dyn proto_grpc::connector::Router> {
        self.connector_router.clone()
    }

    fn write_all<I, T>(&mut self, items: I, table_alt: T::TableAlt) -> anyhow::Result<()>
    where
        T: output::CliOutput,
        I: IntoIterator<Item = T>,
    {
        match self.get_output_type() {
            OutputType::Json => output::print_json(items),
            OutputType::Yaml => output::print_yaml(items),
            OutputType::Table => output::print_table(table_alt, items),
        }
    }

    fn get_output_type(&mut self) -> OutputType {
        use crossterm::tty::IsTty;

        if let Some(ty) = self.output.output {
            ty
        } else {
            if std::io::stdout().is_tty() {
                OutputType::Table
            } else {
                OutputType::Yaml
            }
        }
    }

    /// The user's current access token from the live token watch, or None if
    /// the user is not authenticated.
    pub(crate) fn access_token(&self) -> Option<String> {
        self.user_tokens
            .watch()
            .token()
            .result()
            .ok()
            .and_then(|t| t.access_ref().map(str::to_string))
    }

    /// Parses the user access token and returns the deserialized claims.
    /// This does not check the validity of the token in any way. As long
    /// the claims can be deserialized, they will be returned as they are.
    fn require_control_claims(&self) -> anyhow::Result<ControlClaims> {
        let Some(token) = self.access_token() else {
            anyhow::bail!("you must be logged in in order to do this. Try `flowctl auth login`");
        };
        let claims = tokens::jwt::parse_unverified::<ControlClaims>(token.as_bytes())?
            .claims()
            .clone();
        Ok(claims)
    }
}

impl Cli {
    pub async fn run(&self, registry: service_kit::Registry) -> anyhow::Result<()> {
        let config = config::Config::load(&self.profile).await?;
        let output = self.output.clone();

        let pg = config.build_pg();
        let rest = config.build_rest();
        let router = gazette::Router::new("local");

        // An ambient FLOW_AUTH_TOKEN, if present, overrides the profile's stored
        // tokens. It's used but never persisted (it may still rotate in memory).
        let env_token = config::Config::env_user_token()?;

        // Resolve the watch's initial tokens, whether we may mint a new refresh
        // token (`may_create`, only when explicitly acquiring credentials), and
        // whether the tokens came from the environment (`from_env`, never
        // persisted).
        let (initial_tokens, may_create, from_env) = if let Command::Auth(auth) = &self.cmd
            && auth.acquires_credential()
        {
            // Reject an ambient FLOW_AUTH_TOKEN when acquiring credentials: on a
            // next invocation, it would silently shadow the credential that the
            // user is explicitly providing in this one.
            if env_token.is_some() {
                anyhow::bail!(
                    "FLOW_AUTH_TOKEN is set in your environment and would shadow the credentials you're establishing.\n\
                 Unset FLOW_AUTH_TOKEN and re-run."
                );
            }
            // Allow creation of a new refresh token from the acquired access token.
            (auth.acquire_credential(&config).await?, true, false)
        } else if let Some(env_token) = env_token {
            (env_token, false, true)
        } else {
            (
                flow_client_next::user_auth::UserToken {
                    access_token: config.user_access_token.clone(),
                    refresh_token: config.user_refresh_token.clone(),
                },
                false,
                false,
            )
        };

        // An expired restricted token is renewed by its issuer, not by
        // `flowctl auth login`.
        let restricted = initial_tokens
            .access_ref()
            .is_some_and(flow_client_next::user_auth::is_restricted);

        // Live, auto-refreshing user-token watch. If `may_create`, the watch
        // will establish a new refresh token. Otherwise, a bare access token is
        // surfaced as-is and allowed to expire, never minting a refresh token.
        let user_tokens = tokens::watch(flow_client_next::user_auth::UserTokenSource {
            rest: rest.clone(),
            tokens: initial_tokens,
            may_create,
        });

        // Force the first refresh (creates a refresh token from a bare access
        // token when establishing, or exchanges an existing refresh token),
        // then persist the result so even short-lived commands durably store a
        // freshly-created refresh token. Env-provided tokens are never persisted.
        let user_tokens_watch = user_tokens.clone().ready_owned().await;
        match user_tokens_watch.token().result() {
            Ok(tokens) if tokens.access_token.is_some() && !from_env => {
                config::Config::persist_tokens(&self.profile, tokens).await?;
            }
            // `auth` subcommands are how an anonymous user authenticates.
            Ok(tokens)
                if tokens.access_token.is_none() && !matches!(self.cmd, Command::Auth(_)) =>
            {
                tracing::warn!("You are not authenticated. Run `flowctl auth login` to login.");
            }
            Ok(_) => {} // Anonymous, or env-provided: nothing to persist.
            Err(status) if restricted && status.code() == tonic::Code::Unauthenticated => {
                anyhow::bail!(
                    "{}: request access again from its issuer, such as Estuary's MCP server",
                    status.message()
                )
            }
            Err(status) => anyhow::bail!(
                "Failed to authenticate (run `flowctl auth login`): {}",
                status.message()
            ),
        }

        // Observe token rotations and persist them to config as they happen,
        // rather than only at process exit. Important for single-use refresh
        // tokens, where a consumed-but-unsaved token would lock the user out.
        // Skipped for env-provided tokens, which must never reach the profile.
        let token_observer_stop = tokens::CancellationToken::new();
        let observer = if from_env {
            None
        } else {
            Some(tokio::spawn(persist_token_rotations(
                self.profile.clone(),
                user_tokens_watch.clone(),
                token_observer_stop.clone(),
            )))
        };

        // Locally-run connectors decrypt secrets under the user's authority.
        let connector_router =
            std::sync::Arc::new(local_connector::Router::new(runtime_local::local_router(
                self.connector_network.clone(),
                registry.clone(),
                std::sync::Arc::new(flow_client_next::secret_resolver::User::new(
                    flow_client_next::rest::Client {
                        base_url: config.get_config_encryption_url().clone(),
                        http_client: rest.http_client.clone(),
                    },
                    user_tokens.clone(),
                )),
            )));

        let mut context = CliContext {
            pg,
            rest,
            user_tokens,
            router,
            config,
            output,
            registry,
            connector_router,
            exec: None,
        };

        // The version check runs concurrently with the command, and only for a
        // person at a terminal. Agents and CI run without one, and some agent
        // sandboxes flag the request to GitHub.
        let version_check = std::io::IsTerminal::is_terminal(&std::io::stderr())
            .then(|| tokio::spawn(version::check_latest()));

        let result = match &self.cmd {
            Command::Alerts(alerts) => alerts.run(&mut context).await,
            Command::AlertSubscriptions(subs) => subs.run(&mut context).await,
            Command::Auth(auth) => auth.run(&mut context).await,
            Command::Catalog(catalog) => catalog.run(&mut context).await,
            Command::Collections(collection) => collection.run(&mut context).await,
            Command::Discover(discover) => discover.run(&mut context).await,
            Command::Generate(generate) => generate.run(&mut context).await,
            Command::Preview(preview) => preview.run(&mut context).await,
            Command::Draft(draft) => draft.run(&mut context).await,
            Command::Logs(logs) => logs.run(&mut context).await,
            Command::Raw(advanced) => advanced.run(&mut context).await,
            Command::Secrets(secrets) => secrets.run(&mut context).await,
            Command::Task(task) => task.run(&mut context).await,
        };

        // Print before `result?` so the warning is visible even when the command fails
        if let Some(version_check) = version_check
            && let Ok(Some((current, latest))) = version_check.await
        {
            tracing::warn!(
                current,
                latest,
                "You're running an outdated version of flowctl — please update to {latest}",
            );
        }

        // Stop the rotation observer and await its final write before persisting
        // the rest of the config, so the two writers never race. The observer
        // returns the freshest tokens it persisted; `Some(observer)` is exactly
        // the "we were persisting" case — env-provided tokens spawn no observer.
        token_observer_stop.cancel();
        let observed_tokens = match observer {
            Some(observer) => observer.await.ok().flatten(),
            None => None,
        };

        result?;

        // Adopt the observer's final tokens so writing the remaining config state
        // (e.g. selected draft) doesn't clobber a rotation that happened during
        // the run.
        if let Some(tokens) = observed_tokens {
            context.config.user_access_token = tokens.access_token;
            context.config.user_refresh_token = tokens.refresh_token;
        }
        context.config.write(&self.profile)?;

        // Replacing this process, rather than spawning a child, gives the
        // command our terminal and signals, and our caller its exit status.
        if let Some(mut command) = context.exec {
            let err = std::os::unix::process::CommandExt::exec(&mut command);
            return Err(
                anyhow::Error::new(err).context(format!("running {:?}", command.get_program()))
            );
        }

        Ok(())
    }
}

/// Background task that persists user-token rotations to the named profile's
/// config as they occur. Stops when `stop` is cancelled (orderly shutdown),
/// returning the freshest tokens it persisted — or `None` if it never observed a
/// valid token (e.g. an anonymous session).
async fn persist_token_rotations(
    profile: String,
    user_tokens_watch: std::sync::Arc<dyn tokens::Watch<flow_client_next::user_auth::UserToken>>,
    stop: tokens::CancellationToken,
) -> Option<flow_client_next::user_auth::UserToken> {
    let mut latest = None;
    loop {
        let refresh = user_tokens_watch.token();

        // Guard against clobbering good on-disk tokens with a `None` access
        // token (e.g. an anonymous startup watch that never authenticated).
        if let Ok(tokens) = refresh.result() {
            if tokens.access_token.is_some() {
                if let Err(err) = config::Config::persist_tokens(&profile, tokens).await {
                    tracing::warn!(?err, "failed to persist rotated tokens to config");
                }
                latest = Some(tokens.clone());
            }
        }

        tokio::select! {
            _ = refresh.expired() => continue, // Superseded by a newer rotation.
            _ = stop.cancelled() => break,
        }
    }
    latest
}

// new_table builds a comfy_table with UTF8 styling.
fn new_table(headers: Vec<&str>) -> comfy_table::Table {
    let mut table = comfy_table::Table::new();
    table
        .load_preset(comfy_table::presets::UTF8_FULL)
        .apply_modifier(comfy_table::modifiers::UTF8_ROUND_CORNERS)
        .apply_modifier(comfy_table::modifiers::UTF8_SOLID_INNER_BORDERS);

    table.set_header(headers);
    table
}

#[derive(serde::Deserialize, serde::Serialize, Debug, Clone)]
pub struct Timestamp(#[serde(with = "time::serde::rfc3339")] time::OffsetDateTime);

impl std::fmt::Display for Timestamp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ts = self.0.replace_nanosecond(0).unwrap();
        let ts = ts
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        f.write_str(&ts)
    }
}

impl Timestamp {
    pub fn from_unix_timestamp(epoch_time_seconds: i64) -> Result<Timestamp, anyhow::Error> {
        let offset_date_time = time::OffsetDateTime::from_unix_timestamp(epoch_time_seconds)?;
        Ok(Timestamp(offset_date_time))
    }
}

/// Parse an RFC-3339 timestamp, for use as a clap `value_parser` backing
/// `--not-before` style flags.
pub(crate) fn parse_rfc3339(s: &str) -> Result<time::OffsetDateTime, String> {
    time::OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339)
        .map_err(|err| format!("invalid RFC-3339 timestamp: {err}"))
}

/// Resolve the mutually-exclusive `--since` (a duration before now) and
/// `--not-before` (an absolute timestamp) flags into an absolute lower-bound
/// time, or None when neither is set.
pub(crate) fn resolve_not_before(
    since: Option<humantime::Duration>,
    not_before: Option<time::OffsetDateTime>,
) -> Option<time::OffsetDateTime> {
    if let Some(not_before) = not_before {
        Some(not_before)
    } else {
        since.map(|since| time::OffsetDateTime::now_utc() - *since)
    }
}

fn format_user(email: Option<String>, full_name: Option<String>, id: Option<uuid::Uuid>) -> String {
    format!(
        "{full_name} <{email}>\n{id}",
        full_name = full_name.unwrap_or_default(),
        email = email.unwrap_or_default(),
        id = id.map(|id| id.to_string()).unwrap_or_default(),
    )
}

/// Returns a default list of prefixes to use for commands that accept an
/// optional prefix argument. This will return all of the distinct prefixes that
/// the user can read. If the user can read more than `max_count` distinct
/// prefixes, an error will be returned that guides the user to specify a prefix
/// explicitly. This function will never return an empty vec, and will instead
/// return an error if the user does not have access to any prefixes. Note that
/// any `ops/dp/` role grants are ignored.
async fn get_default_prefix_arguments(
    ctx: &mut CliContext,
    max_count: usize,
) -> anyhow::Result<Vec<String>> {
    // We fetch at least twice the number of roles as requested, so that we can
    // filter out any duplicates and still probably have enough to fill out the
    // list.
    let role_list =
        crate::auth::list::list_authorized_prefixes(ctx, (max_count * 2).max(10)).await?;

    let prefixes = filter_default_prefixes(role_list, max_count)?;
    if prefixes.is_empty() {
        anyhow::bail!(
            "the current user does not have access to any catalog prefixes, please ask your tenant administrator for help"
        );
    }
    tracing::debug!(
        ?prefixes,
        "no prefix argument provided, determined prefixes automatically"
    );
    Ok(prefixes)
}

/// Accepts a listing of the users role grants, and returns a deduplicated list
/// of prefixes, having a length <= `max`.
fn filter_default_prefixes(
    mut role_list: Vec<auth::list::AuthorizedPrefix>,
    max: usize,
) -> anyhow::Result<Vec<String>> {
    // Filter out `ops/dp/` prefixes because there are never any live specs under that prefix.
    role_list.retain(|r| !r.prefix.starts_with("ops/dp/"));

    // Sort the remaining roles so that we can remove redundant prefixes. Top-level
    // prefixes will sort first, so we can ignore, e.g. `tenant/nested/` if there's
    // also a `tenant/` grant.
    role_list.sort_by(|l, r| l.prefix.cmp(&r.prefix));

    let mut prefixes: Vec<String> = Vec::new();
    for candidate in role_list {
        if prefixes
            .last()
            .is_some_and(|last| candidate.prefix.starts_with(last.as_str()))
        {
            continue;
        }
        prefixes.push(candidate.prefix.to_string());
    }

    if prefixes.len() > max {
        let max_str = if max > 1 {
            format!("{max} prefixes")
        } else {
            "one prefix".to_string()
        };
        anyhow::bail!(
            "an explicit prefix argument is required since you have access to more than {max_str}.\nRun `flowctl auth roles list` to see the prefixes you can access"
        );
    }
    Ok(prefixes)
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::auth::list::AuthorizedPrefix;

    // clap validates a subcommand's arguments only when that subcommand is
    // parsed, and only under debug assertions. This test validates them all, so
    // a misnamed argument ID fails here rather than in a user's invocation.
    #[test]
    fn cli_definition_is_valid() {
        <Cli as clap::CommandFactory>::command().debug_assert();
    }

    #[test]
    fn connector_network_is_global() {
        let default = Cli::try_parse_from(["flowctl", "raw", "spec", "--source", "flow.yaml"])
            .expect("default connector network parses");
        assert_eq!(default.connector_network, "bridge");

        let configured = Cli::try_parse_from([
            "flowctl",
            "raw",
            "spec",
            "--source",
            "flow.yaml",
            "--network",
            "host",
        ])
        .expect("global network option parses after a nested command");
        assert_eq!(configured.connector_network, "host");
    }

    /// Commands which moved into `flowctl task` still parse under their former
    /// names, which help doesn't show.
    #[test]
    fn moved_task_commands() {
        let shown = |path: &[&str]| {
            let mut cmd = <Cli as clap::CommandFactory>::command();
            for name in path {
                cmd = cmd.find_subcommand(name).unwrap().clone();
            }
            !cmd.is_hide_set()
        };
        for (former, current) in [
            (vec!["logs"], vec!["task", "logs"]),
            (vec!["raw", "list-shards"], vec!["task", "list-shards"]),
            (vec!["raw", "sync-now"], vec!["task", "sync-now"]),
        ] {
            for path in [&former, &current] {
                let args = [&["flowctl"], path.as_slice(), &["--task", "acmeCo/task"]].concat();
                Cli::try_parse_from(args).expect("command parses");
            }
            assert!(!shown(&former), "{former:?}");
            assert!(shown(&current), "{current:?}");
        }
    }

    #[test]
    fn task_exec_passes_its_command_verbatim() {
        let exec = ["flowctl", "task", "exec", "--task", "acmeCo/task"];

        // Options which follow `--` are the command's, even if flowctl has them.
        Cli::try_parse_from([&exec[..], &["--", "curl", "--task", "-o", "x"]].concat())
            .expect("command parses");
        Cli::try_parse_from([&exec[..], &["--"]].concat()).expect_err("command is required");
        Cli::try_parse_from(exec).expect_err("command is required");
    }

    #[test]
    fn secret_exec_requires_named_variables() {
        let exec = ["flowctl", "secret", "exec"];
        let parse = |args: &[&str]| Cli::try_parse_from([&exec[..], args].concat());

        parse(&[
            "--secret",
            "A=acmeCo/a",
            "--secret",
            "B=acmeCo/b",
            "--",
            "env",
            "-0",
        ])
        .expect("command parses");
        parse(&["--secret", "acmeCo/a", "--", "env"]).expect_err("VAR= is required");
        parse(&["--secret", "=acmeCo/a", "--", "env"]).expect_err("VAR is required");
        parse(&["--", "env"]).expect_err("a secret is required");
        parse(&["--secret", "A=acmeCo/a"]).expect_err("command is required");
    }

    #[test]
    fn test_filter_default_prefixes() {
        fn pre(prefix: &str) -> AuthorizedPrefix {
            AuthorizedPrefix {
                prefix: models::Prefix::new(prefix),
            }
        }
        let roles = vec![
            pre("wileyCo/"),
            pre("acmeCo/prod/anvils/"),
            pre("acmeCo/dev/anvils/"),
            pre("acmeCo/dev/tnt/"),
            pre("acmeCo/"),
            pre("acmeCo/prod/"),
            pre("acmeCo/foo/"),
            pre("coyoteCo/"),
        ];
        let result = filter_default_prefixes(roles.clone(), 3).expect("should return 3 prefixes");
        assert_eq!(
            vec![
                "acmeCo/".to_string(),
                "coyoteCo/".to_string(),
                "wileyCo/".to_string(),
            ],
            result
        );

        let fail_result = filter_default_prefixes(roles, 2);
        assert!(fail_result.is_err());
    }
}
