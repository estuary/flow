//! `flowctl secret`: the user-facing surface of first-class secrets.
//!
//! A secret is wrapped and stored in two separable steps -- config-encryption
//! `/secret/encrypt` produces the sops document, and the `setSecret` mutation
//! stores it -- which is what lets `--wrapped` re-apply a document that a
//! GitOps repository already holds.

use crate::graphql::*;
use crate::output::{self, JsonCell, to_table_row};
use anyhow::Context;
use std::io::Read;

/// Shadows `crate::graphql::JSON` for this module's queries: a wrapped
/// document is handled as a `Value` so that its rendering is sorted, matching
/// what config-encryption seals and what `setSecret` stores.
pub type JSON = serde_json::Value;

#[derive(Debug, clap::Args)]
pub struct Secrets {
    #[clap(subcommand)]
    cmd: Command,
}

#[derive(Debug, clap::Subcommand)]
pub enum Command {
    /// Set the value of a secret, creating it if it doesn't exist.
    ///
    /// The value is read from stdin, or from `--from-file`. It's interpreted
    /// as a string with whitespace trimmed, unless `--json` is given. Empty
    /// input is rejected.
    ///
    /// Setting is idempotent on the document rather than on the value: sops
    /// encryption is non-deterministic, so re-running `set` with an unchanged
    /// value still mints a new secret id. Re-applying a stored document with
    /// `--wrapped` does not.
    Set(SetArgs),
    /// Decrypt and print the value of a secret.
    ///
    /// Requires the `DecryptSecret` capability, which is distinct from the
    /// `ViewSecret` capability that `list` requires.
    Decrypt(DecryptArgs),
    /// Run a command with decrypted secrets in its environment
    ///
    /// Each `--secret VAR=NAME` decrypts secret NAME into the command's
    /// environment variable VAR. A string is set as is, and any other value
    /// as JSON. flowctl prints no value, so it stays out of your terminal and
    /// transcript, but the command may still reveal it.
    ///
    /// Use single quotes so that the command's own shell expands the variables,
    /// which aren't set in yours. Pass a value on stdin rather than in
    /// arguments, which process listings show:
    ///
    ///   flowctl secret exec --secret TOKEN=acmeCo/widgets/token -- sh -c \
    ///     'printf "Authorization: Bearer %s" "$TOKEN" | curl -H @- https://example.com/'
    ///
    /// Requires the `DecryptSecret` capability on each secret, as `decrypt` does.
    #[clap(verbatim_doc_comment)]
    Exec(ExecArgs),
    /// List secrets you can view, with their current secret ids.
    List(ListArgs),
    /// Delete a secret by name, or every secret under a prefix.
    Delete(DeleteArgs),
}

#[derive(Debug, clap::Args)]
pub struct SetArgs {
    /// Catalog name of the secret, which must be a sibling of the tasks
    /// which use it: `acmeCo/widgets/token` serves `acmeCo/widgets/rollups`.
    pub name: String,
    /// Read the value from this file instead of stdin.
    #[clap(long, value_name = "FILE")]
    pub from_file: Option<std::path::PathBuf>,
    /// Parse the input as JSON, rather than taking it as a JSON string.
    ///
    /// Use this for structured credentials, such as a service-account
    /// document, which a task merges into an object-shaped location.
    #[clap(long)]
    pub json: bool,
    /// The input is an already-wrapped sops document: store it verbatim.
    ///
    /// This is the GitOps re-apply path. An unchanged document is a no-op
    /// which keeps the secret's current id.
    #[clap(long, conflicts_with = "json")]
    pub wrapped: bool,
}

#[derive(Debug, clap::Args)]
pub struct DecryptArgs {
    /// Catalog name of the secret to decrypt.
    pub name: String,
}

#[derive(Debug, clap::Args)]
pub struct ExecArgs {
    /// An environment variable and the catalog name of the secret it holds.
    /// Repeat it for each secret.
    #[clap(long = "secret", value_name = "VAR=NAME", required = true, value_parser = parse_secret_var)]
    pub secrets: Vec<(String, String)>,
    /// Command to run, followed by its arguments.
    #[clap(last = true, required = true, value_name = "COMMAND")]
    pub command: Vec<std::ffi::OsString>,
}

fn parse_secret_var(arg: &str) -> Result<(String, String), String> {
    match arg.split_once('=') {
        Some((var, name)) if !var.is_empty() && !name.is_empty() => {
            Ok((var.to_string(), name.to_string()))
        }
        _ => Err("expected VAR=NAME, such as TOKEN=acmeCo/widgets/token".to_string()),
    }
}

#[derive(Debug, clap::Args)]
pub struct ListArgs {
    /// List only secrets under this catalog prefix.
    pub prefix: Option<String>,
}

#[derive(Debug, clap::Args)]
pub struct DeleteArgs {
    /// Catalog name of the secret, or -- with `--recursive` -- the prefix
    /// under which every secret is deleted.
    pub name: String,
    /// Treat `name` as a prefix and delete every secret beneath it.
    #[clap(long)]
    pub recursive: bool,
}

impl Secrets {
    pub async fn run(&self, ctx: &mut crate::CliContext) -> anyhow::Result<()> {
        match &self.cmd {
            Command::Set(args) => do_set(args, ctx).await,
            Command::Decrypt(args) => do_decrypt(args, ctx).await,
            Command::Exec(args) => do_exec(args, ctx).await,
            Command::List(args) => do_list(args, ctx).await,
            Command::Delete(args) => do_delete(args, ctx).await,
        }
    }
}

#[derive(graphql_client::GraphQLQuery)]
#[graphql(
    schema_path = "../control-plane-api/control-plane-api.graphql",
    query_path = "src/secret/list-query.graphql",
    response_derives = "Serialize,Clone,Debug",
    variables_derives = "Clone,Debug"
)]
struct ListSecrets;

#[derive(graphql_client::GraphQLQuery)]
#[graphql(
    schema_path = "../control-plane-api/control-plane-api.graphql",
    query_path = "src/secret/set-mutation.graphql",
    response_derives = "Serialize,Clone,Debug",
    variables_derives = "Clone,Debug"
)]
struct SetSecret;

#[derive(graphql_client::GraphQLQuery)]
#[graphql(
    schema_path = "../control-plane-api/control-plane-api.graphql",
    query_path = "src/secret/delete-mutation.graphql",
    response_derives = "Serialize,Clone,Debug",
    variables_derives = "Clone,Debug"
)]
struct DeleteSecret;

const PAGE_SIZE: i64 = 100;

async fn do_set(args: &SetArgs, ctx: &mut crate::CliContext) -> anyhow::Result<()> {
    let input = read_input(args.from_file.as_deref())?;

    // Empty input is a mistake -- an unpiped stdin, or a file not yet written --
    // and would otherwise store a secret which every task resolves as "".
    // A deliberately empty string is still expressible as `--json` input `""`.
    if input.trim().is_empty() {
        match &args.from_file {
            Some(path) => anyhow::bail!("{} is empty: no secret value to set", path.display()),
            None => anyhow::bail!(
                "stdin is empty: provide the secret value on stdin, or with --from-file"
            ),
        }
    }

    let document = if args.wrapped {
        serde_json::from_str(&input).context("provided document is not valid JSON")?
    } else {
        let value = if args.json {
            serde_json::from_str(&input).context("value is not valid JSON")?
        } else {
            serde_json::Value::String(input.trim().to_string())
        };
        wrap_secret(ctx, &args.name, &value).await?
    };

    let response = post_graphql::<SetSecret>(
        &ctx.rest,
        ctx.access_token().as_deref(),
        set_secret::Variables {
            catalog_name: models::Name::new(&args.name),
            document,
        },
    )
    .await
    .context("failed to set secret")?;

    ctx.write_all([response.set_secret], ())
}

/// Wrap `value` into a sops document through config-encryption. The route is
/// unauthenticated: wrapping consumes only a value the caller already holds,
/// and `setSecret` is where authority is enforced.
async fn wrap_secret(
    ctx: &crate::CliContext,
    name: &str,
    value: &serde_json::Value,
) -> anyhow::Result<serde_json::Value> {
    let client = ctx.config_encryption_client();

    let mut url = client
        .base_url
        .join("/secret/encrypt")
        .expect("path must be valid to join");
    url.query_pairs_mut().append_pair("name", name);

    let response = client
        .http_client
        .post(url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(value.to_string())
        .send()
        .await
        .context("failed to reach the config-encryption service")?;

    let status = response.status();
    let body = response.text().await?;

    if !status.is_success() {
        anyhow::bail!("failed to encrypt secret '{name}': {status}: {body}");
    }
    serde_json::from_str(&body).context("config-encryption returned invalid JSON")
}

async fn do_decrypt(args: &DecryptArgs, ctx: &mut crate::CliContext) -> anyhow::Result<()> {
    println!("{}", decrypt(ctx, &args.name).await?);
    Ok(())
}

async fn do_exec(args: &ExecArgs, ctx: &mut crate::CliContext) -> anyhow::Result<()> {
    let (program, program_args) = args.command.split_first().expect("clap requires a command");
    let mut command = std::process::Command::new(program);
    command.args(program_args);

    let mut vars = std::collections::BTreeSet::new();
    for (var, _name) in &args.secrets {
        anyhow::ensure!(vars.insert(var), "--secret names {var} more than once");
    }
    // Every secret is decrypted before the command runs, so a failure runs nothing.
    for (var, name) in &args.secrets {
        command.env(var, decrypt(ctx, name).await?);
    }

    ctx.exec = Some(command);
    Ok(())
}

/// Decrypt secret `name` into text. A string value is returned raw, so that
/// a command consuming it does the obvious thing. Anything else is JSON.
async fn decrypt(ctx: &crate::CliContext, name: &str) -> anyhow::Result<String> {
    let decryption = tokens::fetch_once(flow_client_next::workflows::UserSecretDecrypt {
        client: ctx.config_encryption_client(),
        user_tokens: ctx.user_tokens.clone(),
        name: models::Secret::new(name),
    })
    .await
    .with_context(|| format!("failed to decrypt secret '{name}'"))?;

    let value = decryption
        .value
        .expect("a successful decryption has a value");

    Ok(match value {
        serde_json::Value::String(string) => string,
        value => value.to_string(),
    })
}

async fn do_list(args: &ListArgs, ctx: &mut crate::CliContext) -> anyhow::Result<()> {
    let filter = args
        .prefix
        .as_ref()
        .map(|prefix| list_secrets::SecretsFilter {
            catalog_name: Some(list_secrets::PrefixFilter {
                starts_with: Some(prefix.clone()),
                in_: None,
            }),
        });

    let mut rows = Vec::new();
    let mut after: Option<String> = None;

    loop {
        let response = post_graphql::<ListSecrets>(
            &ctx.rest,
            ctx.access_token().as_deref(),
            list_secrets::Variables {
                filter: filter.clone(),
                after: after.clone(),
                first: Some(PAGE_SIZE),
            },
        )
        .await
        .context("failed to list secrets")?;

        rows.extend(response.secrets.edges.into_iter().map(|edge| edge.node));

        let page = response.secrets.page_info;
        if !page.has_next_page || page.end_cursor.is_none() {
            break;
        }
        after = page.end_cursor;
    }

    ctx.write_all(rows, ())
}

async fn do_delete(args: &DeleteArgs, ctx: &mut crate::CliContext) -> anyhow::Result<()> {
    let variables = if args.recursive {
        delete_secret::Variables {
            catalog_name: None,
            prefix: Some(models::Prefix::new(&args.name)),
        }
    } else {
        delete_secret::Variables {
            catalog_name: Some(models::Name::new(&args.name)),
            prefix: None,
        }
    };

    let response =
        post_graphql::<DeleteSecret>(&ctx.rest, ctx.access_token().as_deref(), variables)
            .await
            .context("failed to delete secret")?;

    ctx.write_all(response.delete_secret.into_iter().map(DeletedSecret), ())
}

/// One name of a `deleteSecret` result, rendered as a row.
#[derive(serde::Serialize)]
struct DeletedSecret(models::Name);

impl output::CliOutput for DeletedSecret {
    type TableAlt = ();
    type CellValue = JsonCell;

    fn table_headers(_: Self::TableAlt) -> Vec<&'static str> {
        vec!["Deleted"]
    }

    fn into_table_row(self, _: Self::TableAlt) -> Vec<Self::CellValue> {
        vec![JsonCell(Some(serde_json::Value::String(
            self.0.to_string(),
        )))]
    }
}

/// Read a secret value from `path`, or from stdin. Never from an argument:
/// arguments land in shell history and in process listings.
fn read_input(path: Option<&std::path::Path>) -> anyhow::Result<String> {
    match path {
        Some(path) => std::fs::read_to_string(path)
            .with_context(|| format!("failed to read {}", path.display())),
        None => {
            let mut input = String::new();
            std::io::stdin()
                .read_to_string(&mut input)
                .context("failed to read the secret value from stdin")?;
            Ok(input)
        }
    }
}

impl output::CliOutput for list_secrets::SelectSecret {
    type TableAlt = ();
    type CellValue = JsonCell;

    fn table_headers(_: Self::TableAlt) -> Vec<&'static str> {
        vec!["Name", "Secret ID"]
    }

    fn into_table_row(self, _: Self::TableAlt) -> Vec<Self::CellValue> {
        to_table_row(self, &["/catalogName", "/secretId"])
    }
}

impl output::CliOutput for set_secret::SetSecretSetSecret {
    type TableAlt = ();
    type CellValue = JsonCell;

    fn table_headers(_: Self::TableAlt) -> Vec<&'static str> {
        vec!["Name", "Secret ID", "Changed"]
    }

    fn into_table_row(self, _: Self::TableAlt) -> Vec<Self::CellValue> {
        to_table_row(
            self,
            &["/secret/catalogName", "/secret/secretId", "/changed"],
        )
    }
}
