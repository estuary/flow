//! `flowctl task`: commands which act on a running task, through the data
//! plane which hosts it.

use crate::ops::TaskSelector;

pub mod exec;
pub mod list_shards;
pub mod ports;
pub mod sync_now;

#[derive(Debug, clap::Args)]
#[clap(rename_all = "kebab-case")]
pub struct Task {
    #[clap(subcommand)]
    cmd: Command,
}

#[derive(Debug, clap::Subcommand)]
#[clap(rename_all = "kebab-case")]
pub enum Command {
    /// List the network ports of a task's connector, and their addresses.
    ///
    /// A port's address is a host, with a `:port` if its data plane doesn't
    /// use 443. Connections always use TLS, so `https://<address>/` is the URL
    /// of an HTTP port. Anyone may connect to a public port. Requests to a
    /// private port must bear a token which authorizes them to the task:
    /// see `flowctl task exec`.
    Ports(TaskSelector),
    /// Run a command which can call the network ports of a task's connector
    ///
    /// The command connects to the task directly, using the addresses and
    /// the token which flowctl sets in its environment:
    ///
    ///   FLOW_TASK_TOKEN           bearer token for the task's private ports
    ///   FLOW_TASK_ADDRESS         address of the task's port, if it has just one
    ///   FLOW_TASK_ADDRESS_<port>  address of each port, by its number
    ///
    /// Use single quotes so that the command's own shell expands the variables,
    /// which aren't set in yours:
    ///
    ///   flowctl task exec --task acmeCo/my-task -- sh -c \
    ///     'curl -H "Authorization: Bearer $FLOW_TASK_TOKEN" "https://$FLOW_TASK_ADDRESS/"'
    ///
    /// The token lasts about an hour and isn't refreshed. Run `exec` again for
    /// a new one. Requires Viewer access to the task.
    #[clap(verbatim_doc_comment)]
    Exec(exec::Exec),
    /// Read operational logs of a task.
    Logs(crate::ops::Logs),
    /// List the shards of a task, and their status.
    ListShards(TaskSelector),
    /// Force a materialization to immediately commit its open transaction,
    /// and wait until that transaction is acknowledged by its endpoint.
    SyncNow(sync_now::SyncNow),
}

impl Task {
    pub async fn run(&self, ctx: &mut crate::CliContext) -> anyhow::Result<()> {
        match &self.cmd {
            Command::Ports(selector) => ports::do_ports(ctx, selector).await,
            Command::Exec(exec) => exec::do_exec(ctx, exec).await,
            Command::Logs(logs) => logs.run(ctx).await,
            Command::ListShards(selector) => list_shards::do_list_shards(ctx, selector).await,
            Command::SyncNow(sync_now) => sync_now::do_sync_now(ctx, sync_now).await,
        }
    }
}
