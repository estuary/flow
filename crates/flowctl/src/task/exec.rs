//! `flowctl task exec`: run a command with a credential for a task's network
//! ports in its environment.
//!
//! flowctl doesn't proxy. The command connects directly to the data plane with
//! whatever client it likes, and the token never has to be printed, or handled
//! by the person or agent who runs it.

use super::ports::NetworkPort;
use anyhow::Context;
use std::ffi::OsString;

const TOKEN_VAR: &str = "FLOW_TASK_TOKEN";
const ADDRESS_VAR: &str = "FLOW_TASK_ADDRESS";

#[derive(Debug, clap::Args)]
#[clap(rename_all = "kebab-case")]
pub struct Exec {
    #[clap(flatten)]
    task: crate::ops::TaskSelector,
    /// Command to run, followed by its arguments.
    #[clap(last = true, required = true, value_name = "COMMAND")]
    command: Vec<OsString>,
}

pub async fn do_exec(ctx: &mut crate::CliContext, args: &Exec) -> anyhow::Result<()> {
    let task = &args.task.task;

    let ports = super::ports::fetch(ctx, task).await?;
    anyhow::ensure!(
        !ports.is_empty(),
        "task '{task}' has no network ports to connect to"
    );
    let auth = crate::dataplane::user_task_auth_watch(&ctx.rest, &ctx.user_tokens, task);
    let token = match auth.ready().await.token().result() {
        Ok(model) => model.reactor_token.clone(),
        Err(status) if status.code() == tonic::Code::PermissionDenied => anyhow::bail!(
            "connecting to the network ports of '{task}' requires Viewer access to it: {}",
            status.message(),
        ),
        Err(status) => {
            return Err(anyhow::Error::from(status.clone()))
                .with_context(|| format!("authorizing access to '{task}'"));
        }
    };

    let (program, program_args) = args.command.split_first().expect("clap requires a command");
    let mut command = std::process::Command::new(program);
    command.args(program_args);

    // Clear variables of an enclosing `exec`, which may be of another task.
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with(ADDRESS_VAR) {
            command.env_remove(name);
        }
    }
    command.envs(environment(&ports, token));

    ctx.exec = Some(command);
    Ok(())
}

/// Environment variables through which a command reaches `ports`.
fn environment(ports: &[NetworkPort], token: String) -> Vec<(String, String)> {
    let mut vars = vec![(TOKEN_VAR.to_string(), token)];

    if let [port] = ports {
        vars.push((ADDRESS_VAR.to_string(), port.address.clone()));
    }
    for port in ports {
        vars.push((
            format!("{ADDRESS_VAR}_{}", port.number),
            port.address.clone(),
        ));
    }
    vars
}

#[cfg(test)]
mod test {
    use super::{NetworkPort, environment};

    #[test]
    fn environment_of_ports() {
        let port = |number| NetworkPort {
            number,
            public: false,
            protocol: None,
            address: format!("abc123-{number}.reactor.dp.example"),
        };

        insta::assert_debug_snapshot!(
            [
                environment(&[port(8080)], "a-token".to_string()),
                environment(&[port(8080), port(9000)], "a-token".to_string()),
            ],
            @r#"
            [
                [
                    (
                        "FLOW_TASK_TOKEN",
                        "a-token",
                    ),
                    (
                        "FLOW_TASK_ADDRESS",
                        "abc123-8080.reactor.dp.example",
                    ),
                    (
                        "FLOW_TASK_ADDRESS_8080",
                        "abc123-8080.reactor.dp.example",
                    ),
                ],
                [
                    (
                        "FLOW_TASK_TOKEN",
                        "a-token",
                    ),
                    (
                        "FLOW_TASK_ADDRESS_8080",
                        "abc123-8080.reactor.dp.example",
                    ),
                    (
                        "FLOW_TASK_ADDRESS_9000",
                        "abc123-9000.reactor.dp.example",
                    ),
                ],
            ]
            "#
        );
    }
}
