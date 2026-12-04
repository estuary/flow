//! A sandbox is a Fly.io Sprite that runs a user's shell commands.
//! Command output is saved to the sandbox under `.estuary/command/<id>`,
//! so reset and delete discard them.

pub mod snapshots;

use anyhow::Context;
use futures::StreamExt;

// TODO: Add a reaper that deletes `sbx-` sprites with no `internal.sandboxes`
// record. Failed creates and deletes leave such sprites behind.
const HANDLE_PREFIX: &str = "sbx-";

const COMMAND_DIR: &str = ".estuary/command";
const SPRITE_HOME: &str = "/home/sprite";

pub const READ_MAX_BYTES: u64 = 1024 * 1024;

/// Limits how long we wait for the wrapper's startup announcement - the command should run indefinitely.
const START_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

#[derive(Debug, Clone)]
pub struct Sandbox {
    pub id: models::Id,
    pub user_id: uuid::Uuid,
    /// The provider's name for the sandbox. It appears in the sprite's
    /// hostname, so it derives from `id` and carries no user identifier.
    pub handle: String,
    /// Catalog name on which creation was authorized.
    pub catalog_name: String,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub baseline_checkpoint_id: Option<String>,
}

/// Persisted command metadata. `exit_code` is not persisted; listings fill it in.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Command {
    pub id: models::Id,
    pub command: String,
    pub requested_at: chrono::DateTime<chrono::Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandFile {
    Stdout,
    Stderr,
    /// May remain absent after a wrapper failure.
    Exit,
}

impl CommandFile {
    /// Relative to [`SPRITE_HOME`].
    pub fn path(self, command_id: models::Id) -> String {
        let name = match self {
            CommandFile::Stdout => "stdout",
            CommandFile::Stderr => "stderr",
            CommandFile::Exit => "exit",
        };
        format!("{COMMAND_DIR}/{command_id}/{name}")
    }
}

#[derive(Debug)]
pub struct FileChunk {
    pub bytes: Vec<u8>,
    pub offset: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum CreateError {
    /// Catalog names are unique across all users.
    #[error("a sandbox named {0:?} already exists")]
    NameTaken(String),
    #[error("invalid catalog name: {0}")]
    InvalidName(String),
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

/// Returns once the sandbox has flowctl installed and the baseline that
/// [`reset`] restores. An unready record reserves the catalog name during
/// provisioning, so no database connection is held while it runs.
pub async fn create(
    client: &crate::sprites::Client,
    pool: &sqlx::PgPool,
    user_id: uuid::Uuid,
    catalog_name: &str,
) -> Result<Sandbox, CreateError> {
    validator::Validate::validate(&models::Name::new(catalog_name))
        .map_err(|err| CreateError::InvalidName(err.to_string()))?;
    let mut sandbox = {
        let mut conn = pool
            .acquire()
            .await
            .context("acquiring sandbox connection")?;
        persist_record(&mut conn, user_id, catalog_name).await?
    };
    let result = async {
        client.create_sprite(&sandbox.handle).await?;
        let baseline_checkpoint_id = prepare_baseline(client, &sandbox.handle).await?;
        sqlx::query(
            "update internal.sandboxes set baseline_checkpoint_id = $2, updated_at = now() where id = $1",
        )
        .bind(sandbox.id)
        .bind(&baseline_checkpoint_id)
        .execute(pool)
        .await
        .context("marking sandbox ready")?;
        sandbox.baseline_checkpoint_id = Some(baseline_checkpoint_id);
        Ok::<_, anyhow::Error>(())
    }
    .await;

    if let Err(err) = result {
        sqlx::query("delete from internal.sandboxes where id = $1")
            .bind(sandbox.id)
            .execute(pool)
            .await
            .with_context(|| format!("removing failed sandbox creation after: {err:#}"))?;
        return Err(err.into());
    }
    tracing::info!(%sandbox.id, %sandbox.handle, %user_id, "created sandbox");
    Ok(sandbox)
}

/// Fetches sandboxes whose catalog name is one of `names` or starts with one of
/// `prefixes`, newest first. The caller must have authorized access to each of
/// `names` and `prefixes`.
pub async fn fetch(
    pool: &sqlx::PgPool,
    names: &[String],
    prefixes: &[String],
) -> anyhow::Result<Vec<Sandbox>> {
    sqlx::query_as!(
        Sandbox,
        r#"
        select id as "id!: models::Id", user_id, handle, catalog_name, created_at, baseline_checkpoint_id
        from internal.sandboxes
        where catalog_name = any($1) or catalog_name ^@ any($2)
        order by created_at desc
        "#,
        names,
        prefixes,
    )
    .fetch_all(pool)
    .await
    .context("fetching sandbox records")
}

pub async fn list_commands(
    client: &crate::sprites::Client,
    sandbox: &Sandbox,
) -> anyhow::Result<Vec<Command>> {
    let script = format!(
        r#"for d in "{SPRITE_HOME}/{COMMAND_DIR}"/*; do
            {COMMAND_METADATA}
        done"#
    );

    let output = command_output(
        client,
        sandbox,
        &["bash", "-c", &script],
        std::time::Duration::from_secs(60),
    )
    .await
    .context("listing sandbox commands")?;
    anyhow::ensure!(
        output.exit_code == 0,
        "listing sandbox commands failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    commands_from_metadata(&output.stdout)
}

/// Prints `[metadata, exit status or null]` JSON for directory `$d`.
/// Skips directories without metadata, which failed launches can leave behind.
const COMMAND_METADATA: &str = r#"
    if [ -f "$d/metadata.json" ]; then
        printf '['
        cat "$d/metadata.json" || exit 1
        printf ','
        if [ -f "$d/exit" ]; then cat "$d/exit" || exit 1; else printf 'null'; fi
        printf ']\n'
    fi
"#;

pub async fn get_command(
    client: &crate::sprites::Client,
    sandbox: &Sandbox,
    id: models::Id,
) -> anyhow::Result<Option<Command>> {
    let script = format!("d=\"$1\"\n{COMMAND_METADATA}");
    let output = command_output(
        client,
        sandbox,
        &[
            "bash",
            "-c",
            &script,
            "flow-get-command",
            &format!("{SPRITE_HOME}/{COMMAND_DIR}/{id}"),
        ],
        std::time::Duration::from_secs(60),
    )
    .await
    .context("looking up sandbox command")?;
    anyhow::ensure!(
        output.exit_code == 0,
        "looking up sandbox command failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(commands_from_metadata(&output.stdout)?.pop())
}

fn commands_from_metadata(data: &[u8]) -> anyhow::Result<Vec<Command>> {
    let mut events = serde_json::Deserializer::from_slice(data)
        .into_iter::<(Command, Option<i32>)>()
        .map(|result| {
            result.map(|(mut event, exit_code)| {
                event.exit_code = exit_code;
                event
            })
        })
        .collect::<Result<Vec<_>, _>>()
        .context("reading sandbox command metadata")?;
    events.sort_by(|a, b| {
        b.requested_at
            .cmp(&a.requested_at)
            .then_with(|| b.id.cmp(&a.id))
    });
    Ok(events)
}

async fn persist_record(
    conn: &mut sqlx::PgConnection,
    user_id: uuid::Uuid,
    catalog_name: &str,
) -> Result<Sandbox, CreateError> {
    // The handle derives from the generated id, so both come from one statement.
    // `replace` strips the colons of the macaddr8 text form.
    let sandbox = sqlx::query_as!(
        Sandbox,
        r#"
        insert into internal.sandboxes (id, user_id, handle, catalog_name)
        select id, $1, $2 || replace(id::text, ':', ''), $3
        from (select internal.id_generator() as id) as generated
        returning id as "id!: models::Id", user_id, handle, catalog_name, created_at, baseline_checkpoint_id
        "#,
        user_id,
        HANDLE_PREFIX,
        catalog_name,
    )
    .fetch_one(conn)
    .await
    .map_err(|err| match err.as_database_error() {
        Some(db) if db.constraint() == Some("sandboxes_catalog_name_idx") => {
            CreateError::NameTaken(catalog_name.to_string())
        }
        _ => CreateError::Other(anyhow::Error::new(err).context("creating sandbox record")),
    })?;

    Ok(sandbox)
}

/// Returns once `command` is running, not when it exits. If the connection
/// fails before startup is acknowledged, the command may still be running.
pub async fn execute(
    client: &crate::sprites::Client,
    id: models::Id,
    sandbox: &Sandbox,
    command: &str,
    stdin: Option<&str>,
) -> anyhow::Result<Command> {
    /// This wrapper script separates command execution from the request connection -
    /// stdin is written to a file immediately, and command output is redirected to a file,
    /// allowing clients to drop the connection and poll for (or potentially stream, in
    /// the future) the output on their own terms.
    /// This approach also meets the requirement of excluding sensitive user data contained in the command i/o
    /// from the control plane database
    const COMMAND_WRAPPER: &str = r#"
        d="$1"
        mkdir -p "$d" || exit 125
        # Keep user content out of the execute URL: JSON occupies one line, followed
        # by a NUL-terminated command and the remaining bytes as command stdin.
        IFS= read -r metadata || exit 125
        IFS= read -r -d '' command || exit 125
        # write stdin to a file for the command to read after the connection is dropped
        cat > "$d/stdin" || exit 125
        printf '%s\n' "$metadata" > "$d/metadata.json" || exit 125
        # Pollers can read output as soon as the parent announces startup.
        : > "$d/stdout" || exit 125
        : > "$d/stderr" || exit 125
        bash -lc "$command" < "$d/stdin" > "$d/stdout" 2> "$d/stderr" &
        job=$!
        echo started
        wait "$job"
        status=$?
        # Publish the completed status atomically so readers never see an empty file.
        echo "$status" > "$d/exit.tmp" && mv "$d/exit.tmp" "$d/exit"
        exit "$status"
    "#;

    anyhow::ensure!(
        sandbox.baseline_checkpoint_id.is_some(),
        "sandbox is not ready"
    );
    anyhow::ensure!(
        !command.contains('\0'),
        "command must not contain NUL bytes"
    );
    let event = Command {
        id,
        command: command.to_owned(),
        requested_at: chrono::Utc::now(),
        exit_code: None,
    };
    let metadata = serde_json::to_string(&event).context("serializing command metadata")?;
    let command_id = event.id.to_string();
    let command_dir = format!("{SPRITE_HOME}/{COMMAND_DIR}/{command_id}");
    let argv = ["bash", "-c", COMMAND_WRAPPER, "flow-command", &command_dir];
    let input = format!("{metadata}\n{command}\0{}", stdin.unwrap_or_default());

    let session_id = launch(client, sandbox, &argv, Some(&input)).await?;
    // TODO: The command is already running here. If this write fails,
    // the caller gets an error and no command id, yet the command is listed
    // and runs to completion, cannot be cancelled without its session
    // ID, and runs again if the caller retries.
    client
        .write_file(
            &sandbox.handle,
            SPRITE_HOME,
            &format!("{COMMAND_DIR}/{command_id}/session_id"),
            session_id,
        )
        .await
        .context("command started but saving its cancellation session ID failed")?;
    Ok(event)
}

/// Returns the session ID once the wrapper announces that the command is
/// running.
async fn launch(
    client: &crate::sprites::Client,
    sandbox: &Sandbox,
    argv: &[&str],
    stdin: Option<&str>,
) -> anyhow::Result<String> {
    let mut frames = client
        .command_stream(&sandbox.handle, argv, stdin, true, START_TIMEOUT)
        .await?;

    let mut session_id = None;
    let mut started = false;
    while let Some(frame) = frames.next().await {
        match frame.context("waiting for the command to start")? {
            crate::sprites::Frame::SessionInfo { session_id: id } => session_id = Some(id),
            crate::sprites::Frame::Stdout(_) => started = true,
            crate::sprites::Frame::Stderr(message) => {
                anyhow::bail!(
                    "command failed to start: {}",
                    String::from_utf8_lossy(&message).trim()
                );
            }
            crate::sprites::Frame::Exit(status) => {
                anyhow::bail!(
                    "command wrapper exited with status {status} before startup was confirmed"
                );
            }
        }
        if started && let Some(id) = session_id.take() {
            return Ok(id);
        }
    }
    anyhow::bail!("command stream ended before startup and session ID were received")
}

/// A relative `path` resolves against [`SPRITE_HOME`].
pub async fn read_file(
    client: &crate::sprites::Client,
    sandbox: &Sandbox,
    path: &str,
    offset: u64,
    limit: Option<u64>,
) -> anyhow::Result<FileChunk> {
    anyhow::ensure!(
        sandbox.baseline_checkpoint_id.is_some(),
        "sandbox is not ready"
    );
    let bytes = read_file_bytes(client, sandbox, path, offset, limit)
        .await?
        .with_context(|| format!("sandbox file not found: {path}"))?;

    Ok(FileChunk {
        offset: offset + bytes.len() as u64,
        bytes: bytes.to_vec(),
    })
}

/// Uses bash/dd for ranged reads, returning None for missing files.
/// An omitted limit defaults to [`READ_MAX_BYTES`]; larger limits are capped at it.
async fn read_file_bytes(
    client: &crate::sprites::Client,
    sandbox: &Sandbox,
    path: &str,
    offset: u64,
    limit: Option<u64>,
) -> anyhow::Result<Option<bytes::Bytes>> {
    let limit = limit.unwrap_or(READ_MAX_BYTES).min(READ_MAX_BYTES);
    // $1 = working directory
    // $2 = file path
    // $3 = byte offset
    // $4 = optional byte limit
    const READ_FILE: &str = r#"
        cd "$1" || exit 1
        # Exit with 44 for missing files
        [ -e "$2" ] || exit 44
        dd if="$2" iflag=skip_bytes,count_bytes bs=65536 skip="$3" count="$4" status=none
    "#;

    let offset_arg = offset.to_string();
    let limit_arg = limit.to_string();
    let output = command_output(
        client,
        sandbox,
        &[
            "bash",
            "-c",
            READ_FILE,
            "flow-read-file",
            SPRITE_HOME,
            path,
            &offset_arg,
            &limit_arg,
        ],
        std::time::Duration::from_secs(60),
    )
    .await
    .context("reading sprite file")?;
    match output.exit_code {
        0 => Ok(Some(output.stdout.into())),
        44 => Ok(None),
        status => anyhow::bail!(
            "reading sprite file failed with status {status}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ),
    }
}

/// Kills the command's session and writes its `exit` file. Returns `false` if the
/// command had already exited or its session was gone.
pub async fn cancel_command(
    client: &crate::sprites::Client,
    sandbox: &Sandbox,
    command_id: models::Id,
) -> anyhow::Result<bool> {
    anyhow::ensure!(
        sandbox.baseline_checkpoint_id.is_some(),
        "sandbox is not ready"
    );
    let exit_path = CommandFile::Exit.path(command_id);
    if read_file_bytes(client, sandbox, &exit_path, 0, None)
        .await?
        .is_some()
    {
        return Ok(false);
    }
    let session_id = read_file_bytes(
        client,
        sandbox,
        &format!("{COMMAND_DIR}/{command_id}/session_id"),
        0,
        None,
    )
    .await?
    .with_context(|| format!("command {command_id} not found in this sandbox"))?;
    let session_id = std::str::from_utf8(&session_id).context("invalid session ID")?;
    let Some(exit_code) = client.kill_command(&sandbox.handle, session_id).await? else {
        return Ok(false);
    };
    client
        .write_file(
            &sandbox.handle,
            SPRITE_HOME,
            &exit_path,
            format!("{exit_code}\n"),
        )
        .await
        .context("command stopped but recording its exit status failed")?;
    Ok(true)
}

async fn command_output(
    client: &crate::sprites::Client,
    sandbox: &Sandbox,
    argv: &[&str],
    timeout: std::time::Duration,
) -> anyhow::Result<crate::sprites::Output> {
    anyhow::ensure!(
        sandbox.baseline_checkpoint_id.is_some(),
        "sandbox is not ready"
    );
    client.execute(&sandbox.handle, argv, timeout).await
}

async fn prepare_baseline(client: &crate::sprites::Client, handle: &str) -> anyhow::Result<String> {
    const INSTALL_FLOWCTL: &str = "mkdir -p $HOME/.local/bin \
        && curl -fsSL -o $HOME/.local/bin/flowctl \
        https://github.com/estuary/flow/releases/latest/download/flowctl-x86_64-linux \
        && chmod +x $HOME/.local/bin/flowctl";
    // The sprite's DNS proxy answers without name compression, truncates large
    // replies, and refuses the TCP retry that follows. Hosts with many address
    // records, such as the brokers of a large data plane, then fail to resolve.
    // With EDNS0 the resolver advertises a larger UDP buffer and the reply fits.
    // Commands run under `bash -l`, which sources only the first of these files.
    const ENABLE_EDNS0: &str = "profile=$HOME/.profile; \
        for f in $HOME/.bash_profile $HOME/.bash_login; do \
            if [ -e $f ]; then profile=$f; break; fi; \
        done; \
        echo 'export RES_OPTIONS=edns0' >> $profile";
    const STEP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

    for (script, step) in [
        (INSTALL_FLOWCTL, "installing flowctl into the sandbox"),
        (ENABLE_EDNS0, "enabling EDNS0 in the sandbox resolver"),
    ] {
        let output = client
            .execute(handle, &["bash", "-lc", script], STEP_TIMEOUT)
            .await
            .context(step)?;

        anyhow::ensure!(
            output.exit_code == 0,
            "{step} failed with exit code {}: {}",
            output.exit_code,
            String::from_utf8_lossy(&output.stderr),
        );
    }

    client
        .create_checkpoint(handle)
        .await
        .context("capturing the sandbox baseline checkpoint")?;

    // Creation reports the ID only in human-readable progress messages.
    // Before handing the sprite to its user, this is its only saved checkpoint.
    let baseline = client
        .list_checkpoints(handle)
        .await
        .context("identifying the sandbox baseline checkpoint")?
        .into_iter()
        .find(|checkpoint| checkpoint.id != "Current")
        .context("new sprite has no baseline checkpoint")?;

    tracing::info!(%handle, "prepared sandbox baseline");
    Ok(baseline.id)
}

/// Restores the baseline checkpoint, which also restarts the sandbox's processes.
pub async fn reset(client: &crate::sprites::Client, sandbox: &Sandbox) -> anyhow::Result<()> {
    let handle = sandbox.handle.as_str();

    let baseline_id = sandbox
        .baseline_checkpoint_id
        .as_deref()
        .context("sandbox is not ready")?;

    let started = std::time::Instant::now();
    client
        .restore_checkpoint(handle, baseline_id)
        .await
        .with_context(|| format!("restoring baseline checkpoint {baseline_id}"))?;

    tracing::info!(
        %handle,
        %sandbox.id,
        restore_secs = started.elapsed().as_secs_f32(),
        "reset sandbox to baseline"
    );

    Ok(())
}

pub async fn delete(
    client: &crate::sprites::Client,
    pool: &sqlx::PgPool,
    sandbox: &Sandbox,
) -> anyhow::Result<()> {
    if let Err(err) = client.delete_sprite(&sandbox.handle).await {
        tracing::warn!(%sandbox.handle, ?err, "failed to delete sandbox sprite");
    }
    sqlx::query!(
        r#"
        delete from internal.sandboxes
        where id = $1
        "#,
        sandbox.id as models::Id,
    )
    .execute(pool)
    .await
    .context("deleting sandbox record")?;

    tracing::info!(%sandbox.handle, %sandbox.id, "deleted sandbox");
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn lookup_command_metadata() {
        let sandbox = tempfile::tempdir().unwrap();
        let id = models::Id::new([1; 8]);
        let missing_id = models::Id::new([2; 8]);
        let directory = sandbox.path().join(super::COMMAND_DIR).join(id.to_string());
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(
            directory.join("metadata.json"),
            serde_json::to_vec(&serde_json::json!({
                "id": id,
                "command": "echo hello",
                "requested_at": "2026-11-03T00:00:00Z",
                "exit_code": null,
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(directory.join("exit"), "7\n").unwrap();

        let script = format!("d=\"$1\"\n{}", super::COMMAND_METADATA);
        let lookup = |id: models::Id| {
            let output = std::process::Command::new("bash")
                .args(["-c", &script, "flow-get-command"])
                .arg(sandbox.path().join(super::COMMAND_DIR).join(id.to_string()))
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            super::commands_from_metadata(&output.stdout).unwrap().pop()
        };
        let outcomes = [("completed", lookup(id)), ("missing", lookup(missing_id))];
        insta::assert_json_snapshot!(outcomes, @r#"
        [
          [
            "completed",
            {
              "id": "0101010101010101",
              "command": "echo hello",
              "requested_at": "2026-11-03T00:00:00Z",
              "exit_code": 7
            }
          ],
          [
            "missing",
            null
          ]
        ]
        "#);
    }
}
