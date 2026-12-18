use activate::ShardSplit;
use anyhow::Context;
use proto_flow::flow::RangeSpec;
use std::collections::BTreeMap;

#[derive(Debug, clap::Args)]
#[clap(rename_all = "kebab-case")]
pub struct Split {
    #[clap(flatten)]
    task: crate::ops::TaskSelector,
    /// Split on rotated clock (derivations only).
    #[clap(long)]
    split_rclock: bool,
    /// Print the changes that would be applied, without applying them.
    #[clap(long)]
    dry_run: bool,
}

pub async fn do_split(ctx: &mut crate::CliContext, args: &Split) -> anyhow::Result<()> {
    let Split {
        task,
        split_rclock,
        dry_run,
    } = args;

    reshard(ctx, &task.task, *dry_run, |task_type, shards| {
        if *split_rclock && task_type != ops::TaskType::Derivation {
            anyhow::bail!("only derivations can split on r-clock");
        }
        let mut desired = Vec::with_capacity(shards.len() * 2);
        for shard in &shards {
            let (lhs, rhs) = activate::map_shard_to_split(shard, !split_rclock)
                .with_context(|| format!("cannot split shard {}", shard.id))?;
            desired.extend([lhs, rhs]);
        }
        Ok((desired, Vec::new()))
    })
    .await
}

/// Replace a task's current shards with those `reshape` returns: the shards
/// to keep, and the shards to delete.
pub(super) async fn reshard(
    ctx: &mut crate::CliContext,
    task_name: &str,
    dry_run: bool,
    reshape: impl FnOnce(
        ops::TaskType,
        Vec<ShardSplit>,
    ) -> anyhow::Result<(Vec<ShardSplit>, Vec<ShardSplit>)>,
) -> anyhow::Result<()> {
    let Some(crate::live_spec::LiveSpec {
        catalog_type,
        built_spec: Some(built_spec),
        data_plane_name,
    }) = crate::live_spec::fetch(ctx, task_name).await?
    else {
        anyhow::bail!("task {task_name} was not found, or has no built specification");
    };
    let data_plane_name =
        data_plane_name.with_context(|| format!("task {task_name} has no data-plane"))?;

    let capture_spec: proto_flow::flow::CaptureSpec;
    let collection_spec: proto_flow::flow::CollectionSpec;
    let materialization_spec: proto_flow::flow::MaterializationSpec;

    let (task_type, template) = match catalog_type {
        models::CatalogType::Capture => {
            capture_spec = serde_json::from_str(built_spec.get())
                .context("parsing built capture specification")?;
            (
                ops::TaskType::Capture,
                activate::capture_template(Some(&capture_spec))?,
            )
        }
        models::CatalogType::Collection => {
            collection_spec = serde_json::from_str(built_spec.get())
                .context("parsing built collection specification")?;
            (
                ops::TaskType::Derivation,
                activate::collection_template(Some(&collection_spec))?.1,
            )
        }
        models::CatalogType::Materialization => {
            materialization_spec = serde_json::from_str(built_spec.get())
                .context("parsing built materialization specification")?;
            (
                ops::TaskType::Materialization,
                activate::materialization_template(Some(&materialization_spec))?,
            )
        }
        _ => (ops::TaskType::InvalidType, None),
    };
    let template = template.with_context(|| format!("{task_name} is not an active task"))?;

    let (ops_logs_journal, ops_stats_journal, shard_client, journal_client) =
        crate::dataplane::user_task_admin(
            &ctx.rest,
            &ctx.user_tokens,
            &ctx.router,
            task_name,
            models::Name::new(data_plane_name),
        )
        .await?;

    // Fetch current shards and recovery logs. The task's ops journals already
    // exist, so ops journal templates aren't needed.
    let (shards, recovery, _ops_logs, _ops_stats) = activate::fetch_task_splits(
        &journal_client,
        &shard_client,
        task_type,
        task_name,
        None,
        None,
    )
    .await?;

    anyhow::ensure!(!shards.is_empty(), "task {task_name} has no current shards");
    anyhow::ensure!(
        shards
            .iter()
            .all(|shard| shard.id.starts_with(&template.shard.id)),
        "task {task_name} changed while its shards were read; retry"
    );

    let current = shards
        .iter()
        .map(|shard| {
            Ok((
                shard.id.clone(),
                labels::shard::decode_range_spec(&shard.labels)?,
            ))
        })
        .collect::<anyhow::Result<BTreeMap<String, RangeSpec>>>()?;

    let (desired, deleted) = reshape(task_type, shards)?;

    let desired_iter = desired.iter().map(|shard| (shard, false));
    for (shard, deleting) in desired_iter.chain(deleted.iter().map(|shard| (shard, true))) {
        let range = labels::shard::decode_range_spec(&shard.labels)?;
        let verb = match current.get(&shard.id) {
            _ if deleting => "Deleting",
            None => "Creating",
            Some(prior) if *prior == range => "Keeping",
            Some(_) => "Updating",
        };
        println!(
            "{verb} shard {} with keys [{:08x}, {:08x}] and r-clocks [{:08x}, {:08x}].",
            shard.id, range.key_begin, range.key_end, range.r_clock_begin, range.r_clock_end,
        );
    }

    let mut changes = activate::task_changes(
        Some(template),
        desired,
        recovery,
        (ops_logs_journal, None, Vec::new()),
        (ops_stats_journal, None, Vec::new()),
    )?;
    changes.extend(deleted.into_iter().map(|shard| {
        activate::Change::Shard(proto_gazette::consumer::apply_request::Change {
            expect_mod_revision: shard.mod_revision,
            upsert: None,
            delete: shard.id,
            primary_hints: None,
        })
    }));

    if dry_run {
        println!("{}", serde_json::to_string_pretty(&changes)?);
        println!("Dry run: no changes were applied.");
        return Ok(());
    }

    activate::apply_changes(&journal_client, &shard_client, changes).await?;
    println!("Changes applied.");

    Ok(())
}
