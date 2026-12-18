use activate::ShardSplit;
use proto_flow::flow::RangeSpec;
use std::collections::BTreeMap;

#[derive(Debug, clap::Args)]
#[clap(rename_all = "kebab-case")]
pub struct Merge {
    /// Task whose shards to merge.
    #[clap(flatten)]
    task: crate::ops::TaskSelector,
    /// Merge on rotated clock (derivations only).
    #[clap(long)]
    merge_rclock: bool,
    /// Print the changes that would be applied, without applying them.
    #[clap(long)]
    dry_run: bool,
}

pub async fn do_merge(ctx: &mut crate::CliContext, args: &Merge) -> anyhow::Result<()> {
    let Merge {
        task,
        merge_rclock,
        dry_run,
    } = args;

    super::split_shards::reshard(ctx, &task.task, *dry_run, |_, shards| {
        let (merged, deleted, unpaired) = pair_shards(shards, !merge_rclock)?;
        Ok((merged.into_iter().chain(unpaired).collect(), deleted))
    })
    .await
}

/// Pair neighbouring shards on the merge axis whose ranges on the other axis are equal.
/// Returns the widened left shards, the right shards to delete, and unpaired shards.
fn pair_shards(
    shards: Vec<ShardSplit>,
    merge_on_key: bool,
) -> anyhow::Result<(Vec<ShardSplit>, Vec<ShardSplit>, Vec<ShardSplit>)> {
    let axis = if merge_on_key { "key" } else { "r-clock" };
    // Returns the range's span on the merge axis, then on the other axis.
    let spans = |r: &RangeSpec| {
        let (key, r_clock) = ((r.key_begin, r.key_end), (r.r_clock_begin, r.r_clock_end));
        if merge_on_key {
            (key, r_clock)
        } else {
            (r_clock, key)
        }
    };

    let mut groups: BTreeMap<(u32, u32), Vec<(RangeSpec, ShardSplit)>> = BTreeMap::new();
    for shard in shards {
        let range = labels::shard::decode_range_spec(&shard.labels)?;
        groups
            .entry(spans(&range).1)
            .or_default()
            .push((range, shard));
    }

    let (mut merged, mut deleted, mut unpaired) = (Vec::new(), Vec::new(), Vec::new());

    for mut group in groups.into_values() {
        group.sort_by_key(|(range, _)| spans(range).0);
        let mut group = group.into_iter();

        while let Some((mut range, lhs)) = group.next() {
            let Some((rhs_range, rhs)) = group.next() else {
                unpaired.push(lhs);
                break;
            };
            let (_, lhs_end) = spans(&range).0;
            let (rhs_begin, rhs_end) = spans(&rhs_range).0;

            anyhow::ensure!(
                lhs_end.checked_add(1) == Some(rhs_begin),
                "shards {} and {} are not adjacent on {axis}",
                lhs.id,
                rhs.id,
            );
            if merge_on_key {
                range.key_end = rhs_end;
            } else {
                range.r_clock_end = rhs_end;
            }
            merged.push(ShardSplit {
                labels: labels::shard::encode_range_spec(lhs.labels.clone(), &range),
                ..lhs
            });
            deleted.push(rhs);
        }
    }
    anyhow::ensure!(!merged.is_empty(), "no two shards can merge on {axis}");

    Ok((merged, deleted, unpaired))
}

#[cfg(test)]
mod test {
    use super::*;

    // Test shards are named "{key_begin}-{key_end}/{r_clock_begin}-{r_clock_end}", in hex.
    fn shard(name: &str) -> ShardSplit {
        let v: Vec<u32> = (name.split(['-', '/']))
            .map(|v| u32::from_str_radix(v, 16).unwrap())
            .collect();
        let range = RangeSpec {
            key_begin: v[0],
            key_end: v[1],
            r_clock_begin: v[2],
            r_clock_end: v[3],
        };
        ShardSplit {
            id: name.to_string(),
            labels: labels::shard::encode_range_spec(Default::default(), &range),
            mod_revision: 1,
            primary_hints: None,
        }
    }

    fn name(s: &ShardSplit) -> String {
        let r = labels::shard::decode_range_spec(&s.labels).unwrap();
        let (kb, ke, rb, re) = (r.key_begin, r.key_end, r.r_clock_begin, r.r_clock_end);
        format!("{kb:x}-{ke:x}/{rb:x}-{re:x}")
    }

    #[test]
    fn test_pair_shards() {
        // Each case reads "{axis}: {shards} => {merged} | {deleted} | {unpaired}", or the error.
        let cases = [
            "key: 8-f/0-f 0-7/0-f => 0-f/0-f | 8-f/0-f |",
            "r-clock: 0-f/0-7 0-f/8-f => 0-f/0-f | 0-f/8-f |",
            "key: 0-7/0-7 8-f/0-7 0-7/8-f 8-f/8-f => 0-f/0-7 0-f/8-f | 8-f/0-7 8-f/8-f |",
            "key: 0-3/0-f 4-7/0-f 8-f/0-f => 0-7/0-f | 4-7/0-f | 8-f/0-f",
            "key: 0-3/0-f 8-f/0-f => shards 0-3/0-f and 8-f/0-f are not adjacent on key",
            "key: 0-7/0-f 8-f/0-7 8-f/8-f => no two shards can merge on key",
        ];
        for case in cases {
            let (axis, rest) = case.split_once(": ").unwrap();
            let (shards, expect) = rest.split_once(" => ").unwrap();
            let names = |v: Vec<ShardSplit>| v.iter().map(name).collect::<Vec<_>>().join(" ");

            let actual = match pair_shards(shards.split(' ').map(shard).collect(), axis == "key") {
                Ok((m, d, u)) => format!("{} | {} | {}", names(m), names(d), names(u)),
                Err(err) => err.to_string(),
            };
            assert_eq!(actual.trim_end(), expect, "case: {case}");
        }
    }
}
