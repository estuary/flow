use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;
use validator::Validate;

/// A ShardTemplate configures how shards process a catalog task.
#[derive(Serialize, Deserialize, Debug, Default, JsonSchema, Clone, PartialEq, Validate)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[schemars(example = ShardTemplate::example())]
pub struct ShardTemplate {
    /// # Disable processing of the task's shards.
    #[serde(default, skip_serializing_if = "super::is_false")]
    pub disable: bool,
    /// # Minimum duration of task transactions.
    /// This duration lower-bounds the amount of time during which a transaction
    /// must process documents before it must flush and commit.
    /// It may run for more time if additional documents are available.
    /// The default value is zero seconds.
    /// Larger values may result in more data reduction, at the cost of
    /// more latency.
    /// EXPERIMENTAL: this field MAY be removed.
    #[serde(
        default,
        with = "humantime_serde",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(schema_with = "super::duration_schema")]
    pub min_txn_duration: Option<std::time::Duration>,
    /// # Maximum duration of task transactions.
    /// This duration upper-bounds the amount of time during which a transaction
    /// may process documents before it must flush and commit.
    /// It may run for less time if there aren't additional ready documents for
    /// it to process.
    /// If not set, the maximum duration defaults to twenty minutes for materializations,
    /// and one second for captures and derivations.
    /// EXPERIMENTAL: this field MAY be removed.
    #[serde(
        default,
        with = "humantime_serde",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(schema_with = "super::duration_schema")]
    pub max_txn_duration: Option<std::time::Duration>,
    /// # Number of hot standbys to keep for each task shard.
    /// Hot standbys of a shard actively replicate the shard's state to another
    /// machine, and are able to be quickly promoted to take over processing for
    /// the shard should its current primary fail.
    /// If not set, then no hot standbys are maintained.
    /// EXPERIMENTAL: this field MAY be removed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "u32")]
    pub hot_standbys: Option<u32>,
    /// # Size of the ring buffer used to sequence documents for exactly-once semantics.
    /// The ring buffer is a performance optimization only:
    /// catalog tasks will replay portions of journals as
    /// needed when messages aren't available in the buffer.
    /// It can remain small if upstream task transactions are small,
    /// but larger transactions will achieve better performance with a
    /// larger ring.
    /// If not set, a reasonable default (currently 65,536) is used.
    /// EXPERIMENTAL: this field is LIKELY to be removed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "u32")]
    pub ring_buffer_size: Option<u32>,
    /// # Size of the reader channel used for decoded documents.
    /// Larger values are recommended for tasks having more than one
    /// shard split and long, bursty transaction durations.
    /// If not set, a reasonable default (currently 4,096) is used.
    /// EXPERIMENTAL: this field is LIKELY to be removed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "u32")]
    pub read_channel_size: Option<u32>,
    /// # Maximum shuffle disk usage before back-pressure, in bytes.
    /// Bounds the aggregate size of buffered, sealed shuffle segment files on a
    /// shard's disk. When exceeded, the shuffle reader back-pressures upstream
    /// journal reads (released once the backlog falls below half).
    /// If not set, the data-plane default (currently 2 GiB) is used.
    /// EXPERIMENTAL: this field MAY be removed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "u64")]
    #[validate(range(min = 67108864))]
    pub shuffle_disk_limit: Option<u64>,
    /// # Target size of transactions, in bytes read.
    /// Counts bytes which the task reads from its source collections, and not
    /// bytes which it writes to its destination.
    /// A smaller target commits more often, which can help an endpoint that is
    /// slow to apply large transactions. It also reduces throughput.
    /// The target is best-effort. A transaction closes once it reaches the
    /// target, so it usually ends somewhat over. Transactions of the source
    /// collections are never divided, and ones which span many journals are
    /// often committed together, so these can exceed the target by far more.
    /// A task also commits together what it reads at once. That's often a few
    /// megabytes, and a target below it has no further effect.
    /// If not set, bytes read do not cause a transaction to commit.
    /// Applies to derivations and materializations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "u64")]
    #[validate(range(min = 1))]
    pub target_txn_bytes: Option<u64>,
    /// # Log level of this tasks's shards.
    /// Log levels may currently be "error", "warn", "info", "debug", or "trace".
    /// If not set, the effective log level is "info".
    // NOTE(johnny): We're not making this an enum because it's likely
    // we'll introduce a modular logging capability.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "String")]
    pub log_level: Option<String>,
    /// # Flags are string-valued feature flags.
    /// Flag names must be valid tokens (Unicode letters, numbers, '-', '_', '.').
    /// Each flag produces a shard label `estuary.dev/flag/<name>`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[validate(nested)]
    pub flags: BTreeMap<super::Token, super::Token>,
}

/// Settings for a persistent disk. Use `{}` for the defaults.
#[derive(Serialize, Deserialize, Debug, Default, JsonSchema, Clone, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PersistentDiskDef {}

/// The `enable-runtime-v2` [`ShardTemplate::flags`] key, which selects the V2
/// task runtime. It's emitted as the `estuary.dev/flag/enable-runtime-v2` shard
/// label (`labels::RUNTIME_V2_FLAG`) at build time.
pub const ENABLE_RUNTIME_V2: &str = "enable-runtime-v2";

/// The `indirect-specs` [`ShardTemplate::flags`] key, which asserts that the
/// task's built spec, its Validate and Apply requests, every hop within the
/// data plane, *and its connector* all handle indirected collections: a
/// per-message `linked_collections` table which bindings name by index,
/// instead of a full `CollectionSpec` inlined in every binding.
///
/// The assertion is end-to-end and its only valid value is `"true"`. A
/// connector which hasn't been updated simply doesn't work with a task that
/// truly needs this flag -- such tasks don't function today in any case.
pub const INDIRECT_SPECS: &str = "indirect-specs";

impl ShardTemplate {
    /// Reports whether this task selects the V2 runtime, mirroring the reactor's
    /// per-type rule. Captures and materializations have ratcheted to V2 unless
    /// explicitly pinned false; derivations remain an explicit opt-in.
    pub fn uses_runtime_v2(&self, task_type: super::CatalogType) -> bool {
        let flag = self
            .flags
            .get(&super::Token::new(ENABLE_RUNTIME_V2))
            .map(super::Token::as_str);

        match task_type {
            super::CatalogType::Capture => flag != Some("false"),
            super::CatalogType::Materialization => flag != Some("false"),
            super::CatalogType::Collection => flag == Some("true"),
            super::CatalogType::Test => false,
        }
    }

    pub fn example() -> Self {
        Self {
            max_txn_duration: Some(Duration::from_secs(30)),
            hot_standbys: Some(1),
            ..Default::default()
        }
    }
    pub fn is_empty(&self) -> bool {
        let ShardTemplate {
            disable,
            min_txn_duration: o1,
            max_txn_duration: o2,
            hot_standbys: o3,
            ring_buffer_size: o4,
            read_channel_size: o5,
            shuffle_disk_limit: o6,
            target_txn_bytes: o7,
            log_level: o8,
            flags,
        } = self;

        !disable
            && o1.is_none()
            && o2.is_none()
            && o3.is_none()
            && o4.is_none()
            && o5.is_none()
            && o6.is_none()
            && o7.is_none()
            && o8.is_none()
            && flags.is_empty()
    }
}

#[cfg(test)]
mod test {
    use super::{ENABLE_RUNTIME_V2, ShardTemplate};

    fn shards(flag: Option<&str>) -> ShardTemplate {
        ShardTemplate {
            flags: flag
                .map(|value| {
                    [(
                        crate::Token::new(ENABLE_RUNTIME_V2),
                        crate::Token::new(value),
                    )]
                    .into_iter()
                    .collect()
                })
                .unwrap_or_default(),
            ..Default::default()
        }
    }

    #[test]
    fn runtime_v2_selection_matches_reactor_defaults() {
        use crate::CatalogType::{Capture, Collection, Materialization};

        assert!(shards(None).uses_runtime_v2(Capture));
        assert!(shards(Some("true")).uses_runtime_v2(Capture));
        assert!(!shards(Some("false")).uses_runtime_v2(Capture));
        assert!(shards(None).uses_runtime_v2(Materialization));
        assert!(!shards(None).uses_runtime_v2(Collection));

        for task_type in [Collection, Materialization] {
            assert!(shards(Some("true")).uses_runtime_v2(task_type));
            assert!(!shards(Some("false")).uses_runtime_v2(task_type));
        }
    }
}
