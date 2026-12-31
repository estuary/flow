// Protocol primitives for joining over connecting shards.
mod join;
use join::{JoinOutcome, JoinSlot, PendingJoin, validate as validate_join};

pub mod close_policy;
pub mod frontier_mapping;
mod service;
mod shuffle;

// Task-specific handling.
pub mod capture; // `pub` because it's directly used by shard actor.
mod derive;
mod materialize;

pub use service::Service;
pub use shuffle::{ShuffleServiceFactory, ShuffleSession, ShuffleSessionFactory};

#[cfg(test)]
pub(crate) mod fixtures;

/// Await `logged`, which waits for as long as the task's logs journal is stalled.
/// A Leader can't read from its shards meanwhile, so give up if one hangs up.
/// Otherwise a shard couldn't be reassigned until the journal recovers.
async fn log_while_connected<M>(
    logged: impl Future<Output = anyhow::Result<()>>,
    shard_tx: &[tokio::sync::mpsc::UnboundedSender<tonic::Result<M>>],
) -> anyhow::Result<()> {
    let closed = shard_tx.iter().map(|tx| Box::pin(tx.closed()));

    tokio::select! {
        biased;
        result = logged => result,
        ((), shard_index, _) = futures::future::select_all(closed) => {
            anyhow::bail!("shard {shard_index} hung up while the task's logs were waiting to be written")
        }
    }
}

/// Converge recovered RocksDB state toward its authoritative checkpoints:
/// each iteration `reconcile`s the scanned baseline, and the first step whose
/// trigger fires returns the incremental Persist that clears it, which is
/// `apply`d (stamped with `seq_no` and `rescan`) before the loop continues
/// with the fresh scan it returns. It converges once `reconcile` yields no
/// Persist, meaning no trigger fires against the scanned state. Every
/// reconcile step clears its own trigger and fires at most once per startup,
/// so the iteration bound is a backstop against implementation error rather
/// than a convergence heuristic.
///
/// `state` is caller context threaded through `apply` by value, so `apply`'s
/// Future owns its inputs (keeping it `Send` when they are).
async fn reconcile_loop<B, S, Fut>(
    mut state: S,
    mut scanned: B,
    mut reconcile: impl FnMut(&B) -> anyhow::Result<Option<crate::proto::Persist>>,
    mut apply: impl FnMut(S, crate::proto::Persist) -> Fut,
) -> anyhow::Result<(S, B)>
where
    Fut: std::future::Future<Output = anyhow::Result<(S, B)>>,
{
    const MAX_RECONCILE_ITERATIONS: u64 = 5;

    for iteration in 1..=MAX_RECONCILE_ITERATIONS {
        let Some(mut persist) = reconcile(&scanned)? else {
            return Ok((state, scanned));
        };
        persist.seq_no = iteration;
        persist.rescan = true;

        service_kit::event!(
            tracing::Level::INFO,
            "leader",
            iteration,
            "persisting reconciled startup baseline and re-scanning",
        );

        (state, scanned) = apply(state, persist).await?;
    }
    anyhow::bail!(
        "startup reconciliation did not converge after {MAX_RECONCILE_ITERATIONS} iterations"
    )
}

/// Shard-label feature flag (under the `estuary.dev/flag/` prefix) that, when
/// set to `"true"`, tells the leader to drop V1 rollback support for the task.
const DROP_V1_ROLLBACK_FLAG: &str = "drop-runtime-v1-rollback";

/// Reports whether `flags` (an `ops::ShardLabeling.flags` map) sets `flag` to
/// `"true"`, mirroring the Go runtime's feature-flag convention.
fn flag_enabled(flags: &std::collections::BTreeMap<String, String>, flag: &str) -> bool {
    flags.get(flag).map(String::as_str) == Some("true")
}

#[cfg(test)]
mod tests {
    /// A reconcile step that never clears its trigger hits the iteration cap:
    /// the backstop against a step failing to self-clear.
    #[tokio::test]
    async fn reconcile_loop_bails_when_not_converging() {
        let err = super::reconcile_loop(
            (),
            (),
            |()| Ok(Some(crate::proto::Persist::default())),
            |(), _persist| async move { Ok(((), ())) },
        )
        .await
        .unwrap_err();

        assert!(
            format!("{err:?}").contains("did not converge"),
            "expected non-convergence bail, got {err:?}"
        );
    }

    /// A Leader waiting on a stalled logs journal must still end with its shards.
    #[tokio::test]
    async fn waiting_to_log_ends_when_a_shard_hangs_up() {
        let (tx0, _rx0) = tokio::sync::mpsc::unbounded_channel::<tonic::Result<()>>();
        let (tx1, rx1) = tokio::sync::mpsc::unbounded_channel();
        let shard_tx = [tx0, tx1];

        let mut logged = Box::pin(super::log_while_connected(
            std::future::pending(),
            &shard_tx,
        ));
        assert!(futures::poll!(&mut logged).is_pending());
        drop(rx1);
        insta::assert_snapshot!(
            logged.await.unwrap_err(),
            @"shard 1 hung up while the task's logs were waiting to be written"
        );

        // A log which needn't wait succeeds regardless.
        super::log_while_connected(async { Ok(()) }, &shard_tx)
            .await
            .unwrap();
    }
}
