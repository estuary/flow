//! Filtered reads of the caller's task log journal over GraphQL SSE.

use super::{JsonObject, UInt64};
use futures::StreamExt;
use std::sync::Arc;
use std::time::Duration;
use types::{TaskLogBatch, TaskLogMode, TaskLogRead, TaskLogsInput};

mod access;
mod cursor;
#[cfg(test)]
mod test;
mod types;
pub(crate) use access::Reads;

#[derive(Clone, Copy, Debug)]
pub(super) enum Failure {
    Forbidden,
    InvalidInput,
    InvalidCursor,
    Unavailable,
    Busy,
}

impl Failure {
    pub fn details(self) -> (&'static str, &'static str) {
        match self {
            Self::Forbidden => ("FORBIDDEN", "Task log access denied"),
            Self::InvalidInput => ("INVALID_INPUT", "Invalid task log request"),
            Self::InvalidCursor => ("INVALID_CURSOR", "The log checkpoint is invalid or expired"),
            Self::Unavailable => ("UNAVAILABLE", "Task logs are temporarily unavailable"),
            Self::Busy => ("RATE_LIMITED", "Too many concurrent log reads"),
        }
    }
}

impl From<Failure> for async_graphql::Error {
    fn from(failure: Failure) -> Self {
        let (code, message) = failure.details();
        let mut error = Self::new(message);
        error.source = Some(Arc::new(failure));
        error
            .extensions
            .get_or_insert_with(Default::default)
            .set("code", code);
        error
    }
}

#[derive(Debug, Default)]
pub(super) struct TaskLogsQuery;

#[async_graphql::Object]
impl TaskLogsQuery {
    /// Select the viewer for a task the caller may read. DIRECT reads the journal in the browser.
    async fn task_log_mode(
        &self,
        ctx: &async_graphql::Context<'_>,
        task: String,
    ) -> async_graphql::Result<TaskLogMode> {
        let app = ctx.data::<Arc<crate::App>>()?;
        let grant = access::authorize(ctx.data()?, task).await?;
        Ok(
            if access::eligible(app, &grant.task, grant.plane.control_id, &grant.shard)
                .await
                .is_ok_and(|spec| spec.is_some())
            {
                TaskLogMode::Filtered
            } else {
                TaskLogMode::Direct
            },
        )
    }
}

// A lagging replica may report an earlier head than a valid checkpoint.
// History stays pinned. Follow needs the current head to detect a blocked read.
fn resume_at(
    mut saved: task_logs::Cursor,
    read: TaskLogRead,
    head: i64,
) -> Result<task_logs::Cursor, Failure> {
    if head < saved.head.max(saved.next) {
        return Err(Failure::Unavailable);
    }
    if read == TaskLogRead::Follow {
        saved.head = head;
    }
    Ok(saved)
}

pub struct SubscriptionRoot;

#[async_graphql::Subscription]
impl SubscriptionRoot {
    /// Search retained history or follow new records. Use POST /api/graphql/stream.
    async fn task_logs(
        &self,
        ctx: &async_graphql::Context<'_>,
        input: TaskLogsInput,
    ) -> async_graphql::Result<impl futures::Stream<Item = async_graphql::Result<TaskLogBatch>>>
    {
        let app = ctx.data::<Arc<crate::App>>()?;
        let env = ctx.data::<crate::Envelope>()?;
        let grant = access::authorize(env, input.task).await?;
        let read = input.read;
        let filter = input.filter.unwrap_or_default().validate(read)?;
        if !(1..=500).contains(&input.limit) {
            return Err(Failure::InvalidInput.into());
        }
        let spec = access::eligible(app, &grant.task, grant.plane.control_id, &grant.shard)
            .await?
            .ok_or(Failure::Forbidden)?;
        let access = access::Access {
            app: app.clone(),
            subject: env.subject()?.clone(),
            task: grant.task.clone(),
            spec,
            plane: grant.plane.control_id,
            journal: grant.journal.clone(),
            shard: grant.shard.clone(),
            expires: grant.expires,
        };
        let cursors = cursor::Cursors::new(
            &grant,
            spec,
            env.claims()?,
            &app.task_log_reads.signer,
            &filter,
        );
        let resume = input
            .cursor
            .as_deref()
            .map(|c| cursors.decode(read, c))
            .transpose()?;
        let permit = access::Permit::acquire(app, &access.subject, &access.task, read)?;
        let duration = Duration::from_secs(if read == TaskLogRead::History { 10 } else { 30 });
        let deadline = tokio::time::Instant::now() + duration;
        let valid_for = (tokens::DateTime::from_timestamp_secs(access.expires as i64)
            .ok_or(Failure::Forbidden)?
            - tokens::now())
        .to_std()
        .map_err(|_| Failure::Forbidden)?;
        let expires = tokio::time::Instant::now() + valid_for;
        let first_check = tokio::time::Instant::now() + Duration::from_secs(5);
        let client = grant.client()?;
        let current = tokio::time::timeout_at(
            deadline.min(expires),
            task_logs::open(&client, &access.journal),
        )
        .await
        .map_err(|_| {
            tracing::warn!("task log journal open timed out");
            Failure::Unavailable
        })?
        .map_err(|_| {
            tracing::warn!("task log journal open failed");
            Failure::Unavailable
        })?;
        let start = match resume {
            Some(saved) => resume_at(saved, read, current.head)?,
            None => current,
        };
        let live = read == TaskLogRead::Follow;
        let follow_cursor = (!live && filter.until.is_none() && resume.is_none())
            .then(|| cursors.encode(TaskLogRead::Follow, current));
        let limit = input.limit as usize;
        Ok(async_stream::stream! {
            let _permit = permit;
            let mut next_check = first_check;
            yield Ok(TaskLogBatch::open(read, &cursors, start, follow_cursor));
            let limits = task_logs::Limits {
                rows: limit,
                duration: deadline.saturating_duration_since(tokio::time::Instant::now()),
                ..Default::default()
            };
            let mut batches = std::pin::pin!(task_logs::scan(
                client, access.journal.clone(), read.into(), start, filter, limits,
            ));
            loop {
                // Re-evaluate even while blocked at the head of a quiet journal.
                // Check on resumption too, after HTTP backpressure.
                if tokio::time::Instant::now() >= expires {
                    yield Err(Failure::Forbidden.into());
                    break;
                }
                if tokio::time::Instant::now() >= next_check {
                    if let Err(error) = access.check().await {
                        yield Err(error.into());
                        break;
                    }
                    next_check = tokio::time::Instant::now() + Duration::from_secs(5);
                }
                let next = tokio::select! {
                    biased;
                    _ = tokio::time::sleep_until(next_check.min(expires)) => continue,
                    item = batches.next() => item,
                };
                let Some(next) = next else { break };
                let Ok(batch) = next else {
                    tracing::warn!("task log journal scan failed");
                    yield Err(Failure::Unavailable.into());
                    break;
                };
                let terminal = batch.stop.is_some();
                yield Ok(TaskLogBatch::from_scan(read, &cursors, batch));
                if terminal { break; }
            }
        })
    }
}
