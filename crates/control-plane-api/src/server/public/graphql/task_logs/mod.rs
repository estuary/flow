//! Filtered reads of the caller's task log journal over GraphQL SSE.

use super::{JsonObject, UInt64};
use futures::StreamExt;
use std::sync::Arc;
use std::time::Duration;
use tokio::time;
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

impl From<Failure> for async_graphql::Error {
    fn from(failure: Failure) -> Self {
        let (code, message) = match failure {
            Failure::Forbidden => ("FORBIDDEN", "Task log access denied"),
            Failure::InvalidInput => ("INVALID_INPUT", "Invalid task log request"),
            Failure::InvalidCursor => {
                ("INVALID_CURSOR", "The log checkpoint is invalid or expired")
            }
            Failure::Unavailable => ("UNAVAILABLE", "Task logs are temporarily unavailable"),
            Failure::Busy => ("RATE_LIMITED", "Too many concurrent log reads"),
        };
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
        match grant.eligible(app, &grant.shard).await {
            Ok(Some(_)) => Ok(TaskLogMode::Filtered),
            _ => Ok(TaskLogMode::Direct),
        }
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
        let spec = grant
            .eligible(app, &grant.shard)
            .await?
            .ok_or(Failure::Forbidden)?;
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
        let permit = access::Permit::acquire(app, &grant, read)?;
        let now = time::Instant::now();
        let deadline =
            now + Duration::from_secs(if read == TaskLogRead::History { 10 } else { 30 });
        let expiry = tokens::DateTime::from_timestamp_secs(grant.expires as i64)
            .ok_or(Failure::Forbidden)?;
        let expires = now
            + (expiry - tokens::now())
                .to_std()
                .map_err(|_| Failure::Forbidden)?;
        let client = grant.client()?;
        let current = match time::timeout_at(
            deadline.min(expires),
            task_logs::open(&client, &grant.journal),
        )
        .await
        {
            Ok(Ok(cursor)) => cursor,
            _ => {
                tracing::warn!("task log journal open failed");
                return Err(Failure::Unavailable.into());
            }
        };
        let start = match resume {
            Some(saved) => resume_at(saved, read, current.head)?,
            None => current,
        };
        let mut initial = TaskLogBatch::new(&cursors, read, start, vec![], None);
        if read == TaskLogRead::History && resume.is_none() && filter.until.is_none() {
            initial.follow_cursor = Some(cursors.encode(TaskLogRead::Follow, current));
        }
        Ok(async_stream::try_stream! {
            let _permit = permit;
            yield initial;
            let limits = task_logs::Limits {
                rows: input.limit as usize,
                duration: deadline.saturating_duration_since(time::Instant::now()),
                ..Default::default()
            };
            let mut batches = std::pin::pin!(task_logs::scan(
                client, grant.journal.clone(), read.into(), start, filter, limits,
            ));
            // Check quiet streams and recheck before resuming after HTTP backpressure.
            let mut check_at = now + Duration::from_secs(5);
            loop {
                if time::Instant::now() >= expires {
                    Err(Failure::Forbidden)?;
                }
                if time::Instant::now() >= check_at {
                    grant.check(app, spec).await?;
                    check_at = time::Instant::now() + Duration::from_secs(5);
                }
                let item = tokio::select! {
                    biased;
                    _ = time::sleep_until(check_at.min(expires)) => continue,
                    item = batches.next() => item,
                };
                let Some(batch) = item else { break };
                let batch = batch.map_err(|_| {
                    tracing::warn!("task log journal scan failed");
                    Failure::Unavailable
                })?;
                yield TaskLogBatch::new(&cursors, read, batch.cursor, batch.rows, batch.stop);
                if batch.stop.is_some() { break; }
            }
        })
    }
}
