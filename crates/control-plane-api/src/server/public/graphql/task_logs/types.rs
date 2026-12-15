use super::{JsonObject, UInt64};

#[derive(Clone, Copy, Debug, Eq, PartialEq, async_graphql::Enum)]
pub(super) enum TaskLogMode {
    Direct,
    Filtered,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash, async_graphql::Enum)]
#[graphql(remote = "task_logs::Read")]
pub(super) enum TaskLogRead {
    #[default]
    History,
    Follow,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, async_graphql::Enum)]
#[graphql(remote = "task_logs::Level")]
pub(super) enum TaskLogLevel {
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

#[derive(Default, async_graphql::InputObject)]
pub(super) struct TaskLogFilter {
    /// Any selected level. An empty list matches all levels.
    pub levels: Option<Vec<TaskLogLevel>>,
    /// Inclusive event time.
    pub since: Option<tokens::DateTime>,
    /// Exclusive event time. Omit to allow following new appends.
    pub until: Option<tokens::DateTime>,
    /// Case-insensitive literal in the decoded message or fields (up to 256 UTF-8 bytes).
    pub text: Option<String>,
}

#[derive(async_graphql::InputObject)]
pub(super) struct TaskLogsInput {
    pub task: String,
    #[graphql(default)]
    pub read: TaskLogRead,
    pub filter: Option<TaskLogFilter>,
    /// A checkpoint issued for this task, caller, direction and filter.
    pub cursor: Option<String>,
    /// Maximum matching rows per request (1 through 500).
    #[graphql(default = 100)]
    pub limit: i32,
}

impl TaskLogFilter {
    pub fn validate(self, read: TaskLogRead) -> async_graphql::Result<task_logs::Filter> {
        if (read == TaskLogRead::Follow && self.until.is_some())
            || self.since.zip(self.until).is_some_and(|(a, b)| a >= b)
            || self.text.as_ref().is_some_and(|s| s.len() > 256)
        {
            return Err(super::Failure::InvalidInput.into());
        }
        let mut levels: Vec<_> = self
            .levels
            .unwrap_or_default()
            .into_iter()
            .map(task_logs::Level::from)
            .collect();
        levels.sort_by_key(|level| *level as u8);
        levels.dedup();
        Ok(task_logs::Filter {
            levels,
            since: self.since,
            until: self.until,
            text: self.text.filter(|s| !s.is_empty()),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, async_graphql::Enum)]
#[graphql(remote = "task_logs::Stop")]
pub(super) enum TaskLogStop {
    Exhausted,
    Limit,
    Bytes,
    Time,
    Gap,
    Stalled,
}

#[derive(async_graphql::SimpleObject)]
pub(super) struct TaskLogRecord {
    /// Byte offset within the task's journal. Distinct even on a retried append.
    position: UInt64,
    ts: tokens::DateTime,
    level: TaskLogLevel,
    message: String,
    fields: Option<JsonObject>,
    shard: Option<JsonObject>,
    uuid: Option<String>,
    /// JSON Pointer to the first literal match, omitted above 512 characters.
    match_path: Option<String>,
    match_excerpt: Option<String>,
    /// Large records can have a shortened message and omitted fields.
    truncated: bool,
}

impl From<task_logs::Record> for TaskLogRecord {
    fn from(r: task_logs::Record) -> Self {
        Self {
            position: UInt64(r.position as u64),
            ts: r.ts,
            level: r.level.into(),
            message: r.message,
            fields: r.fields.map(async_graphql::Json),
            shard: r.shard.map(async_graphql::Json),
            uuid: r.uuid.map(|id| id.to_string()),
            match_path: r.match_path,
            match_excerpt: r.match_excerpt,
            truncated: r.truncated,
        }
    }
}

#[derive(async_graphql::SimpleObject)]
pub(super) struct TaskLogBatch {
    /// Descending journal position within each batch.
    rows: Vec<TaskLogRecord>,
    /// Resume after this batch, even when it has no matches.
    cursor: Option<String>,
    /// Follow from the initial history head. Present only on the first open-ended read.
    pub follow_cursor: Option<String>,
    /// Only set on the last batch. EXHAUSTED with no skips covers all retained history.
    stopped_by: Option<TaskLogStop>,
    /// Unreadable or oversized records across all pages of this scan.
    skipped_records: UInt64,
}

impl TaskLogBatch {
    pub fn new(
        cursors: &super::cursor::Cursors,
        read: TaskLogRead,
        cursor: task_logs::Cursor,
        rows: Vec<task_logs::Record>,
        stop: Option<task_logs::Stop>,
    ) -> Self {
        use task_logs::Stop::{Exhausted, Gap, Stalled};
        Self {
            rows: rows.into_iter().map(Into::into).collect(),
            cursor: match stop {
                Some(Exhausted | Gap | Stalled) => None,
                _ => Some(cursors.encode(read, cursor)),
            },
            follow_cursor: None,
            stopped_by: stop.map(Into::into),
            skipped_records: cursor.skipped.into(),
        }
    }
}
