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
pub(super) enum TaskLogPhase {
    Open,
    Progress,
    Results,
    Stop,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, async_graphql::Enum)]
pub(super) enum TaskLogCoverage {
    /// Older retained records may still match.
    Partial,
    /// All records in the retained snapshot were checked.
    Complete,
    /// A gap, stalled read or unreadable record prevents a definitive result.
    Incomplete,
    Live,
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
    phase: TaskLogPhase,
    /// Descending journal position, including when following.
    rows: Vec<TaskLogRecord>,
    coverage: TaskLogCoverage,
    /// Advance only after applying the entire batch, even if it has no matches.
    cursor: Option<String>,
    /// Start following at the original history head. Only on open-ended history OPEN.
    follow_cursor: Option<String>,
    stopped_by: Option<TaskLogStop>,
    /// Contiguous journal bytes covered in this request.
    examined_bytes: UInt64,
    /// Includes rereads and decoded fragment prefixes.
    work_bytes: UInt64,
    /// Unreadable or oversized records across all pages of this scan.
    skipped_records: UInt64,
    /// Some bytes before the retained floor are unavailable.
    prefix_unavailable: bool,
}

impl TaskLogBatch {
    pub fn open(
        read: TaskLogRead,
        cursors: &super::cursor::Cursors,
        start: task_logs::Cursor,
        follow_cursor: Option<String>,
    ) -> Self {
        Self {
            phase: TaskLogPhase::Open,
            rows: Vec::new(),
            coverage: coverage(read, start.skipped, None),
            cursor: Some(cursors.encode(read, start)),
            follow_cursor,
            stopped_by: None,
            examined_bytes: UInt64(0),
            work_bytes: UInt64(0),
            skipped_records: UInt64(start.skipped),
            prefix_unavailable: start.floor > 0,
        }
    }

    pub fn from_scan(
        read: TaskLogRead,
        cursors: &super::cursor::Cursors,
        batch: task_logs::Batch,
    ) -> Self {
        let phase = if batch.stop.is_some() {
            TaskLogPhase::Stop
        } else if batch.rows.is_empty() {
            TaskLogPhase::Progress
        } else {
            TaskLogPhase::Results
        };
        let resumable = !matches!(
            batch.stop,
            Some(task_logs::Stop::Exhausted | task_logs::Stop::Gap | task_logs::Stop::Stalled)
        );
        Self {
            phase,
            coverage: coverage(read, batch.cursor.skipped, batch.stop),
            rows: batch.rows.into_iter().map(Into::into).collect(),
            cursor: resumable.then(|| cursors.encode(read, batch.cursor)),
            follow_cursor: None,
            stopped_by: batch.stop.map(Into::into),
            examined_bytes: UInt64(batch.stats.examined),
            work_bytes: UInt64(batch.stats.work),
            skipped_records: UInt64(batch.cursor.skipped),
            prefix_unavailable: batch.cursor.floor > 0,
        }
    }
}

fn coverage(read: TaskLogRead, skipped: u64, stop: Option<task_logs::Stop>) -> TaskLogCoverage {
    if skipped > 0 || matches!(stop, Some(task_logs::Stop::Gap | task_logs::Stop::Stalled)) {
        TaskLogCoverage::Incomplete
    } else if read == TaskLogRead::Follow {
        TaskLogCoverage::Live
    } else if stop == Some(task_logs::Stop::Exhausted) {
        TaskLogCoverage::Complete
    } else {
        TaskLogCoverage::Partial
    }
}

#[test]
fn coverage_distinguishes_a_quiet_tail_from_a_stall() {
    use TaskLogCoverage::{Incomplete, Live};
    use TaskLogRead::{Follow, History};
    use task_logs::Stop;
    assert_eq!(coverage(Follow, 0, Some(Stop::Time)), Live);
    assert_eq!(coverage(History, 1, Some(Stop::Exhausted)), Incomplete);
    for read in [History, Follow] {
        for stop in [Stop::Stalled, Stop::Gap] {
            assert_eq!(coverage(read, 0, Some(stop)), Incomplete);
        }
    }
}
