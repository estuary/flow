use crate::matcher::Matcher;
use crate::window::{Framer, Window};
use crate::{Filter, Record};
use futures::StreamExt;
use proto_gazette::broker;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub enum Read {
    History,
    Follow,
}

/// History reads below next. Follow reads at or above next. Both start at
/// the same write head. On each follow renewal set head to the latest
/// observed write head so the scanner can distinguish a stall from an idle tail.
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub struct Cursor {
    pub floor: i64,
    pub head: i64,
    pub next: i64,
    pub skipped: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub rows: usize,
    pub result_bytes: usize,
    pub work_bytes: u64,
    pub duration: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            rows: 100,
            result_bytes: 2 << 20,
            work_bytes: 1 << 30,
            duration: Duration::from_secs(10),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    Exhausted,
    Limit,
    Bytes,
    Time,
    Gap,
    Stalled,
}

#[derive(Default, Clone, Copy, Debug)]
pub struct Stats {
    /// Contiguous bytes committed to the cursor in this operation.
    pub examined: u64,
    /// Bytes processed, including rereads and decompression of prefixes.
    pub work: u64,
}

/// Empty batches indicate progress. Exactly one terminal batch follows a
/// successful scan. Dropping the stream drops the broker or HTTP request.
pub struct Batch {
    pub cursor: Cursor,
    pub rows: Vec<Record>,
    pub stats: Stats,
    pub stop: Option<Stop>,
}

async fn metadata(
    client: &gazette::journal::Client,
    journal: &str,
    offset: i64,
    block: bool,
) -> gazette::Result<broker::ReadResponse> {
    let mut stream = std::pin::pin!(client.clone().read(broker::ReadRequest {
        journal: journal.to_string(),
        offset,
        block,
        metadata_only: true,
        do_not_proxy: true,
        ..Default::default()
    }));
    stream
        .next()
        .await
        .ok_or(gazette::Error::UnexpectedEof)?
        .map_err(|err| err.inner)
}

pub async fn open(client: &gazette::journal::Client, journal: &str) -> gazette::Result<Cursor> {
    use broker::Status::{OffsetNotYetAvailable, Suspended};
    use gazette::Error::BrokerStatus;

    // A new replica may still be loading its index. A resumed spool
    // can also start above zero. ListFragments waits for the first
    // refresh and includes unpersisted spools.
    let listing = match metadata(client, journal, 0, false).await {
        Ok(m) if m.write_head > 0 => return at_head(m.offset, m.write_head),
        Ok(_) | Err(BrokerStatus(OffsetNotYetAvailable)) => {
            client
                .list_fragments(broker::FragmentsRequest {
                    journal: journal.to_string(),
                    page_limit: 1,
                    ..Default::default()
                })
                .await
        }
        Err(err) => Err(err),
    };
    match listing {
        Ok(list) if !list.fragments.is_empty() => {
            let first = list.fragments[0]
                .spec
                .as_ref()
                .ok_or(gazette::Error::UnexpectedEof)?;
            let m = metadata(client, journal, first.begin, false).await?;
            if m.write_head < first.end {
                return Err(BrokerStatus(OffsetNotYetAvailable));
            }
            return at_head(m.offset, m.write_head);
        }
        Ok(_) | Err(BrokerStatus(Suspended)) => (),
        Err(err) => return Err(err),
    }

    // Following an empty journal starts at its resumption offset.
    // Waiting at zero could block on bytes that have already expired.
    let list = client
        .list(broker::ListRequest {
            selector: Some(broker::LabelSelector {
                include: Some(labels::build_set([("name", journal)])),
                exclude: None,
            }),
            ..Default::default()
        })
        .await?;
    let spec = list
        .journals
        .first()
        .and_then(|j| j.spec.as_ref())
        .ok_or(BrokerStatus(broker::Status::JournalNotFound))?;
    let offset = spec.suspend.as_ref().map_or(0, |s| s.offset);
    at_head(offset, offset)
}

fn at_head(floor: i64, head: i64) -> gazette::Result<Cursor> {
    if floor < 0 || head < floor {
        return Err(gazette::Error::Protocol("invalid log journal interval"));
    }
    Ok(Cursor {
        floor,
        head,
        next: head,
        skipped: 0,
    })
}

struct Span {
    begin: i64,
    end: i64,
    partial: bool,
    end_of_fragment: bool,
}

/// Gazette streams forward from a byte offset. Spools support cheap seeks.
/// A persisted fragment may require decoding its prefix even for a small
/// suffix read. Reserve that work before reading any of its contents.
fn plan(
    meta: &broker::ReadResponse,
    read: Read,
    cursor: Cursor,
    offset: i64,
    available: u64,
    window: i64,
) -> Result<Span, Stop> {
    let fragment = meta.fragment.as_ref().ok_or(Stop::Gap)?;
    let first = fragment.begin.max(cursor.floor);
    if meta.offset != offset || first > offset || fragment.end <= offset {
        return Err(Stop::Gap);
    }
    let (begin, end) = match read {
        Read::History if fragment.mod_time == 0 => {
            let span = available.min(window as u64) as i64;
            ((cursor.next - span).max(first), cursor.next)
        }
        Read::History => (first, cursor.next),
        // Keep the same blocking RPC open across new appends to the spool.
        // In particular, do not select another replica at every write head.
        Read::Follow if fragment.mod_time == 0 => {
            let span = available.min(i64::MAX as u64) as i64;
            (cursor.next, cursor.next.saturating_add(span))
        }
        Read::Follow => (cursor.next, fragment.end),
    };
    let prefix = if fragment.mod_time == 0 {
        0
    } else {
        (begin - fragment.begin) as u64
    };
    let budget = available.saturating_sub(prefix);
    let length = (end - begin) as u64;
    if budget == 0 || (read == Read::History && length > budget) {
        return Err(Stop::Bytes);
    }
    let end = begin + length.min(budget) as i64;
    Ok(Span {
        begin,
        end,
        partial: read == Read::History && begin > first,
        end_of_fragment: end == fragment.end,
    })
}

pub fn scan(
    client: gazette::journal::Client,
    journal: String,
    read: Read,
    mut cursor: Cursor,
    filter: Filter,
    limits: Limits,
) -> impl futures::Stream<Item = gazette::Result<Batch>> + Send {
    async_stream::try_stream! {
        let deadline = Instant::now() + limits.duration;
        let mut progress = Instant::now();
        let initial = cursor.next;
        let matcher = Matcher::new(filter);
        let mut stats = Stats::default();
        let mut remaining = limits.rows;
        let mut capacity = limits.result_bytes;
        let mut window = 1i64 << 20;
        let mut stop = 'scan: loop {
            if read == Read::History && cursor.next == cursor.floor { break Stop::Exhausted; }
            if remaining == 0 { break Stop::Limit; }
            if capacity == 0 || stats.work >= limits.work_bytes { break Stop::Bytes; }
            if Instant::now() >= deadline { break Stop::Time; }

            // Look up just the fragment covering the next byte. Persist
            // times and adjacent log timestamps cannot exclude older events.
            let offset = match read {
                Read::History => cursor.next - 1,
                Read::Follow => cursor.next,
            };
            let lookup = metadata(&client, &journal, offset, true);
            let meta = match timeout_at(deadline, lookup).await {
                Err(_) => break Stop::Time,
                // A fully suspended journal has no broker to block on.
                Ok(Err(gazette::Error::BrokerStatus(broker::Status::Suspended))) if read == Read::Follow => {
                    tokio::time::sleep_until(deadline.min(Instant::now() + Duration::from_secs(1))).await;
                    continue;
                }
                Ok(result) => result?,
            };
            let Span { begin, end, partial, end_of_fragment } =
                match plan(&meta, read, cursor, offset, limits.work_bytes - stats.work, window) {
                    Ok(span) => span,
                    Err(reason) => break reason,
                };
            let mut framer = Framer::new(begin, partial);
            let mut response = std::pin::pin!(client.clone().read(broker::ReadRequest {
                journal: journal.clone(),
                offset: begin,
                end_offset: end,
                // The replica serving content may still be applying the
                // append observed by the replica which served metadata.
                // Wait up to the scan deadline for the requested offset.
                block: true,
                do_not_proxy: true,
                ..Default::default()
            }));
            let mut boundary = begin;
            while framer.offset < end {
                let mut out = Window::new(read, boundary, remaining, capacity);
                loop {
                    if Instant::now() >= deadline { break 'scan Stop::Time; }
                    let Ok(item) = timeout_at(deadline, response.next()).await else {
                        break 'scan Stop::Time;
                    };
                    let Some(item) = item else { break 'scan Stop::Gap };
                    let item = item.map_err(|err| err.inner)?;
                    if item.offset != framer.offset { break 'scan Stop::Gap; }
                    // The content RPC can resolve to a different replica or a
                    // newly persisted fragment. Charge its actual prefix before
                    // polling the stream again to start decompression.
                    if let Some(fragment) = item.fragment {
                        if fragment.mod_time != 0 {
                            let prefix = item.offset.abs_diff(fragment.begin);
                            if prefix > (limits.work_bytes - stats.work).saturating_sub((end - item.offset) as u64) {
                                break 'scan Stop::Bytes;
                            }
                            stats.work += prefix;
                        }
                        continue;
                    }
                    stats.work += item.content.len() as u64;
                    framer.feed(&item.content, &matcher, &mut out);
                    // Only history must see the entire window before delivering
                    // matches. A live catch-up can commit each chunk immediately.
                    if read == Read::Follow || framer.offset == end { break; }
                    if progress.elapsed() >= Duration::from_millis(500) {
                        yield Batch { cursor, rows: vec![], stats, stop: None };
                        progress = Instant::now();
                    }
                    tokio::task::yield_now().await;
                }

                if read == Read::History {
                    if out.end != end { break 'scan Stop::Gap; }
                    if out.begin == end && out.stop.is_none() {
                        // This window only contains the tail of a single line.
                        window = window.saturating_mul(2);
                        continue 'scan;
                    }
                    window = (window.saturating_mul(2)).min(16 << 20);
                } else if out.stop.is_none() && framer.offset == end && out.end != end {
                    // A byte budget can cut through a line, the journal cannot.
                    out.stop = Some(if end_of_fragment { Stop::Gap } else { Stop::Bytes });
                }

                loop {
                    let (rows, cost) = out.take(&mut cursor);
                    remaining -= rows.len();
                    capacity -= cost;
                    stats.examined = initial.abs_diff(cursor.next);
                    if !rows.is_empty() || progress.elapsed() >= Duration::from_millis(500) {
                        yield Batch { cursor, rows, stats, stop: None };
                        progress = Instant::now();
                    }
                    if out.rows.is_empty() { break; }
                }
                if let Some(reason) = out.stop { break 'scan reason; }
                boundary = cursor.next;
                // Already-buffered compressed data may be ready for many polls.
                tokio::task::yield_now().await;
            }
        };
        // A caught-up follower may spend the entire deadline awaiting an
        // append, even if its metadata arrives just before the deadline.
        // Below a known head a blocked read can instead indicate a gap.
        let caught_up = read == Read::Follow && initial >= cursor.head;
        if cursor.next == initial && (stop == Stop::Bytes
            || (!caught_up && stop == Stop::Time))
        {
            stop = Stop::Stalled;
        }
        yield Batch { cursor, rows: vec![], stats, stop: Some(stop) };
    }
}
