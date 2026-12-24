use crate::matcher::{Decision, Matcher};
use crate::{Cursor, Read, Record, Stop};
use std::collections::VecDeque;

/// The input is always forward, including when scanning toward older offsets.
/// Only the newest matches of a completed backward window may be published.
pub(super) struct Window {
    pub read: Read,
    pub rows: VecDeque<Item>,
    bytes: usize,
    limit: usize,
    byte_limit: usize,
    // Cover [begin, end). Each evicted match advances begin past that match,
    // so the next request can still find it.
    pub begin: i64,
    pub end: i64,
    skipped_before: u64,
    skipped: u64,
    pub stop: Option<Stop>,
}

pub(super) struct Item {
    pub record: Record,
    pub cost: usize,
    pub end: i64,
    pub skipped_before: u64,
}

impl Window {
    pub fn new(read: Read, start: i64, limit: usize, byte_limit: usize) -> Self {
        Self {
            read,
            rows: VecDeque::new(),
            bytes: 0,
            limit,
            byte_limit,
            begin: start,
            end: start,
            skipped_before: 0,
            skipped: 0,
            stop: None,
        }
    }

    fn push(&mut self, decision: Decision, end: i64) {
        match decision {
            Decision::Ignore => (),
            Decision::Skip => self.skipped += 1,
            Decision::Match(record) => {
                // Reserve the position's quotes and a separator for the API.
                let cost = serde_json::to_vec(&record)
                    .expect("serializable log record")
                    .len()
                    + 3;
                if self.read == Read::Follow && self.bytes + cost > self.byte_limit {
                    self.stop = Some(Stop::Bytes);
                    return;
                }
                self.rows.push_back(Item {
                    record,
                    end,
                    cost,
                    skipped_before: self.skipped,
                });
                self.bytes += cost;
                if self.read == Read::History {
                    while self.rows.len() > self.limit || self.bytes > self.byte_limit {
                        self.stop = Some(if self.rows.len() > self.limit {
                            Stop::Limit
                        } else {
                            Stop::Bytes
                        });
                        let old = self.rows.pop_front().expect("over limit");
                        self.bytes -= old.cost;
                        self.begin = old.end;
                        self.skipped_before = old.skipped_before;
                    }
                } else if self.rows.len() == self.limit {
                    self.stop = Some(Stop::Limit);
                }
            }
        }
        self.end = end;
    }

    /// Commit only the part of the range covered by this batch. Resuming
    /// after a disconnect must include every row still queued here.
    pub fn take(&mut self, cursor: &mut Cursor) -> (Vec<Record>, usize) {
        let mut rows = Vec::new();
        let mut bytes = 0;
        while !self.rows.is_empty() && rows.len() < 50 {
            let item = match self.read {
                Read::History => self.rows.back(),
                Read::Follow => self.rows.front(),
            }
            .unwrap();
            if bytes + item.cost > 256 << 10 && !rows.is_empty() {
                break;
            }
            let item = match self.read {
                Read::History => self.rows.pop_back(),
                Read::Follow => self.rows.pop_front(),
            }
            .unwrap();
            bytes += item.cost;
            match self.read {
                Read::History => {
                    cursor.next = item.record.position;
                    cursor.skipped += self.skipped - item.skipped_before;
                    self.skipped = item.skipped_before;
                }
                Read::Follow => {
                    cursor.next = item.end;
                    cursor.skipped += item.skipped_before - self.skipped_before;
                    self.skipped_before = item.skipped_before;
                }
            }
            rows.push(item.record);
        }
        if self.rows.is_empty() {
            cursor.next = match self.read {
                Read::History => self.begin,
                Read::Follow => self.end,
            };
            cursor.skipped += self.skipped - self.skipped_before;
        }
        if self.read == Read::Follow {
            rows.reverse();
        }
        (rows, bytes)
    }
}

/// Never accumulate an arbitrarily large record. Skip the initial partial
/// line of a backward window without counting it, as it belongs to the next
/// window. An oversized complete line counts against coverage.
pub(super) struct Framer {
    pub offset: i64,
    partial: bool,
    oversized: bool,
    buf: Vec<u8>,
}

impl Framer {
    pub fn new(offset: i64, partial: bool) -> Self {
        Self {
            offset,
            partial,
            oversized: false,
            buf: Vec::new(),
        }
    }

    pub fn feed(&mut self, mut content: &[u8], matcher: &Matcher, out: &mut Window) {
        while !content.is_empty() {
            let newline = memchr::memchr(b'\n', content);
            let (piece, rest) = content.split_at(newline.map_or(content.len(), |i| i + 1));
            content = rest;
            self.offset += piece.len() as i64;
            if self.partial {
                if newline.is_some() {
                    self.partial = false;
                    out.begin = self.offset;
                    out.end = self.offset;
                }
                continue;
            }
            self.oversized |= self.buf.len() + piece.len() > crate::MAX_INPUT_BYTES;
            if !self.oversized && (!self.buf.is_empty() || newline.is_none()) {
                self.buf.extend_from_slice(piece);
            }
            if newline.is_none() {
                return;
            }
            let decision = if self.oversized {
                Decision::Skip
            } else if self.buf.is_empty() {
                matcher.evaluate(out.end, piece)
            } else {
                matcher.evaluate(out.end, &self.buf)
            };
            self.buf.clear();
            self.oversized = false;
            out.push(decision, self.offset);
            if out.read == Read::Follow && out.stop.is_some() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn split_lines_and_incomplete_coverage() {
        let line = r#"{"ts":"2026-12-14T20:54:29Z","level":"info","message":"hello"}"#;
        let content = format!("partial\n{line}\ninvalid\n{line}\n");
        let matcher = Matcher::new(crate::Filter::default());
        for chunk in 1..=content.len() {
            let mut out = Window::new(Read::History, 0, 1, 1000);
            let mut framer = Framer::new(0, true);
            for part in content.as_bytes().chunks(chunk) {
                framer.feed(part, &matcher, &mut out);
            }
            let head = content.len() as i64;
            let mut cursor = Cursor {
                floor: 0,
                head,
                next: head,
                skipped: 0,
            };
            let (rows, _) = out.take(&mut cursor);
            assert_eq!(rows[0].position, head - line.len() as i64 - 1);
            assert_eq!(cursor.skipped, 1);
            assert_eq!(cursor.next, ("partial\n".len() + line.len() + 1) as i64);
        }
    }

    #[test]
    fn oversized_lines_are_counted_once() {
        let matcher = Matcher::new(crate::Filter::default());
        let mut out = Window::new(Read::Follow, 0, 50, 1 << 20);
        let mut framer = Framer::new(0, false);
        let block = vec![b'x'; 32_736];
        for _ in 0..=crate::MAX_INPUT_BYTES / block.len() {
            framer.feed(&block, &matcher, &mut out);
            assert!(framer.buf.len() <= crate::MAX_INPUT_BYTES);
        }
        framer.feed(b"\n", &matcher, &mut out);
        let mut cursor = Cursor {
            floor: 0,
            head: 0,
            next: 0,
            skipped: 0,
        };
        let (rows, _) = out.take(&mut cursor);
        assert!(rows.is_empty());
        assert_eq!(cursor.next, framer.offset);
        assert_eq!(cursor.skipped, 1);
    }
}
