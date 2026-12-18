use super::producer::ProducerState;
use crate::ProducerMap;
use proto_gazette::{broker, uuid};

/// A backfill begin/complete event, parsed from the top-level fields of an
/// ACK_TXN document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackfillEvent {
    BackfillBegin,
    BackfillComplete { truncated_at: uuid::Clock },
}

/// State about an active read, indexed by its `read.id()`.
///
/// Each ReadState represents one (journal, binding) pair and is the
/// complete sequencing context for all producers in that journal.
/// Producer lifecycle events — begin span, extend span, commit,
/// rollback — are self-contained within the ReadState's producer maps.
#[derive(Debug)]
pub struct ReadState {
    /// Index of the binding within `SliceActor::bindings`.
    pub binding_index: u16,
    /// The journal name (canonical, without the `;suffix` read metadata).
    pub journal: Box<str>,
    /// Truncation boundary for this journal: the `estuary.dev/truncated-at`
    /// label clock, or zero when absent. Documents published before it were
    /// superseded by a backfill, so `sequence_document` suppresses their append.
    pub truncated_at: uuid::Clock,
    /// Clock of the latest `BackfillBegin` folded from a committing ACK on this
    /// journal, awaiting the next flush (zero = none).
    pub backfill_begin: uuid::Clock,
    /// Truncation boundary of the latest `BackfillComplete` folded from a
    /// committing ACK on this journal, awaiting the next flush (zero = none).
    pub backfill_complete: uuid::Clock,
    /// Whether a read-start byte gap awaits its first document.
    pub pending_gap: bool,
    /// Producers whose state has been reported in a flush frontier: either from
    /// the initial checkpoint or drained from `unreported` at the start of a
    /// flush cycle.
    pub reported: ProducerMap<ProducerState>,
    /// Producers updated since the last flush cycle started.
    /// Drained into `reported` at the start of each flush.
    pub unreported: ProducerMap<ProducerState>,
    /// End offset of most recently processed document.
    pub read_offset: i64,
    /// Read offset as of last flush (baseline for bytes_read_delta).
    pub prev_read_offset: i64,
    /// Most recent write_head observed for this journal.
    pub write_head: i64,
    /// Write head as of last flush (baseline for bytes_behind_delta).
    pub prev_write_head: i64,
    /// Whether this read stops at the hinted frontier of the transaction its
    /// session is replaying, and how far away that is.
    pub park: Park,
}

/// Recovery parking state of a read.
#[derive(Debug)]
pub enum Park {
    /// Non-recovery read: it resumed with no unresolved hints and never parks.
    Never,
    /// Recovery read: parks once each of these producers commits at-or-above
    /// its hinted Clock. Entries are removed as they resolve.
    When(ProducerMap<uuid::Clock>),
    /// Parked at the hinted frontier: the read's `ReadLines` stream and in-hand
    /// batch were dropped mid-batch, so it sequences nothing further. The
    /// `ReadState` is retained so the resolving flush delta still rides to the
    /// Session.
    Parked,
}

impl ReadState {
    /// Construct a `ReadState` for a read with `reported` producers and `hinted`
    /// causal hints recovered from its checkpoint (see
    /// [`super::state::resolve_checkpoint`]).
    pub fn recovered(
        binding_index: u16,
        journal: Box<str>,
        truncated_at: uuid::Clock,
        reported: ProducerMap<ProducerState>,
        hinted: ProducerMap<uuid::Clock>,
    ) -> Self {
        Self {
            binding_index,
            journal,
            truncated_at,
            backfill_begin: uuid::Clock::zero(),
            backfill_complete: uuid::Clock::zero(),
            pending_gap: false,
            reported,
            unreported: Default::default(),
            read_offset: 0,
            prev_read_offset: 0,
            write_head: 0,
            prev_write_head: 0,
            park: if hinted.is_empty() {
                Park::Never
            } else {
                Park::When(hinted)
            },
        }
    }

    /// Begin the read at its `probed_offset`, which its probe fast-forwarded
    /// from `resume_offset`, noting whether that left a byte gap.
    ///
    /// Delta baselines are seeded at the probed offset. Metrics accumulate
    /// deltas from a zero baseline, and bytes the read skipped are not read.
    /// `write_head` is the journal's head at the probe, so the first flush
    /// reports the read's full backlog as bytes behind.
    ///
    /// A gapped read whose probed offset is the journal's `write_head` is
    /// tailing, and may not receive a document for a long while, if ever.
    /// Every ACK its gap removed or skipped was appended before the probe,
    /// so its gap floor is set from the probe's time, `now`, and returned.
    pub fn on_probed(
        &mut self,
        resume_offset: i64,
        probed_offset: i64,
        write_head: i64,
        now: uuid::Clock,
    ) -> Option<uuid::Clock> {
        self.pending_gap = probed_offset > resume_offset;
        self.read_offset = probed_offset;
        self.prev_read_offset = probed_offset;
        self.write_head = write_head;
        self.prev_write_head = probed_offset;

        if probed_offset < write_head {
            return None;
        }
        self.take_gap_floor(now)
    }

    /// Take the floor of a pending read-start byte gap: `clock` plus
    /// [`crate::CAUSAL_HINT_GAP_MARGIN`]. `clock` is that of the first document
    /// past the gap, or the probe's time if the read is already tailing.
    /// Every ACK the gap removed precedes it, so hints naming them are bounded.
    ///
    /// `notBefore` doesn't bear on the floor: it suppresses append but not
    /// commits (`super::state::sequence_producer`).
    pub fn take_gap_floor(&mut self, clock: uuid::Clock) -> Option<uuid::Clock> {
        if !std::mem::take(&mut self.pending_gap) {
            return None;
        }
        // A duration as a Clock delta, encoded as `Binding::read_delay` is.
        let margin =
            uuid::Clock::from_u64((crate::CAUSAL_HINT_GAP_MARGIN.as_secs() * 10_000_000) << 4);
        Some(clock + margin)
    }

    /// Fold a just-sequenced commit's `post` producer state into [`Park`],
    /// returning true if the read must now park.
    pub fn resolve_hint(&mut self, producer: uuid::Producer, post: &ProducerState) -> bool {
        let Park::When(hinted) = &mut self.park else {
            return false;
        };
        if !hinted
            .get(&producer)
            .is_some_and(|hint| post.last_commit >= *hint)
        {
            return false;
        }
        hinted.remove(&producer);

        if hinted.is_empty() {
            self.park = Park::Parked;
            true
        } else {
            false
        }
    }

    /// Retrieve the latest state of a Producer.
    pub fn producer_state(&self, producer: uuid::Producer) -> ProducerState {
        (self.unreported.get(&producer))
            .or_else(|| self.reported.get(&producer))
            .cloned()
            .unwrap_or_default()
    }
}

/// Metadata about a document in a ReadyRead batch.
#[derive(Debug, Clone, Copy)]
pub struct Meta {
    /// Begin offset (inclusive) of `doc` within the journal.
    pub begin_offset: i64,
    /// End offset (exclusive) of `doc` within the journal.
    /// This is the offset at which the next document begins.
    pub end_offset: i64,
    /// Publication Clock of `doc` (extracted from its UUID).
    pub clock: uuid::Clock,
    /// UUID publication flags combined with [`crate::validation_flags`].
    pub flags: uuid::Flags,
    /// Publication Producer of `doc` (extracted from its UUID).
    pub producer: uuid::Producer,
    /// Parsed backfill event, when this ACK document carries backfill fields.
    pub backfill_event: Option<BackfillEvent>,
}

/// ReadyRead is a ReadLines which has one or more parsed documents.
pub struct ReadyRead {
    /// The underlying read stream, which awaits I/O once the tail is exhausted.
    pub inner: super::ReadLines,
    /// Head document content.
    pub doc: doc::OwnedArchivedNode,
    /// Metadata about the head document.
    pub meta: Meta,
    /// Remaining tail of ready documents.
    pub doc_tail: simd_doc::transcoded::OwnedIterOut,
    /// Pre-extracted metadata for remaining tail documents.
    pub meta_tail: std::vec::IntoIter<Meta>,
}

impl ReadyRead {
    /// Advance to the next document of the batch, re-using this Box,
    /// or return the underlying read if the batch is drained.
    pub fn advance(mut self: Box<Self>) -> Result<Box<Self>, super::ReadLines> {
        // `doc_tail` and `meta_tail` advance in lock-step.
        match (self.doc_tail.next(), self.meta_tail.next()) {
            (Some((doc, _)), Some(meta)) => {
                self.doc = doc;
                self.meta = meta;
                Ok(self)
            }
            (None, None) => Err(self.inner),
            _ => unreachable!("doc_tail and meta_tail have equal length"),
        }
    }
}

/// Extract UUID metadata and validate each document in a transcoded batch.
/// Returns a Vec<Meta> parallel to `transcoded.iter()`.
pub fn extract_metas(
    transcoded: &simd_doc::transcoded::Transcoded,
    uuid_ptr: &json::Pointer,
    validator: &mut doc::Validator,
    journal: &str,
) -> anyhow::Result<Vec<Meta>> {
    let mut begin_offset = transcoded.offset;
    let mut out = Vec::with_capacity(32);

    for (bytes, end_offset) in transcoded.iter() {
        let archived = doc::ArchivedNode::from_archive(bytes);

        let (producer, clock, mut flags) = uuid_ptr
            .query(archived)
            .and_then(|node| match node {
                doc::ArchivedNode::String(s) => proto_gazette::uuid::parse_str(s).ok(),
                _ => None,
            })
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "journal {journal} offset {begin_offset}: \
                         document is missing a valid UUID"
                )
            })?;

        let backfill_event = if !flags.is_ack() {
            None
        } else {
            match json::AsNode::as_node(archived) {
                json::Node::Object(fields) => {
                    if json::Fields::get(fields, "backfillBegin").is_some() {
                        Some(BackfillEvent::BackfillBegin)
                    } else if json::Fields::get(fields, "backfillComplete").is_some() {
                        let truncated_at = json::Fields::get(fields, "truncatedAt")
                            .map(|field| json::Field::value(&field))
                            .and_then(|node| match node {
                                doc::ArchivedNode::String(s) => labels::parse_truncated_at(s).ok(),
                                _ => None,
                            })
                            .map(uuid::Clock::from_u64)
                            .ok_or_else(|| {
                                anyhow::anyhow!(
                                    "journal {journal} offset {begin_offset}: \
                                     BackfillComplete ACK is missing a valid truncatedAt"
                                )
                            })?;
                        Some(BackfillEvent::BackfillComplete { truncated_at })
                    } else {
                        None
                    }
                }
                _ => None,
            }
        };

        if !flags.is_ack() {
            flags.0 |= crate::validation_flags(validator, archived);
        }

        let meta = Meta {
            begin_offset,
            end_offset,
            clock,
            flags,
            producer,
            backfill_event,
        };
        begin_offset = end_offset;

        out.push(meta);
    }

    Ok(out)
}

/// Probe where a read of `request` will actually begin, by a non-blocking,
/// metadata-only read of it.
///
/// The broker fast-forwards over any fragments that fall before
/// `begin_mod_time` (or over holes in the offset space) and replies with a
/// single metadata response before closing the stream — `Status OK` with a
/// covering fragment if eligible content exists, or `OFFSET_NOT_YET_AVAILABLE`
/// if every fragment was filtered. Either way the response carries:
///   * `offset`: the fast-forwarded start, at-or-after the request `offset`, and
///   * `write_head`: the journal's current write head.
///
/// A probed `offset == write_head` means the read is caught up: all content up
/// to the head precedes `begin_mod_time`.
pub async fn probe_read(
    client: &gazette::journal::Client,
    request: &broker::ReadRequest,
    binding_state_key: &str,
) -> anyhow::Result<broker::ReadResponse> {
    use futures::StreamExt;

    let stream = client.clone().read(broker::ReadRequest {
        block: false,
        metadata_only: true,
        ..request.clone()
    });
    tokio::pin!(stream);

    let mut metadata: Option<broker::ReadResponse> = None;

    loop {
        match stream.next().await {
            None => {
                let Some(resp) = metadata else {
                    panic!(
                        "metadata-only read of {} ended without a response",
                        request.journal
                    )
                };
                return Ok(resp);
            }
            Some(Err(gazette::RetryError {
                attempt,
                inner: err,
            })) => {
                // A non-blocking read whose `offset` is ahead of the write head
                // returns OFFSET_NOT_YET_AVAILABLE (surfaced here as a non-transient
                // BrokerStatus). This is expected transiently while a (re)assigned
                // broker loads its fragment index and its tracked end offset
                // (reported write head) lags our checkpoint `offset`. Retry until
                // the broker catches up — exactly as a blocking read at `offset` would wait.
                let retryable = err.is_transient()
                    || matches!(
                        err,
                        gazette::Error::BrokerStatus(broker::Status::OffsetNotYetAvailable)
                    );
                if retryable {
                    service_kit::event!(
                        tracing::Level::WARN,
                        "read",
                        binding_state_key = binding_state_key.to_string(),
                        journal = request.journal.clone(),
                        attempt,
                        err = service_kit::event::debug(err),
                        "transient error probing journal read start (will retry)",
                    );
                } else {
                    return Err(map_read_error(
                        err,
                        &request.journal,
                        binding_state_key,
                        "probing read start",
                    ));
                }
            }
            Some(Ok(resp)) => {
                assert!(
                    metadata.is_none(),
                    "metadata-only read of {} yielded more than one response",
                    request.journal,
                );
                metadata = Some(resp);
            }
        }
    }
}

/// Start the blocking read of `request`, which resumes from its `offset` (the
/// resume offset) but begins at the offset found by `probe_read` (the probed
/// offset). Starting at the probed offset rather than a stale resume offset
/// below the head is both correct — the skipped bytes precede `begin_mod_time`
/// and would be filtered by the read regardless — and necessary to classify a
/// caught-up read as tailing rather than stalled.
pub async fn start_read(
    client: gazette::journal::Client,
    mut request: broker::ReadRequest,
    read_id: u32,
    binding_state_key: String,
) -> super::heap::Probed {
    use futures::StreamExt;

    let probed = probe_read(&client, &request, &binding_state_key).await?;
    let tailing = probed.offset >= probed.write_head;

    service_kit::event!(
        tracing::Level::DEBUG,
        "read",
        read_id,
        binding_state_key,
        journal = request.journal.clone(),
        resume_offset = request.offset,
        probed_offset = probed.offset,
        tailing,
        write_head = probed.write_head,
        "probed journal read start",
    );

    let resume_offset = std::mem::replace(&mut request.offset, probed.offset);
    request.header = probed.header;

    Ok((
        resume_offset,
        probed.offset,
        probed.write_head,
        Box::pin(gazette::journal::read::ReadLines::new(
            client.read(request).boxed(),
            read_id,
            tailing,
        )) as super::ReadLines,
    ))
}

/// Classification of a `ReadLines` failure.
pub enum ReadFailure {
    /// The journal was deleted or fully suspended — no fragments remain. Carries
    /// the broker status (`JournalNotFound` or `Suspended`).
    JournalRemoved(broker::Status),
    /// A retry-able transient error, and number of attempts.
    Transient(gazette::Error, usize),
    /// A terminal error; the caller fails.
    Terminal(gazette::Error),
}

pub fn classify_read_failure(err: gazette::RetryError) -> ReadFailure {
    let gazette::RetryError {
        attempt,
        inner: err,
    } = err;

    match err {
        gazette::Error::BrokerStatus(
            status @ (broker::Status::JournalNotFound | broker::Status::Suspended),
        ) => ReadFailure::JournalRemoved(status),
        err if err.is_transient() => ReadFailure::Transient(err, attempt),
        err => ReadFailure::Terminal(err),
    }
}

/// Parse a `LinesBatch` into a `ReadyRead`: transcode to archived documents, put
/// any unparsed remainder back onto `read`, extract and validate per-document
/// metadata, and pair the head document with its metadata (its tail rides along
/// in the returned `ReadyRead`). Pure processing, no IO.
///
/// `context` labels a transcode error ("transcoding documents" for a main read,
/// "transcoding replay documents" for a historical read).
pub fn parse_lines_batch(
    parser: &mut simd_doc::SimdParser,
    validator: &mut doc::Validator,
    binding: &crate::Binding,
    source: &crate::Source,
    journal: &str,
    mut read: super::ReadLines,
    mut lines_batch: gazette::journal::read::LinesBatch,
    context: &'static str,
) -> anyhow::Result<ReadyRead> {
    let transcoded = match simd_doc::transcode_many(
        parser,
        &mut lines_batch.content,
        &mut lines_batch.offset,
        Default::default(),
    ) {
        Err((err, location)) => {
            return Err(map_read_error(
                gazette::Error::Parsing { err, location },
                journal,
                binding.state_key(),
                context,
            ));
        }
        Ok(transcoded) => transcoded,
    };

    // There may be a remainder if we failed to parse partway through.
    // Put it back to handle it next time.
    if !lines_batch.content.is_empty() {
        read.as_mut().put_back(lines_batch.content.into());
    }

    let metas = extract_metas(&transcoded, &source.uuid_ptr, validator, journal)?;

    // Consume into owned documents and pair with pre-extracted metadata.
    let mut doc_tail = transcoded.into_iter();
    let mut meta_tail = metas.into_iter();

    let (doc, _) = doc_tail.next().expect("non-empty transcoded");
    let meta = meta_tail.next().expect("non-empty metas");

    Ok(ReadyRead {
        doc,
        meta,
        doc_tail,
        meta_tail,
        inner: read,
    })
}

/// Map a non-transient gazette Error into an anyhow::Error with context.
pub fn map_read_error(
    err: gazette::Error,
    journal: &str,
    binding_state_key: &str,
    context: &'static str,
) -> anyhow::Error {
    match err {
        gazette::Error::Grpc(status) => proto_grpc::status_to_anyhow(status),
        err => anyhow::anyhow!(err),
    }
    .context(format!(
        "read of {journal} ({context} of binding {binding_state_key})"
    ))
}

#[cfg(test)]
mod test {
    use super::*;
    use proto_gazette::uuid;

    fn producer(id: u8) -> uuid::Producer {
        uuid::Producer::from_bytes([id | 0x01, 0, 0, 0, 0, 0])
    }

    /// A producer state committed at second-valued `last_commit`.
    fn ps(last_commit: u64, offset: i64) -> ProducerState {
        ProducerState {
            last_commit: uuid::Clock::from_unix(last_commit, 0),
            max_continue: uuid::Clock::zero(),
            offset,
        }
    }

    /// A `ReadState` recovered with `hinted` (producer, second-valued Clock) hints.
    fn recovered(hinted: &[(u8, u64)]) -> ReadState {
        let mut map = crate::ProducerMap::default();
        for &(id, secs) in hinted {
            map.insert(producer(id), uuid::Clock::from_unix(secs, 0));
        }
        ReadState::recovered(
            0,
            "test/journal/A".into(),
            uuid::Clock::zero(),
            Default::default(),
            map,
        )
    }

    #[test]
    fn test_arms_and_parks_at_hinted_frontier() {
        // P1 is hinted at T200, and P3 — hint-only, never observed by journal
        // read — at T150. P5 carries no hint and is absent from the map.
        let mut read = recovered(&[(0x01, 200), (0x03, 150)]);
        assert!(matches!(&read.park, Park::When(hinted) if hinted.len() == 2));

        // P5 commits: it is no part of the replay's hinted frontier.
        assert!(!read.resolve_hint(producer(0x05), &ps(300, -400)));

        // P1 advances toward but below its hint: no resolution, no park.
        assert!(!read.resolve_hint(producer(0x01), &ps(150, -600)));
        assert!(matches!(&read.park, Park::When(hinted) if hinted.len() == 2));

        // P1 commits at-or-above its hint: its hint drops, but P3's holds the
        // read open — precisely the cohort which must not be abandoned.
        assert!(!read.resolve_hint(producer(0x01), &ps(250, -700)));
        assert!(matches!(&read.park, Park::When(hinted) if hinted.len() == 1));

        // Further P1 commits are past a hint which is already gone.
        assert!(!read.resolve_hint(producer(0x01), &ps(300, -800)));

        // P3's hint-only entry resolves on its first commit: the read has now
        // read through its entire hinted frontier and parks.
        assert!(
            read.resolve_hint(producer(0x03), &ps(150, -900)),
            "the last resolution parks the read",
        );
        assert!(matches!(read.park, Park::Parked));

        // A re-entrant call (which cannot happen, the stream being gone).
        assert!(!read.resolve_hint(producer(0x03), &ps(200, -950)));
    }

    #[test]
    fn test_steady_state_read_never_parks() {
        // A steady-state session resumes from a checkpoint with no unresolved
        // hints, so its reads never arm — which is what makes parking
        // self-gating, with no recovery flag on the wire.
        let mut read = recovered(&[]);
        assert!(matches!(read.park, Park::Never));

        for last_commit in [100, 200, 300] {
            assert!(!read.resolve_hint(producer(0x01), &ps(last_commit, -600)));
        }
        assert!(matches!(read.park, Park::Never));
    }

    fn make_uuid_str(producer: uuid::Producer, clock: uuid::Clock, flags: uuid::Flags) -> String {
        uuid::build(producer, clock, flags).to_string()
    }

    /// Build a Transcoded batch from newline-delimited JSON at the given starting offset.
    fn transcode(json_lines: &str, offset: i64) -> simd_doc::Transcoded {
        let mut input = json_lines.as_bytes().to_vec();
        let mut off = offset;
        simd_doc::transcode_many(
            &mut simd_doc::SimdParser::new(1_000_000),
            &mut input,
            &mut off,
            Default::default(),
        )
        .expect("transcoding should succeed")
    }

    #[test]
    fn test_extract_metas() {
        // Schema requires "required_field", exercising valid, invalid, ACK bypass,
        // and backfill marker (begin / complete) ACK paths.
        let schema = br#"{"type":"object","required":["required_field"]}"#;
        let bundle = doc::validation::build_bundle(schema).unwrap();
        let mut validator = doc::Validator::new(bundle).unwrap();

        let p1 = producer(0x01);
        let mut clock = uuid::Clock::from_unix(1000, 0);
        let c1 = clock.tick();
        let c2 = clock.tick();
        let c3 = clock.tick();
        let c4 = clock.tick();
        let c5 = clock.tick();

        let json = [
            // Valid schema, OUTSIDE_TXN.
            format!(
                r#"{{"_meta":{{"uuid":"{}"}},"required_field":"present"}}"#,
                make_uuid_str(p1, c1, uuid::Flags::OUTSIDE_TXN),
            ),
            // Invalid schema, CONTINUE_TXN.
            format!(
                r#"{{"_meta":{{"uuid":"{}"}},"other":"value"}}"#,
                make_uuid_str(p1, c2, uuid::Flags::CONTINUE_TXN),
            ),
            // ACK_TXN (skips validation).
            format!(
                r#"{{"_meta":{{"uuid":"{}"}}}}"#,
                make_uuid_str(p1, c3, uuid::Flags::ACK_TXN),
            ),
            // Backfill begin marker: an ACK_TXN carrying a top-level
            // `backfillBegin` field (alongside `is_ack`). Skips validation like
            // any ACK; its own clock is the truncation boundary.
            format!(
                r#"{{"_meta":{{"uuid":"{}"}},"is_ack":true,"backfillBegin":true}}"#,
                make_uuid_str(p1, c4, uuid::Flags::ACK_TXN),
            ),
            // Backfill complete marker: an ACK_TXN carrying the begin boundary it
            // completed as a top-level hex-encoded-clock `truncatedAt`.
            format!(
                r#"{{"_meta":{{"uuid":"{}"}},"is_ack":true,"backfillComplete":true,"truncatedAt":"{}"}}"#,
                make_uuid_str(p1, c5, uuid::Flags::ACK_TXN),
                labels::truncated_at_value(uuid::Clock::from_unix(1_700_000_000, 0).as_u64()),
            ),
        ]
        .join("\n")
            + "\n";

        let uuid_ptr = json::Pointer::from_str("/_meta/uuid");
        let transcoded = transcode(&json, 12345);

        let metas = extract_metas(&transcoded, &uuid_ptr, &mut validator, "test/journal")
            .expect("should succeed");

        insta::assert_debug_snapshot!(metas);

        // With a root delete annotation, only the valid non-ACK gets the flag.
        let schema =
            br#"{"required":["required_field"],"reduce":{"strategy":"merge","delete":true}}"#;
        let mut validator =
            doc::Validator::new(doc::validation::build_bundle(schema).unwrap()).unwrap();
        let deletes =
            extract_metas(&transcoded, &uuid_ptr, &mut validator, "test/journal").unwrap();
        assert_eq!(
            deletes[0].flags.0,
            metas[0].flags.0 | crate::FLAGS_ROOT_DELETE
        );
        for (before, after) in metas[1..].iter().zip(&deletes[1..]) {
            assert_eq!(before.flags, after.flags);
        }
    }

    #[test]
    fn test_extract_metas_missing_uuid() {
        let bundle = doc::validation::build_bundle(b"{}").unwrap();
        let mut validator = doc::Validator::new(bundle).unwrap();

        let transcoded = transcode("{\"_meta\":{},\"key\":\"value\"}\n", 12345);
        let uuid_ptr = json::Pointer::from_str("/_meta/uuid");

        let err = extract_metas(&transcoded, &uuid_ptr, &mut validator, "test/journal")
            .expect_err("should fail for missing UUID");

        insta::assert_debug_snapshot!(err.to_string());
    }

    #[test]
    fn test_gap_floor_at_read_start() {
        let clock = |secs| uuid::Clock::from_unix(secs, 0);
        let margin = crate::CAUSAL_HINT_GAP_MARGIN.as_secs();
        let mut read = recovered(&[]);

        // No gap: there's no floor.
        assert_eq!(read.take_gap_floor(clock(20)), None);

        // A gap's floor is its first document plus the margin, taken once.
        read.pending_gap = true;
        assert_eq!(read.take_gap_floor(clock(20)), Some(clock(20 + margin)));
        assert!(!read.pending_gap);
        assert_eq!(read.take_gap_floor(clock(30)), None);
    }

    #[test]
    fn test_gap_floor_at_probe_of_tailing_read() {
        let clock = |secs| uuid::Clock::from_unix(secs, 0);
        let margin = crate::CAUSAL_HINT_GAP_MARGIN.as_secs();

        // A gapped read which is already tailing takes its floor at the probe,
        // and not again at its first document.
        let mut read = recovered(&[]);
        assert_eq!(
            read.on_probed(100, 500, 500, clock(1_000)),
            Some(clock(1_000 + margin))
        );
        assert_eq!((read.read_offset, read.write_head), (500, 500));
        assert_eq!(read.take_gap_floor(clock(2_000)), None);

        // A gapped read which isn't tailing takes it at its first document.
        let mut read = recovered(&[]);
        assert_eq!(read.on_probed(100, 500, 900, clock(1_000)), None);
        assert_eq!(
            (read.read_offset, read.write_head, read.prev_write_head),
            (500, 900, 500)
        );
        assert_eq!(read.take_gap_floor(clock(20)), Some(clock(20 + margin)));

        // A tailing read without a gap has no floor.
        let mut read = recovered(&[]);
        assert_eq!(read.on_probed(500, 500, 500, clock(1_000)), None);
        assert!(!read.pending_gap);
    }
}
