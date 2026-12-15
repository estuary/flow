use super::Client;
use crate::{Error, router};
use futures::TryStreamExt;
use proto_gazette::broker;

mod lines;
pub use lines::{LinesBatch, ReadLines};

/// Bounds how long a fragment store may serve nothing: first while connecting
/// and awaiting response headers, and then while reading the response body.
const FRAGMENT_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

// TODO(johnny): Replace usages of ReadJsonLines with ReadLines.
mod json_lines;
pub use json_lines::{ReadJsonLine, ReadJsonLines};

mod snappy;

impl Client {
    /// Invoke the Gazette journal Read API.
    /// This routine directly fetches journal fragments from cloud storage where possible,
    /// rather than reading through the broker.
    pub fn read(
        self,
        mut req: broker::ReadRequest,
    ) -> impl futures::Stream<Item = crate::RetryResult<broker::ReadResponse>> + Send + 'static
    {
        coroutines::coroutine(move |mut co| async move {
            let metadata_only = req.metadata_only;
            let mut attempt = 0;
            let mut write_head = i64::MAX;
            let metrics = Metrics::new(&req.journal);

            loop {
                // Have we read through requested `end_offset`? Use `>=`, not
                // `==`: a fragment hole spanning `end_offset` can fast-forward
                // `req.offset` *past* `end_offset`.
                if req.end_offset != 0 && req.offset >= req.end_offset {
                    return;
                }
                // Have we read through the `write_head` and our request is non-blocking?
                if !req.block && req.offset == write_head {
                    return;
                }

                let err = match self
                    .read_some(
                        &mut co,
                        metrics.clone(),
                        &mut req,
                        &mut write_head,
                        metadata_only,
                    )
                    .await
                {
                    Ok(()) if metadata_only => return,
                    Ok(()) => {
                        attempt = 0;

                        // Yield now rather than looping immediately back into
                        // `read_some`, which issues a request for metadata &
                        // maybe a pre-signed fragment URL. Callers may not
                        // immediately consume the resulting stream, and the
                        // pre-signed URL might expire in that case. Wait until
                        // actively polled again to mint any pre-signed URLs.
                        () = tokio::task::yield_now().await;
                        continue;
                    }
                    Err(err) => err,
                };

                if matches!(err, Error::BrokerStatus(broker::Status::NotJournalBroker) if req.do_not_proxy)
                {
                    // This is an expected error which drives dynamic route discovery.
                    // `req.header` has updated route topology and we restart the request.
                    continue;
                }

                // Surface error to the caller, who can either drop to cancel or poll to retry.
                () = co.yield_(Err(err.with_attempt(attempt))).await;
                () = tokio::time::sleep(crate::backoff(attempt)).await;
                attempt += 1;

                // Restart route discovery.
                req.header = None;
            }
        })
    }

    async fn read_some(
        &self,
        co: &mut coroutines::Suspend<crate::RetryResult<broker::ReadResponse>, ()>,
        metrics: Metrics,
        req: &mut broker::ReadRequest,
        write_head: &mut i64,
        metadata_only: bool,
    ) -> crate::Result<()> {
        let mut client = self
            .subclient(&mut req.header, router::Mode::Replica)
            .await?;

        // Fetch metadata first before we start the actual read.
        req.metadata_only = true;

        let mut stream = client.read(req.clone()).await?.into_inner();
        let metadata = stream.try_next().await?.ok_or(Error::UnexpectedEof)?;
        let _eof = stream.try_next().await?; // Broker sends EOF.

        // The `client` Channel may be a different broker than the content read
        // `client` below. Drop to avoid pinning it for the life of this RPC.
        std::mem::drop((stream, client));

        tracing::trace!(req=?ops::DebugJson(&req), meta=?ops::DebugJson(&metadata), "fetched read metadata");

        // Use routing topology from the metadata response for subsequent
        // requests, dispatching to a broker that serves this journal rather
        // than the default broker we initially dialed for the metadata request.
        req.header = metadata.header.clone();

        // OFFSET_NOT_YET_AVAILABLE means there's no content at our requested
        // offset. The broker reports, via `metadata.offset`, the offset it
        // resolved to: our request (resolved from -1 to the write head), or a
        // *fast-forwarded* offset when fragments were skipped because they fall
        // before `begin_mod_time` or sit beyond a hole in the offset space. When
        // that resolved offset equals the write head, the read is definitively
        // caught up: there's no content between it and the head.
        let status = metadata.status();
        let caught_up = status == broker::Status::OffsetNotYetAvailable
            && metadata.offset == metadata.write_head;

        if status != broker::Status::Ok && !caught_up {
            return Err(Error::BrokerStatus(status));
        }

        // Can we directly read the fragment from cloud storage?
        let is_file_url = metadata.fragment_url.starts_with("file://");
        let direct = match &metadata.fragment {
            Some(fragment) if !metadata.fragment_url.is_empty() && !is_file_url => {
                Some((fragment.clone(), metadata.fragment_url.clone()))
            }
            _ => None,
        };

        // The read is complete with its metadata response if it's caught up,
        // if it's metadata-only, or if a fragment hole fast-forwarded it to or
        // past a bounded read's `end_offset`.
        let complete = caught_up
            || metadata_only
            || (req.end_offset != 0 && metadata.offset >= req.end_offset);

        // Yield the metadata so the caller observes the resolved `offset` and
        // `write_head` (and the fragment of a direct read). For a complete
        // non-blocking read, `req.offset == *write_head` or reaching
        // `end_offset` causes the outer read() loop to exit.
        if complete || direct.is_some() {
            if req.offset != metadata.offset {
                tracing::info!(req.journal, req.offset, metadata.offset, "offset jump");
                req.offset = metadata.offset;
            }
            *write_head = metadata.write_head;

            () = co.yield_(Ok(metadata)).await;
            metrics.tick(req.offset, *write_head);
        }
        if complete {
            return Ok(());
        }

        if let Some((fragment, fragment_url)) = direct {
            return read_fragment_url(
                co,
                metrics,
                fragment,
                &self.fragment_client,
                fragment_url,
                req,
                *write_head,
            )
            .await;
        }

        // We skipped the direct-fragment path. If the broker returned a
        // `file://` URL, the fragment is persisted but lives on the broker's
        // local filesystem — we have no transport to read it ourselves, so
        // we must ask the broker to proxy. With `do_not_proxy=true` and no
        // open spool file, `serveRead` short-circuits after sending only the
        // fragment metadata, EOFs the stream, and the outer loop spins.
        if is_file_url {
            req.do_not_proxy = false;
        }

        tracing::trace!(req.offset, write_head, "started direct journal read");

        // Restart as a regular (non-metadata) read, re-picking a routed subclient.
        req.metadata_only = false;

        let mut client = self
            .subclient(&mut req.header, router::Mode::Replica)
            .await?;
        let mut stream = client.read(req.clone()).await?.into_inner();

        while let Some(resp) = stream.try_next().await? {
            if resp.header.is_some() {
                req.header = resp.header.clone();
            }
            match (resp.status(), &resp.fragment, resp.content.is_empty()) {
                // Metadata response telling us of a new fragment being read.
                (broker::Status::Ok, Some(fragment), true) => {
                    tracing::trace!(fragment=?ops::DebugJson(fragment), "read fragment metadata");

                    // Offset jumps happen if content is removed from the middle of a journal,
                    // or when reading from the journal head (offset -1).
                    if req.offset != resp.offset {
                        tracing::info!(req.journal, req.offset, resp.offset, "offset jump");
                        req.offset = resp.offset;
                    }
                    *write_head = resp.write_head;

                    () = co.yield_(Ok(resp)).await;
                    metrics.tick(req.offset, *write_head);
                }
                // Content response.
                (broker::Status::Ok, None, false) => {
                    req.offset += resp.content.len() as i64;

                    () = co.yield_(Ok(resp)).await;
                    metrics.tick(req.offset, *write_head);
                }
                // All other statuses end the stream, and are handled by the caller.
                (status, _, _) => {
                    let _eof = stream.try_next().await; // Broker sends EOF.
                    return Err(Error::BrokerStatus(status));
                }
            }
        }

        Ok(())
    }
}

async fn read_fragment_url(
    co: &mut coroutines::Suspend<crate::RetryResult<broker::ReadResponse>, ()>,
    metrics: Metrics,
    fragment: broker::Fragment,
    fragment_client: &reqwest::Client,
    fragment_url: String,
    req: &mut broker::ReadRequest,
    write_head: i64,
) -> crate::Result<()> {
    let mut get = fragment_client.get(fragment_url);

    match fragment.compression_codec() {
        broker::CompressionCodec::GzipOffloadDecompression => {
            get = get.header("Accept-Encoding", "identity");
        }
        broker::CompressionCodec::Gzip => {
            get = get.header("Accept-Encoding", "gzip");
        }
        _ => {}
    }

    let response = match tokio::time::timeout(FRAGMENT_IDLE_TIMEOUT, get.send())
        .await
        .map_err(|_| Error::FragmentTimeout(FRAGMENT_IDLE_TIMEOUT))?
        .and_then(reqwest::Response::error_for_status)
    {
        Ok(response) => response,
        // Retention deleted the fragment before the broker's index dropped it.
        // Skip it, and ask the broker where to read next. A late persist can't 404,
        // because the broker only hands out URLs for fragments it listed. A copy of
        // the fragment in another store gets skipped too, which we accept.
        Err(err) if err.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
            tracing::warn!(
                journal = req.journal,
                offset = req.offset,
                fragment.begin = fragment.begin,
                fragment.end = fragment.end,
                "skipping fragment which is missing from its store"
            );
            req.offset = fragment.end;
            return Ok(());
        }
        Err(err) => return Err(Error::FetchFragment(err)),
    };

    tracing::trace!(fragment=?ops::DebugJson(&fragment), "started direct fragment read");

    let raw_reader = response
        // Map into a Stream<Item = Result<Bytes, _>>.
        .bytes_stream()
        // Wrap reqwest::Error as an io::Error for compatibility with AsyncBufRead.
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::Other, err))
        // Adapt into an AsyncBufRead.
        .into_async_read();

    match fragment.compression_codec() {
        broker::CompressionCodec::None | broker::CompressionCodec::GzipOffloadDecompression => {
            read_fragment_url_body(co, metrics, fragment, raw_reader, req, write_head).await
        }
        broker::CompressionCodec::Gzip => {
            let mut decoder = async_compression::futures::bufread::GzipDecoder::new(raw_reader);
            decoder.multiple_members(true);
            read_fragment_url_body(co, metrics, fragment, decoder, req, write_head).await
        }
        broker::CompressionCodec::Zstandard => {
            let decoder = async_compression::futures::bufread::ZstdDecoder::new(raw_reader);
            read_fragment_url_body(co, metrics, fragment, decoder, req, write_head).await
        }
        broker::CompressionCodec::Snappy => {
            let decoder = snappy::decode(raw_reader);
            read_fragment_url_body(co, metrics, fragment, decoder, req, write_head).await
        }
        broker::CompressionCodec::Invalid => {
            Err(Error::Protocol("invalid compression codec for fragment"))
        }
    }
}

async fn read_fragment_url_body(
    co: &mut coroutines::Suspend<crate::RetryResult<broker::ReadResponse>, ()>,
    metrics: Metrics,
    fragment: broker::Fragment,
    r: impl futures::io::AsyncRead,
    req: &mut broker::ReadRequest,
    write_head: i64,
) -> crate::Result<()> {
    use bytes::Buf;
    use tokio_util::compat::FuturesAsyncReadCompatExt;

    let r = tokio_util::io::ReaderStream::with_capacity(r.compat(), 1 << 17 /* 131KB */);
    let mut r = std::pin::pin!(r);

    // We may need to discard a leading portion of fragment content through the requested offset.
    let mut discard = req.offset.max(0) - fragment.begin;
    tracing::trace!(
        fragment=?ops::DebugJson(fragment),
        req.offset,
        discard,
        "started direct fragment read"
    );

    let mut remaining = if req.end_offset != 0 {
        req.end_offset - req.offset
    } else {
        i64::MAX
    };

    let mut idle = std::pin::pin!(tokio::time::sleep(FRAGMENT_IDLE_TIMEOUT));
    let mut progressed = false;

    loop {
        let next = tokio::select! {
            biased; // Prefer ready content over timeout.
            next = r.try_next() => next.map_err(Error::ReadFragment)?,
            () = &mut idle => {
                if !progressed {
                    return Err(Error::FragmentTimeout(FRAGMENT_IDLE_TIMEOUT));
                }
                progressed = false;
                idle.as_mut().reset(tokio::time::Instant::now() + FRAGMENT_IDLE_TIMEOUT);
                continue;
            }
        };
        let Some(mut content) = next else {
            break;
        };
        progressed = true;

        let mut content_len = content.len() as i64;

        if discard >= content_len {
            discard -= content_len;
            continue;
        } else if discard > 0 {
            content.advance(discard as usize);
            content_len -= discard;
            discard = 0;
        }

        if content_len > remaining {
            content.truncate(remaining as usize);
            content_len = remaining;
        }
        remaining -= content_len;

        () = co
            .yield_(Ok(broker::ReadResponse {
                content,
                offset: req.offset,
                ..Default::default()
            }))
            .await;

        req.offset += content_len;
        metrics.tick(req.offset, write_head);
        metrics.fragment.increment(content_len as u64);

        // If a bounded read that has reached its `end_offset` is complete,
        // return now rather than reading the fragment tail into empty batches.
        if remaining == 0 {
            return Ok(());
        }
    }

    Ok(())
}

#[derive(Clone)]
struct Metrics {
    offset: metrics::Gauge,
    remainder: metrics::Gauge,
    fragment: metrics::Counter,
}

impl Metrics {
    fn new(journal: &str) -> Self {
        static DESCRIBE: std::sync::Once = std::sync::Once::new();
        DESCRIBE.call_once(|| {
            metrics::describe_gauge!(
                "gazette_read_offset",
                metrics::Unit::Bytes,
                "current read offset for a journal",
            );
            metrics::describe_gauge!(
                "gazette_read_remainder",
                metrics::Unit::Bytes,
                "distance from current read offset to write head for a journal",
            );
            metrics::describe_counter!(
                "gazette_read_fragment",
                metrics::Unit::Bytes,
                "number of bytes directly read from journal fragment files",
            );
        });
        let offset = metrics::gauge!("gazette_read_offset", "journal" => journal.to_string());
        let remainder = metrics::gauge!("gazette_read_remainder", "journal" => journal.to_string());
        let fragment = metrics::counter!("gazette_read_fragment", "journal" => journal.to_string());

        Self {
            offset,
            remainder,
            fragment,
        }
    }

    fn tick(&self, offset: i64, write_head: i64) {
        self.offset.set(offset as f64);
        self.remainder.set((write_head - offset) as f64);
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use futures::{FutureExt, StreamExt};

    #[tokio::test(start_paused = true)]
    async fn test_fragment_idle_timeout() {
        let (tx, rx) = futures::channel::mpsc::unbounded();
        let send = |b: &'static [u8]| tx.unbounded_send(Ok(bytes::Bytes::from_static(b))).unwrap();

        let stream = coroutines::coroutine(move |mut co| async move {
            let (fragment, mut req) = Default::default();
            let metrics = Metrics::new("a/journal");
            let body = rx.into_async_read();

            if let Err(err) =
                read_fragment_url_body(&mut co, metrics, fragment, body, &mut req, 0).await
            {
                () = co.yield_(Err(err.with_attempt(0))).await;
            }
        });
        let mut stream = std::pin::pin!(stream);
        let content = |item: Option<crate::RetryResult<broker::ReadResponse>>| {
            let resp = item.unwrap().unwrap();
            (resp.offset, resp.content)
        };

        // The consumer polls and finds nothing ready, which starts a wait.
        // A chunk then arrives, but the consumer takes longer than the timeout
        // to poll again. The ready chunk is taken, though no content
        // preceded it.
        assert!(stream.next().now_or_never().is_none());
        send(b"hello");
        tokio::time::sleep(FRAGMENT_IDLE_TIMEOUT * 2).await;
        assert_eq!(content(stream.next().await), (0, "hello".into()));

        // Content arriving mid-period re-arms the timer when it fires.
        let (next, ()) = tokio::join!(stream.next(), async {
            tokio::time::sleep(FRAGMENT_IDLE_TIMEOUT / 2).await;
            send(b"!");
        });
        assert_eq!(content(next), (5, "!".into()));

        // The store then holds the body open without serving it, and times out
        // one to two periods after its last content.
        let last_content = tokio::time::Instant::now();
        let err = stream.next().await.unwrap().unwrap_err().inner;
        assert!(matches!(err, Error::FragmentTimeout(_)) && err.is_transient());
        assert_eq!(last_content.elapsed(), FRAGMENT_IDLE_TIMEOUT * 3 / 2);
    }

    #[tokio::test]
    async fn test_missing_fragment_is_skipped() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        for status in [404, 403] {
            // A fragment store which answers one GET with `status`.
            let store = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/fragment", store.local_addr().unwrap());
            tokio::spawn(async move {
                let (mut conn, _) = store.accept().await.unwrap();
                _ = conn.read(&mut [0; 4096]).await.unwrap();
                let resp = format!("HTTP/1.1 {status} X\r\ncontent-length: 0\r\n\r\n");
                conn.write_all(resp.as_bytes()).await.unwrap();
            });

            let stream = coroutines::coroutine(move |mut co| async move {
                let fragment = broker::Fragment {
                    end: 1000,
                    ..Default::default()
                };
                let mut req = broker::ReadRequest {
                    offset: 400,
                    ..Default::default()
                };
                let client = Client::new_fragment_client();
                let metrics = Metrics::new("a/journal");

                let item =
                    read_fragment_url(&mut co, metrics, fragment, &client, url, &mut req, 1000)
                        .await
                        .map(|()| broker::ReadResponse {
                            offset: req.offset,
                            ..Default::default()
                        })
                        .map_err(|err| err.with_attempt(0));
                () = co.yield_(item).await;
            });
            let items: Vec<_> = stream.collect().await;

            match (status, items.as_slice()) {
                // The read skips to the fragment's end, without yielding content.
                (404, [Ok(resp)]) => assert_eq!(resp.offset, 1000),
                (403, [Err(err)]) => assert!(
                    matches!(&err.inner, Error::FetchFragment(err) if err.status().unwrap() == 403)
                ),
                (_, items) => panic!("{status}: {items:?}"),
            }
        }
    }
}
