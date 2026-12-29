use crate::{log, new_channel, session, slice};
use futures::StreamExt;
use proto_flow::shuffle;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;

/// Default shuffle disk limit, in bytes (2 GiB), before a LogActor engages
/// back-pressure. The single home for this value: the runtime sidecar's
/// `--shuffle-disk-limit-bytes` CLI default and flowctl's in-process loopback
/// Services all reference it so they cannot drift apart. Tasks may override
/// this default per-shard via the `estuary.dev/shuffle-disk-limit` label.
pub const DEFAULT_SHUFFLE_DISK_LIMIT_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// Default target of the bytes read by each checkpoint of a session (512 MiB).
/// Tasks override this default via the `estuary.dev/target-txn-bytes` label.
pub(crate) const DEFAULT_TARGET_TXN_BYTES: u64 = 512 * 1024 * 1024;

/// Service is the implementation of the Shuffle gRPC service trait.
#[derive(Clone)]
pub struct Service(Arc<ServiceImpl>);

/// ServiceImpl holds shared implementation state for the Shuffle gRPC service.
pub struct ServiceImpl {
    /// The endpoint of this service as seen by peers (e.g. "http://127.0.0.1:9876").
    pub(crate) peer_endpoint: String,
    /// Factory for building Gazette journal Clients.
    pub(crate) journal_client_factory: gazette::journal::ClientFactory,
    /// Default shuffle disk limit in bytes before a LogActor engages
    /// back-pressure, used for any task that doesn't set a per-shard override
    /// via the `estuary.dev/shuffle-disk-limit` label.
    pub(crate) shuffle_disk_limit_bytes: u64,
    /// Transport channels to dialed peers, and the Instant at which they were
    /// last all dropped (see `dial_channel`).
    pub(crate) channels: std::sync::Mutex<(
        HashMap<String, tonic::transport::Channel>,
        std::time::Instant,
    )>,
    /// Shared state for coordinating Log RPCs from multiple Slices into a single LogActor.
    /// Keyed by (directory, session_id, log_shard_index). `session_id` scopes
    /// each rendezvous to its session so retries can't collide with a prior
    /// session's leftover slots; see [`log::LogJoin`].
    pub(crate) log_joins: std::sync::Mutex<HashMap<(String, u32, u32), log::LogJoin>>,
    /// Registry of in-flight Session/Slice/Log handlers, for the admin surface.
    pub(crate) registry: service_kit::Registry,
    /// Signs `SHUFFLE` bearer tokens for every outbound shuffle hop.
    pub(crate) signer: Option<proto_grpc::Signer>,
}

impl Service {
    pub fn new(
        peer_endpoint: String,
        journal_client_factory: gazette::journal::ClientFactory,
        shuffle_disk_limit_bytes: u64,
        registry: service_kit::Registry,
        signer: Option<proto_grpc::Signer>,
    ) -> Self {
        Self(Arc::new(ServiceImpl {
            peer_endpoint,
            journal_client_factory,
            shuffle_disk_limit_bytes,
            channels: std::sync::Mutex::new((HashMap::new(), std::time::Instant::now())),
            log_joins: std::sync::Mutex::new(HashMap::new()),
            registry,
            signer,
        }))
    }

    /// Build a Service for an in-process loopback peer (e.g. `flowctl collections
    /// read` or `flowctl preview`): no AuthN+AuthZ signer is needed because the
    /// only peer is ourselves, and the shuffle disk limit takes its default.
    pub fn new_loopback(
        peer_endpoint: String,
        journal_client_factory: gazette::journal::ClientFactory,
        registry: service_kit::Registry,
    ) -> Self {
        Self::new(
            peer_endpoint,
            journal_client_factory,
            DEFAULT_SHUFFLE_DISK_LIMIT_BYTES,
            registry,
            None, // No AuthN+AuthZ signer (local loopback).
        )
    }

    /// Wrap this service in its typed tonic server, applying the
    /// max-message-size overrides so it can be composed with sibling
    /// services on a shared `tonic::transport::Server::builder()`.
    pub fn into_tonic_service(self) -> proto_grpc::shuffle::shuffle_server::ShuffleServer<Self> {
        proto_grpc::shuffle::shuffle_server::ShuffleServer::new(self)
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX)
    }

    /// Build a tonic Router containing the Shuffle service.
    pub fn build_tonic_server(self) -> tonic::transport::server::Router {
        tonic::transport::Server::builder().add_service(self.into_tonic_service())
    }

    /// Return endpoint of this service as seen by peers.
    pub fn peer_endpoint(&self) -> &str {
        &self.peer_endpoint
    }

    pub fn spawn_session<R>(
        &self,
        authz: proto_grpc::Authorizer,
        request_rx: R,
    ) -> mpsc::UnboundedReceiver<tonic::Result<shuffle::SessionResponse>>
    where
        R: futures::Stream<Item = tonic::Result<shuffle::SessionRequest>> + Send + Unpin + 'static,
    {
        let service = self.clone();
        let (response_tx, response_rx) =
            mpsc::unbounded_channel::<tonic::Result<shuffle::SessionResponse>>();
        let error_tx = response_tx.clone();

        tokio::spawn(async move {
            let handler = session::serve_session(service, authz, request_rx, response_tx);
            if let Err(status) = proto_grpc::catch_panic(handler).await {
                let _ = error_tx.send(Err(status));
            }
        });
        response_rx
    }

    pub fn spawn_slice<R>(
        &self,
        authz: proto_grpc::Authorizer,
        request_rx: R,
    ) -> mpsc::Receiver<tonic::Result<shuffle::SliceResponse>>
    where
        R: futures::Stream<Item = tonic::Result<shuffle::SliceRequest>> + Send + Unpin + 'static,
    {
        let service = self.clone();
        let (response_tx, response_rx) = new_channel::<tonic::Result<shuffle::SliceResponse>>();
        let error_tx = response_tx.clone();

        tokio::spawn(async move {
            let handler = slice::serve_slice(service, authz, request_rx, response_tx);
            if let Err(status) = proto_grpc::catch_panic(handler).await {
                let _ = error_tx.send(Err(status)).await;
            }
        });
        response_rx
    }

    /// Spawn a Log RPC handler, returning its response stream.
    ///
    /// Responses are those of the handler's channel, merged with its
    /// cumulative released quota as `LogResponse.Acked`, which releases the
    /// Slice's window. Acks are a `watch` rather than channel messages so they
    /// don't compete with LogActor for channel capacity, and so skipped
    /// updates coalesce to the latest value.
    pub fn spawn_log<R>(
        &self,
        authz: proto_grpc::Authorizer,
        request_rx: R,
    ) -> futures::stream::BoxStream<'static, tonic::Result<shuffle::LogResponse>>
    where
        R: futures::Stream<Item = tonic::Result<shuffle::LogRequest>> + Send + Unpin + 'static,
    {
        let service = self.clone();
        let (response_tx, response_rx) = new_channel::<tonic::Result<shuffle::LogResponse>>();
        let (acked_tx, acked_rx) = tokio::sync::watch::channel(0);
        let error_tx = response_tx.clone();

        tokio::spawn(async move {
            let handler = log::serve_log(service, authz, request_rx, response_tx, acked_tx);
            if let Err(status) = proto_grpc::catch_panic(handler).await {
                let _ = error_tx.send(Err(status)).await;
            }
        });

        let acked_rx = tokio_stream::wrappers::WatchStream::from_changes(acked_rx).map(|quota| {
            Ok(shuffle::LogResponse {
                acked: Some(shuffle::log_response::Acked { quota }),
                ..Default::default()
            })
        });

        // Prefer the channel, so that Opened precedes Acked
        // and an error isn't delayed behind them.
        futures::stream::select_with_strategy(
            tokio_stream::wrappers::ReceiverStream::new(response_rx),
            acked_rx,
            |_: &mut ()| futures::stream::PollNext::Left,
        )
        .boxed()
    }

    /// Build gRPC client metadata bearing a self-signed `SHUFFLE` token, scoped
    /// to `shard_id`'s task prefix, when a [`proto_grpc::Signer`] is configured.
    /// Empty metadata otherwise (unauthenticated local contexts, e.g. preview).
    pub(crate) fn shuffle_bearer(&self, shard_id: &str) -> tonic::Result<proto_grpc::Metadata> {
        match &self.signer {
            Some(signer) => signer.shard_bearer(proto_flow::capability::SHUFFLE, shard_id),
            None => Ok(proto_grpc::Metadata::new()),
        }
    }

    /// Map `endpoint` to its cached Channel, dialing as required. All Channels
    /// are dropped every `proto_grpc::CHANNEL_CACHE_MAX_AGE` to be re-dialed
    /// on next use, which rotates long-lived connections and releases those
    /// of departed peers.
    pub(crate) fn dial_channel(&self, endpoint: &str) -> tonic::Result<tonic::transport::Channel> {
        let mut guard = self.channels.lock().unwrap();
        let (channels, cleared_at) = &mut *guard;

        if cleared_at.elapsed() >= proto_grpc::CHANNEL_CACHE_MAX_AGE {
            channels.clear();
            *cleared_at = std::time::Instant::now();
        }

        if let Some(channel) = channels.get(endpoint) {
            return Ok(channel.clone());
        }

        let channel = proto_grpc::dial_channel(endpoint)
            .map_err(|err| tonic::Status::internal(err.to_string()))?;
        channels.insert(endpoint.to_string(), channel.clone());
        Ok(channel)
    }
}

impl std::ops::Deref for Service {
    type Target = ServiceImpl;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[tonic::async_trait]
impl proto_grpc::shuffle::shuffle_server::Shuffle for Service {
    type SessionStream =
        futures::stream::BoxStream<'static, tonic::Result<shuffle::SessionResponse>>;
    type SliceStream = futures::stream::BoxStream<'static, tonic::Result<shuffle::SliceResponse>>;
    type LogStream = futures::stream::BoxStream<'static, tonic::Result<shuffle::LogResponse>>;

    async fn session(
        &self,
        mut request: tonic::Request<tonic::Streaming<shuffle::SessionRequest>>,
    ) -> tonic::Result<tonic::Response<Self::SessionStream>> {
        let authz = proto_grpc::Authorizer::from_request(&mut request, self.signer.is_none())?;
        let request_rx = proto_grpc::chunk::join(request.into_inner());
        Ok(tonic::Response::new(proto_grpc::chunk::split_responses(
            tokio_stream::wrappers::UnboundedReceiverStream::new(
                self.spawn_session(authz, request_rx),
            ),
        )))
    }

    async fn slice(
        &self,
        mut request: tonic::Request<tonic::Streaming<shuffle::SliceRequest>>,
    ) -> tonic::Result<tonic::Response<Self::SliceStream>> {
        let authz = proto_grpc::Authorizer::from_request(&mut request, self.signer.is_none())?;
        let request_rx = proto_grpc::chunk::join(request.into_inner());
        Ok(tonic::Response::new(proto_grpc::chunk::split_responses(
            tokio_stream::wrappers::ReceiverStream::new(self.spawn_slice(authz, request_rx)),
        )))
    }

    async fn log(
        &self,
        mut request: tonic::Request<tonic::Streaming<shuffle::LogRequest>>,
    ) -> tonic::Result<tonic::Response<Self::LogStream>> {
        let authz = proto_grpc::Authorizer::from_request(&mut request, self.signer.is_none())?;
        let request_rx = proto_grpc::chunk::join(request.into_inner());
        Ok(tonic::Response::new(proto_grpc::chunk::split_responses(
            self.spawn_log(authz, request_rx),
        )))
    }
}
