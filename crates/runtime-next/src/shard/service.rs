//! Top-level Shard service implementation.
//!
//! `Service` directly implements the controller-facing `Shard` trait.
//! "Controller" here is the peer that drives the shard's lifecycle: the
//! Go runtime in production, an in-process driver such as `flowctl
//! preview`, or a unit-test harness. From this crate's perspective the
//! controller is just the peer of the bidi stream that commands the
//! runtime and bounds its lifecycle.
//!
//! `Service` is monomorphized over its [`PublisherFactory`](crate::PublisherFactory)
//! `P`, so the publish path is statically dispatched.
//!
//! **Only the `spawn_*` adapters below may put an `Err` on a response stream,
//! and only after `serve` has returned.** Failing a session means returning the
//! error up the stack and letting the loop unwind; these adapters then report
//! it. The rule buys two things: a response stream's `Err` is unambiguously the
//! whole loop's outcome (never a recoverable per-session hiccup), and a
//! controller reading to termination sees the shard's *last* word rather than
//! racing a session error against a still-running loop.

use crate::proto;
use futures::Stream;
use tokio::sync::mpsc;
use tokio_stream::wrappers;

/// Service is the implementation of the controller-facing `Shard` gRPC
/// service trait, hosting one shard's transaction loop.
#[derive(Clone)]
pub struct Service<P: crate::PublisherFactory, L: crate::LoggerFactory> {
    pub connector_router: std::sync::Arc<dyn proto_grpc::connector::Router>,
    pub set_log_level: Option<std::sync::Arc<dyn Fn(ops::LogLevel) + Send + Sync>>,
    pub task_name: String,
    pub publisher_factory: P,
    pub logger_factory: L,
    pub registry: service_kit::Registry,
    pub data_plane_signer: Option<proto_grpc::Signer>,
    pub disks: crate::shard::disk::Disks,
}

impl<P: crate::PublisherFactory, L: crate::LoggerFactory> Service<P, L> {
    /// Build a new Shard Service.
    /// - `connector_router`: routes each connector start, and mints its bearer.
    /// - `set_log_level`: callback for adjusting the log level implied by runtime requests.
    /// - `task_name`: this Service's task identity, used to name the session
    ///   Logger and to route connectors started by unary (Spec / Validate /
    ///   Apply) requests, which are not part of a labeled session.
    /// - `publisher_factory`: opens publishers for appending to collection partitions.
    /// - `logger_factory`: opens a Logger per session, which sinks connector
    ///   logs and reports runtime events.
    /// - `registry`: in-flight handler registry, shared with any co-hosted admin surface.
    /// - `disks`: `Persistent` for a reactor, or `Ephemeral` for a local harness.
    pub fn new(
        connector_router: std::sync::Arc<dyn proto_grpc::connector::Router>,
        set_log_level: Option<std::sync::Arc<dyn Fn(ops::LogLevel) + Send + Sync>>,
        task_name: String,
        publisher_factory: P,
        logger_factory: L,
        registry: service_kit::Registry,
        data_plane_signer: Option<proto_grpc::Signer>,
        disks: crate::shard::disk::Disks,
    ) -> Self {
        Self {
            connector_router,
            set_log_level,
            task_name,
            publisher_factory,
            logger_factory,
            registry,
            data_plane_signer,
            disks,
        }
    }

    /// Wrap this service in its typed tonic server, for composition
    /// with sibling services on a `tonic::transport::Server::builder()`.
    pub fn into_tonic_service(self) -> proto_grpc::runtime::shard_server::ShardServer<Self> {
        proto_grpc::runtime::shard_server::ShardServer::new(self)
            .max_decoding_message_size(proto_grpc::MAX_MESSAGE_SIZE)
            .max_encoding_message_size(usize::MAX)
    }

    /// Apply the dynamic log level if a setter was provided.
    pub fn set_log_level(&self, level: ops::LogLevel) {
        if level == ops::LogLevel::UndefinedLevel {
            // No-op
        } else if let Some(set_log_level) = &self.set_log_level {
            (set_log_level)(level);
        }
    }

    pub fn spawn_materialize<R>(
        &self,
        controller_rx: R,
    ) -> mpsc::UnboundedReceiver<tonic::Result<proto::Materialize>>
    where
        R: Stream<Item = tonic::Result<proto::Materialize>> + Send + Unpin + 'static,
    {
        let service = self.clone();
        let (controller_tx, response_rx) =
            mpsc::unbounded_channel::<tonic::Result<proto::Materialize>>();
        let error_tx = controller_tx.clone();

        tokio::spawn(async move {
            let handler = super::materialize::serve(service, controller_rx, controller_tx);
            if let Err(status) = proto_grpc::catch_panic(handler).await {
                let _ = error_tx.send(Err(status)); // The ONLY send of Err.
            }
        });
        response_rx
    }

    pub fn spawn_capture<R>(
        &self,
        controller_rx: R,
    ) -> mpsc::UnboundedReceiver<tonic::Result<proto::Capture>>
    where
        R: Stream<Item = tonic::Result<proto::Capture>> + Send + Unpin + 'static,
    {
        let service = self.clone();
        let (controller_tx, response_rx) =
            mpsc::unbounded_channel::<tonic::Result<proto::Capture>>();
        let error_tx = controller_tx.clone();

        tokio::spawn(async move {
            let handler = super::capture::serve(service, controller_rx, controller_tx);
            if let Err(status) = proto_grpc::catch_panic(handler).await {
                let _ = error_tx.send(Err(status)); // The ONLY send of Err.
            }
        });
        response_rx
    }

    pub fn spawn_derive<R>(
        &self,
        controller_rx: R,
    ) -> mpsc::UnboundedReceiver<tonic::Result<proto::Derive>>
    where
        R: Stream<Item = tonic::Result<proto::Derive>> + Send + Unpin + 'static,
    {
        let service = self.clone();
        let (controller_tx, response_rx) =
            mpsc::unbounded_channel::<tonic::Result<proto::Derive>>();
        let error_tx = controller_tx.clone();

        tokio::spawn(async move {
            let handler = super::derive::serve(service, controller_rx, controller_tx);
            if let Err(status) = proto_grpc::catch_panic(handler).await {
                let _ = error_tx.send(Err(status)); // The ONLY send of Err.
            }
        });
        response_rx
    }
}

#[cfg(test)]
impl<L: crate::LoggerFactory> Service<crate::publish::RecordingPublisherFactory, L> {
    /// Build a Service of local connectors which records what it publishes.
    pub(crate) fn new_test(task_name: &str, logger_factory: L) -> Self {
        let registry = service_kit::Registry::new();
        let (_connector_svc, connector_router) = ::connector::Service::new_local(
            String::new(),
            None,
            registry.clone(),
            std::sync::Arc::new(flow_client_next::secret_resolver::NoOp),
        );
        Self::new(
            std::sync::Arc::new(connector_router),
            None,
            task_name.to_string(),
            crate::publish::RecordingPublisherFactory,
            logger_factory,
            registry,
            None,
            crate::shard::Disks::Persistent { uds_path: None },
        )
    }
}

#[tonic::async_trait]
impl<P: crate::PublisherFactory, L: crate::LoggerFactory> proto_grpc::runtime::shard_server::Shard
    for Service<P, L>
{
    type CaptureStream = futures::stream::BoxStream<'static, tonic::Result<proto::Capture>>;
    type DeriveStream = futures::stream::BoxStream<'static, tonic::Result<proto::Derive>>;
    type MaterializeStream = futures::stream::BoxStream<'static, tonic::Result<proto::Materialize>>;

    async fn materialize(
        &self,
        request: tonic::Request<tonic::Streaming<proto::Materialize>>,
    ) -> tonic::Result<tonic::Response<Self::MaterializeStream>> {
        let controller_rx = proto_grpc::chunk::join(request.into_inner());
        Ok(tonic::Response::new(proto_grpc::chunk::split_responses(
            wrappers::UnboundedReceiverStream::new(self.spawn_materialize(controller_rx)),
        )))
    }

    async fn capture(
        &self,
        request: tonic::Request<tonic::Streaming<proto::Capture>>,
    ) -> tonic::Result<tonic::Response<Self::CaptureStream>> {
        let controller_rx = proto_grpc::chunk::join(request.into_inner());
        Ok(tonic::Response::new(proto_grpc::chunk::split_responses(
            wrappers::UnboundedReceiverStream::new(self.spawn_capture(controller_rx)),
        )))
    }

    async fn derive(
        &self,
        request: tonic::Request<tonic::Streaming<proto::Derive>>,
    ) -> tonic::Result<tonic::Response<Self::DeriveStream>> {
        let controller_rx = proto_grpc::chunk::join(request.into_inner());
        Ok(tonic::Response::new(proto_grpc::chunk::split_responses(
            wrappers::UnboundedReceiverStream::new(self.spawn_derive(controller_rx)),
        )))
    }
}
