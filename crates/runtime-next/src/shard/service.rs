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
//! **Only `Service::spawn_stream` may put an `Err` on a response stream,
//! and only after `serve` has returned.** Failing a session means returning the
//! error up the stack and letting the loop unwind; `spawn_stream` then reports
//! it. The rule buys two things: a response stream's `Err` is unambiguously the
//! whole loop's outcome (never a recoverable per-session hiccup), and a
//! controller reading to termination sees the shard's *last* word rather than
//! racing a session error against a still-running loop.

use crate::{Logger, proto};
use futures::Stream;
use tokio::sync::mpsc;
use tokio_stream::wrappers;
use tracing::instrument::WithSubscriber;

/// Service is the implementation of the controller-facing `Shard` gRPC
/// service trait, hosting one shard's transaction loop.
#[derive(Clone)]
pub struct Service<P: crate::PublisherFactory, L: crate::LoggerFactory> {
    pub connector_router: std::sync::Arc<dyn proto_grpc::connector::Router>,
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
    /// - `task_name`: this Service's task identity, used to name each
    ///   stream's Logger and to route connectors started by unary (Spec / Validate /
    ///   Apply) requests, which are not part of a labeled session.
    /// - `publisher_factory`: opens publishers for appending to collection partitions.
    /// - `logger_factory`: opens a Logger per stream, which sinks connector
    ///   logs, runtime events, and the stream's `tracing` events.
    /// - `registry`: in-flight handler registry, shared with any co-hosted admin surface.
    /// - `disks`: `Persistent` for a reactor, or `Ephemeral` for a local harness.
    pub fn new(
        connector_router: std::sync::Arc<dyn proto_grpc::connector::Router>,
        task_name: String,
        publisher_factory: P,
        logger_factory: L,
        registry: service_kit::Registry,
        data_plane_signer: Option<proto_grpc::Signer>,
        disks: crate::shard::disk::Disks,
    ) -> Self {
        Self {
            connector_router,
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

    /// Spawn the handler returned by `serve`, which responds through the sender
    /// it's given, and return its response stream. The handler runs under the
    /// subscriber of the stream's Logger.
    fn spawn_stream<M, F>(
        &self,
        serve: impl FnOnce(Self, L::Logger, mpsc::UnboundedSender<tonic::Result<M>>) -> F,
    ) -> mpsc::UnboundedReceiver<tonic::Result<M>>
    where
        M: Send + 'static,
        F: std::future::Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let (controller_tx, response_rx) = mpsc::unbounded_channel();
        let error_tx = controller_tx.clone();
        let logger = self.logger_factory.open(&self.task_name);
        let subscriber = logger.subscriber();
        let handler = serve(self.clone(), logger, controller_tx);

        tokio::spawn(
            async move {
                if let Err(status) = proto_grpc::catch_panic(handler).await {
                    let _ = error_tx.send(Err(status)); // The ONLY send of Err.
                }
            }
            .with_subscriber(subscriber),
        );
        response_rx
    }

    pub fn spawn_materialize<R>(
        &self,
        controller_rx: R,
    ) -> mpsc::UnboundedReceiver<tonic::Result<proto::Materialize>>
    where
        R: Stream<Item = tonic::Result<proto::Materialize>> + Send + Unpin + 'static,
    {
        self.spawn_stream(|service, logger, controller_tx| {
            super::materialize::serve(service, logger, controller_rx, controller_tx)
        })
    }

    pub fn spawn_capture<R>(
        &self,
        controller_rx: R,
    ) -> mpsc::UnboundedReceiver<tonic::Result<proto::Capture>>
    where
        R: Stream<Item = tonic::Result<proto::Capture>> + Send + Unpin + 'static,
    {
        self.spawn_stream(|service, logger, controller_tx| {
            super::capture::serve(service, logger, controller_rx, controller_tx)
        })
    }

    pub fn spawn_derive<R>(
        &self,
        controller_rx: R,
    ) -> mpsc::UnboundedReceiver<tonic::Result<proto::Derive>>
    where
        R: Stream<Item = tonic::Result<proto::Derive>> + Send + Unpin + 'static,
    {
        self.spawn_stream(|service, logger, controller_tx| {
            super::derive::serve(service, logger, controller_rx, controller_tx)
        })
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

#[cfg(test)]
mod test {
    use super::*;
    use std::sync::{Arc, Mutex};

    type Lines = Arc<Mutex<Vec<String>>>;

    /// Start a Shard stream of a production logger, whose log lines gather in
    /// the returned `Lines`.
    fn start_stream(
        task_name: &str,
    ) -> (
        mpsc::UnboundedSender<tonic::Result<proto::Materialize>>,
        mpsc::UnboundedReceiver<tonic::Result<proto::Materialize>>,
        Lines,
    ) {
        let lines = Lines::default();
        let sink = lines.clone();

        let service = Service::new_test(
            task_name,
            crate::TaskLoggerFactory::new(
                move |log: &ops::Log| {
                    let level = ops::LogLevel::try_from(log.level).unwrap();
                    let line = format!("{} {}", level.as_str_name(), log.message);
                    sink.lock().unwrap().push(line);
                },
                ops::LogLevel::Warn,
            ),
        );

        let (controller_tx, controller_rx) = mpsc::unbounded_channel();
        let responses =
            service.spawn_materialize(wrappers::UnboundedReceiverStream::new(controller_rx));
        controller_tx
            .send(Ok(proto::Materialize {
                session_loop: Some(proto::SessionLoop::default()),
                ..Default::default()
            }))
            .unwrap();

        (controller_tx, responses, lines)
    }

    /// Run a session at `log_level` which is abandoned as it Joins.
    async fn abandon_join(
        controller_tx: &mpsc::UnboundedSender<tonic::Result<proto::Materialize>>,
        responses: &mut mpsc::UnboundedReceiver<tonic::Result<proto::Materialize>>,
        log_level: ops::LogLevel,
    ) {
        // The Stop is already ready when the session looks for it, so the
        // leader endpoint is never reached.
        for request in [
            proto::Materialize {
                join: Some(proto::Join {
                    shards: vec![proto::join::Shard {
                        labeling: Some(ops::ShardLabeling {
                            log_level: log_level as i32,
                            ..Default::default()
                        }),
                        ..Default::default()
                    }],
                    leader_endpoint: "http://127.0.0.1:1".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            proto::Materialize {
                stop: Some(proto::Stop {}),
                ..Default::default()
            },
        ] {
            controller_tx.send(Ok(request)).unwrap();
        }
        let joined = responses.recv().await.unwrap().unwrap();
        assert!(joined.joined.is_some(), "{joined:?}");
    }

    #[tokio::test]
    async fn streams_of_one_runtime_log_separately() {
        let (a_tx, mut a_rx, a_lines) = start_stream("acmeCo/a");
        let (b_tx, mut b_rx, b_lines) = start_stream("acmeCo/b");

        // Each round is one session of each stream. The level of one stream
        // has no effect on the other, and a later session may change it.
        let mut rounds = Vec::new();
        for (a_level, b_level) in [
            (ops::LogLevel::Info, ops::LogLevel::Warn),
            (ops::LogLevel::Warn, ops::LogLevel::Debug),
        ] {
            abandon_join(&a_tx, &mut a_rx, a_level).await;
            abandon_join(&b_tx, &mut b_rx, b_level).await;

            // Each session sends Joined and logs its end without an await between
            // them. This runtime has one thread, so both have now happened.
            rounds.push((
                std::mem::take(&mut *a_lines.lock().unwrap()),
                std::mem::take(&mut *b_lines.lock().unwrap()),
            ));
        }
        insta::assert_debug_snapshot!(rounds, @r#"
        [
            (
                [
                    "info dialing leader and sending Join",
                    "info controller abandoned Join",
                ],
                [],
            ),
            (
                [],
                [
                    "info dialing leader and sending Join",
                    "info controller abandoned Join",
                    "debug controller must retry Join",
                ],
            ),
        ]
        "#);
    }

    #[tokio::test]
    async fn background_work_logs_to_its_stream() {
        struct FailingSource;

        impl tokens::Source for FailingSource {
            type Token = ();
            type Revoke = std::future::Pending<()>;

            async fn refresh(
                &mut self,
                _started: tokens::DateTime,
            ) -> tonic::Result<Result<((), tokens::TimeDelta, Self::Revoke), tokens::TimeDelta>>
            {
                tracing::warn!("refresh failed");
                Err(tonic::Status::unavailable("no tokens"))
            }
        }

        let lines = Lines::default();
        let sink = lines.clone();
        let logger = crate::LoggerFactory::open(
            &crate::TaskLoggerFactory::new(
                move |log: &ops::Log| sink.lock().unwrap().push(log.message.clone()),
                ops::LogLevel::Debug,
            ),
            "acmeCo/task",
        );

        async {
            // Opens on a thread of the blocking pool.
            let _db = crate::shard::RocksDB::open(None).await.unwrap();
            // Refreshes from a spawned task.
            let watch = tokens::watch(FailingSource).ready_owned().await;
            assert!(watch.token().result().is_err());
        }
        .with_subscriber(logger.subscriber())
        .await;

        let mut lines = lines.lock().unwrap();
        lines.retain(|line| line.contains("column families") || line.contains("refresh"));
        insta::assert_debug_snapshot!(lines, @r#"
        [
            "listed existing rocksdb column families",
            "refresh failed",
        ]
        "#);
    }
}
