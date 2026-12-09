//! Shared fixtures for shard handler tests.
use crate::proto;
use futures::StreamExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::mpsc;

/// A fake Leader which answers every Join with a consensus Joined, and then
/// holds its stream open without sending anything further.
struct ConsensusLeader {
    // Set as a Joined is handed to the transport.
    joined_written: Arc<AtomicBool>,
}

fn consensus<M: proto_grpc::chunk::Chunked>(
    request: tonic::Streaming<M>,
    joined_written: Arc<AtomicBool>,
    joined: M,
) -> futures::stream::BoxStream<'static, tonic::Result<M>> {
    let mut shard_rx = proto_grpc::chunk::join(request);

    proto_grpc::chunk::split_responses(
        futures::stream::once(async move {
            _ = shard_rx.next().await; // Join.
            joined_written.store(true, Ordering::SeqCst);
            Ok(joined)
        })
        .chain(futures::stream::pending()),
    )
}

#[tonic::async_trait]
impl proto_grpc::runtime::leader_server::Leader for ConsensusLeader {
    type DeriveStream = futures::stream::BoxStream<'static, tonic::Result<proto::Derive>>;
    type MaterializeStream = futures::stream::BoxStream<'static, tonic::Result<proto::Materialize>>;

    async fn derive(
        &self,
        request: tonic::Request<tonic::Streaming<proto::Derive>>,
    ) -> tonic::Result<tonic::Response<Self::DeriveStream>> {
        Ok(tonic::Response::new(consensus(
            request.into_inner(),
            self.joined_written.clone(),
            proto::Derive {
                joined: Some(proto::Joined::default()),
                ..Default::default()
            },
        )))
    }

    async fn materialize(
        &self,
        request: tonic::Request<tonic::Streaming<proto::Materialize>>,
    ) -> tonic::Result<tonic::Response<Self::MaterializeStream>> {
        Ok(tonic::Response::new(consensus(
            request.into_inner(),
            self.joined_written.clone(),
            proto::Materialize {
                joined: Some(proto::Joined::default()),
                ..Default::default()
            },
        )))
    }
}

/// Serve a fake Leader which answers every Join with a consensus Joined.
/// Returns its endpoint, and a flag it sets as it writes a Joined.
pub(crate) async fn serve_consensus_leader() -> (String, Arc<AtomicBool>) {
    let joined_written = Arc::new(AtomicBool::new(false));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());

    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(proto_grpc::runtime::leader_server::LeaderServer::new(
                ConsensusLeader {
                    joined_written: joined_written.clone(),
                },
            ))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    (endpoint, joined_written)
}

/// A controller stream which yields `head`, and then yields `tail` only once
/// `open` is set.
///
/// Setting `open` does not wake the stream's task. A session waiting on its
/// leader is next polled when the leader stream wakes it, so `tail` becomes
/// ready in the same poll as the leader's response.
pub(crate) fn gated<M: Send + 'static>(
    head: Vec<M>,
    mut tail: mpsc::UnboundedReceiver<tonic::Result<M>>,
    open: Arc<AtomicBool>,
) -> impl futures::Stream<Item = tonic::Result<M>> + Send + Unpin + 'static {
    futures::stream::iter(head.into_iter().map(Ok)).chain(futures::stream::poll_fn(move |cx| {
        if !open.load(Ordering::SeqCst) {
            return std::task::Poll::Pending;
        }
        tail.poll_recv(cx)
    }))
}

/// Flatten controller responses for a snapshot: an Err becomes its message.
pub(crate) fn snapshot<M: serde::Serialize>(
    responses: Vec<tonic::Result<M>>,
) -> Vec<Result<M, String>> {
    responses
        .into_iter()
        .map(|response| response.map_err(|status| status.message().to_string()))
        .collect()
}
