//! The `connector.Connector` gRPC service, and its in-process entry point.
//!
//! Both entry points eagerly spawn the same handler. Its response sends are
//! best-effort; clients close their request channel to initiate graceful stop,
//! and dropping the response stream tears the session down as well.

use crate::proto;
use futures::{Stream, StreamExt, stream::BoxStream};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tracing::instrument::WithSubscriber;

/// What a connector needs in order to update its task configuration and secrets:
/// the signer of the token which authorizes it, and the two services it calls.
#[derive(Clone)]
pub struct TaskUpdate {
    /// Signs the `TASK_UPDATE` token handed to the connector.
    pub signer: proto_grpc::Signer,
    /// Control-plane base URL, serving `/task/set-secret` and
    /// `/task/update-config`.
    pub control_api: url::Url,
    /// config-encryption base URL, serving `/secret/encrypt`. The connector
    /// wraps its own plaintext there, so the control plane never sees it.
    pub config_encryption: url::Url,
    /// Interval at which the connector's `task-update.json` is re-minted.
    pub refresh_interval: std::time::Duration,
}

impl TaskUpdate {
    pub fn new(
        signer: proto_grpc::Signer,
        control_api: url::Url,
        config_encryption: url::Url,
    ) -> Self {
        Self {
            signer,
            control_api,
            config_encryption,
            refresh_interval: crate::policy::TASK_UPDATE_LIFETIME.to_std().unwrap() / 2,
        }
    }
}

#[cfg(test)]
impl TaskUpdate {
    pub(crate) fn for_test() -> Self {
        Self::new(
            proto_grpc::Signer::new(
                "fqdn.example.com".to_string(),
                tokens::jwt::EncodingKey::from_secret(b"a reactor's data-plane key"),
            ),
            url::Url::parse("https://control.example.com/").unwrap(),
            url::Url::parse("https://config-encryption.example.com/").unwrap(),
        )
    }
}

/// Service implements the `connector.Connector` gRPC service: it starts and
/// drives connectors on behalf of an authorized caller.
#[derive(Clone)]
pub struct Service(std::sync::Arc<ServiceImpl>);

pub struct ServiceImpl {
    /// Type of data plane in which connectors run, which gates local
    /// connectors and non-Estuary images.
    pub(crate) plane: crate::Plane,
    /// Docker network attached to connector containers.
    pub(crate) container_network: String,
    /// VMM capability of this service, or None if it has none.
    pub(crate) vmm: Option<crate::Vmm>,
    /// Authenticates the `PROXY_CONNECTOR` bearer of every stream, in-process
    /// and over the wire alike.
    pub(crate) authenticator: proto_grpc::Authenticator,
    /// Advertised in `Started.process`, telling a caller which reactor its
    /// connector landed on. `None` in local contexts.
    pub(crate) process: Option<proto_gazette::broker::ProcessSpec>,
    /// Registry of in-flight handlers, for the admin surface.
    pub(crate) registry: service_kit::Registry,
    /// Resolves endpoint configuration secrets.
    pub(crate) secret_resolver: std::sync::Arc<dyn flow_client_next::SecretResolver>,
    /// Authorizes connectors to update their task configuration and secrets.
    pub(crate) task_update: Option<TaskUpdate>,
}

/// How a session reached this Service.
#[derive(Copy, Clone)]
pub(crate) enum Transport {
    /// [`Service::spawn_connector`], called by a shard of this process.
    InProcess,
    /// The `connector.Connector` gRPC service, called by a remote bearer.
    Wire,
}

impl std::ops::Deref for Service {
    type Target = ServiceImpl;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Service {
    pub fn new(
        plane: crate::Plane,
        container_network: String,
        vmm: Option<crate::Vmm>,
        authenticator: proto_grpc::Authenticator,
        process: Option<proto_gazette::broker::ProcessSpec>,
        registry: service_kit::Registry,
        secret_resolver: std::sync::Arc<dyn flow_client_next::SecretResolver>,
        task_update: Option<TaskUpdate>,
    ) -> Self {
        Self(std::sync::Arc::new(ServiceImpl {
            plane,
            container_network,
            vmm,
            authenticator,
            process,
            registry,
            secret_resolver,
            task_update,
        }))
    }

    /// Build a local service and router with a shared ephemeral signing key.
    /// This keeps authentication active without external key configuration.
    pub fn new_local(
        container_network: String,
        vmm: Option<crate::Vmm>,
        registry: service_kit::Registry,
        secret_resolver: std::sync::Arc<dyn flow_client_next::SecretResolver>,
    ) -> (Self, crate::ServiceRouter) {
        let key: [u8; 32] = rand::random();

        let service = Self::new(
            crate::Plane::Local,
            container_network,
            vmm,
            proto_grpc::Authenticator::new(
                crate::router::LOCAL_ISSUER.to_string(),
                vec![tokens::jwt::DecodingKey::from_secret(&key)],
            ),
            None, // No dial-able process in a local context.
            registry,
            secret_resolver,
            None, // No TaskUpdate context.
        );
        let signer = proto_grpc::Signer::new(
            crate::router::LOCAL_ISSUER.to_string(),
            tokens::jwt::EncodingKey::from_secret(&key),
        );

        let router = crate::ServiceRouter::new(service.clone(), signer);
        (service, router)
    }

    /// Wrap this service in its typed tonic server, for composition
    /// with sibling services on a `tonic::transport::Server::builder()`.
    pub fn into_tonic_service(
        self,
    ) -> proto_grpc::connector::connector_server::ConnectorServer<Self> {
        proto_grpc::connector::connector_server::ConnectorServer::new(self)
            .max_decoding_message_size(proto_grpc::MAX_MESSAGE_SIZE)
            .max_encoding_message_size(usize::MAX)
    }

    /// Spawn an authenticated connector session in-process, without serialization.
    /// Clients close `request_rx` to begin graceful teardown. Dropping the
    /// returned response receiver is also a teardown signal, raced against both
    /// connector startup and the running session.
    pub fn spawn_connector(
        &self,
        metadata: proto_grpc::Metadata,
        request_rx: mpsc::Receiver<proto::Request>,
    ) -> mpsc::Receiver<tonic::Result<proto::Response>> {
        let (response_tx, response_rx) = mpsc::channel(proto_grpc::CHANNEL_BUFFER);
        match self
            .authenticator
            .authenticate(&metadata.0, proto_flow::capability::PROXY_CONNECTOR)
        {
            Ok(verified) => self.spawn_verified(
                Transport::InProcess,
                verified,
                ReceiverStream::new(request_rx).map(tonic::Result::Ok),
                response_tx,
            ),
            Err(status) => {
                _ = response_tx.try_send(Err(status)); // The ONLY send of Err.
            }
        }
        response_rx
    }

    fn spawn_verified<R>(
        &self,
        transport: Transport,
        verified: tokens::jwt::Verified<proto_gazette::Claims>,
        request_rx: R,
        response_tx: mpsc::Sender<tonic::Result<proto::Response>>,
    ) where
        R: Stream<Item = tonic::Result<proto::Request>> + Send + Unpin + 'static,
    {
        let service = self.clone();
        let error_tx = response_tx.clone();

        tokio::spawn(
            async move {
                let handler =
                    crate::serve::serve(service, transport, verified, request_rx, response_tx);
                if let Err(status) = proto_grpc::catch_panic(handler).await {
                    _ = error_tx.send(Err(status)).await; // The ONLY send of Err.
                }
            }
            // An in-process caller's subscriber receives this connector's events.
            .with_current_subscriber(),
        );
    }
}

#[tonic::async_trait]
impl proto_grpc::connector::connector_server::Connector for Service {
    type ConnectorStream = BoxStream<'static, tonic::Result<proto::Response>>;

    async fn connector(
        &self,
        request: tonic::Request<tonic::Streaming<proto::Request>>,
    ) -> tonic::Result<tonic::Response<Self::ConnectorStream>> {
        let verified = self
            .authenticator
            .authenticate(request.metadata(), proto_flow::capability::PROXY_CONNECTOR)?;

        let (response_tx, response_rx) = mpsc::channel(proto_grpc::CHANNEL_BUFFER);
        self.spawn_verified(
            Transport::Wire,
            verified,
            proto_grpc::chunk::join(request.into_inner()),
            response_tx,
        );

        Ok(tonic::Response::new(proto_grpc::chunk::split_responses(
            ReceiverStream::new(response_rx),
        )))
    }
}
