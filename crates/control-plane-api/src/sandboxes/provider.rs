//! The interface to a service which hosts the instances of sandboxes.
//!
//! It's deliberately small: an instance is ephemeral compute, and a provider
//! only starts, prepares, and terminates instances, and says how to dial them.
//! Each instance's entrypoint is `flowctl raw sandbox-init` (see
//! `crates/sandbox-init`), which serves the `sandbox.Sandbox` gRPC service.
//! The controller and clients reach it through an [`Endpoint`].

/// A service which starts and terminates sandbox instances.
///
/// A sandbox's controller task (see `controller.rs`) makes every call. It
/// retries a failed call after the task's heartbeat times out, including a call
/// that was cut short when its process died. So every call must be idempotent.
///
/// `start` may be called repeatedly with a handle until a first call to
/// `prepare` with `start`'s returned State. After that, the controller promises
/// to terminate the instance before it starts another, under a new handle.
#[async_trait::async_trait]
pub trait Provider: Send + Sync {
    /// Persisted on each sandbox record, selecting the provider that serves it.
    fn kind(&self) -> &'static str;

    /// Ensures that the instance identified by `handle` is running, doing as
    /// little as it can, and returns its provider identity to persist. The
    /// controller chooses and persists `handle` first: it's an idempotency key
    /// and a retry finds an instance which an earlier call started.
    async fn start(&self, handle: &str) -> anyhow::Result<State>;

    /// Brings a started instance to readiness, performing whatever the
    /// provider requires, after which its sandbox-init can be dialed.
    async fn prepare(&self, state: &State) -> anyhow::Result<()>;

    /// Terminates the instance. An instance which no longer exists is not an
    /// error.
    async fn terminate(&self, state: &State) -> anyhow::Result<()>;

    /// Returns an endpoint for dialing the instance's sandbox-init.
    async fn endpoint(&self, state: &State) -> anyhow::Result<Endpoint>;
}

/// Provider-assigned identity of an instance, persisted on its sandbox record.
pub type State = serde_json::Value;

/// How to dial an instance's sandbox-init.
#[derive(Debug, Clone, PartialEq)]
pub struct Endpoint {
    /// URL of sandbox-init, whose scheme selects the transport: `unix` for a
    /// local socket, or `https`.
    pub url: String,
    /// gRPC metadata which callers attach to each call, such as an
    /// `authorization`. It's opaque to callers.
    pub metadata: Vec<(String, String)>,
    /// When `metadata` expires, if it does.
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
}

pub type Client = proto_grpc::sandbox::sandbox_client::SandboxClient<
    tonic::service::interceptor::InterceptedService<
        tonic::transport::Channel,
        proto_grpc::Metadata,
    >,
>;

impl Endpoint {
    /// Lazily dials the endpoint, returning a client which attaches its metadata.
    pub fn dial(&self) -> anyhow::Result<Client> {
        use anyhow::Context;

        let mut metadata = tonic::metadata::MetadataMap::new();
        for (name, value) in &self.metadata {
            let name = tonic::metadata::AsciiMetadataKey::from_bytes(name.as_bytes())
                .with_context(|| format!("invalid sandbox endpoint metadata name {name:?}"))?;
            let value = value
                .parse()
                .with_context(|| format!("invalid sandbox endpoint metadata value of {name}"))?;
            metadata.insert(name, value);
        }
        let channel = proto_grpc::dial_channel(&self.url)
            .with_context(|| format!("invalid sandbox endpoint {}", self.url))?;

        Ok(
            proto_grpc::sandbox::sandbox_client::SandboxClient::with_interceptor(
                channel,
                proto_grpc::Metadata(metadata),
            ),
        )
    }
}
