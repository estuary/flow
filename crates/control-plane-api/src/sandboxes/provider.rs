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
/// that was cut short when its process died. So `prepare` and `terminate` must
/// be idempotent, and `start` must replace whatever an earlier attempt left
/// under the same handle.
#[async_trait::async_trait]
pub trait Provider: Send + Sync {
    /// Persisted on each sandbox record, selecting the provider that serves it.
    fn kind(&self) -> &'static str;

    /// Starts a fresh instance, doing as little as it can. `handle` is chosen
    /// by the controller, which persists it first, and it's unique to the
    /// sandbox's start: it names the instance, so that a retry replaces any
    /// instance an earlier attempt created. Returns the instance's identity,
    /// to persist.
    async fn start(&self, handle: &str) -> anyhow::Result<State>;

    /// Waits for a started instance to come up, until its sandbox-init can be
    /// dialed.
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
    /// URL of sandbox-init, whose scheme selects the transport:
    /// `unix` for a local socket, `http` for plaintext HTTP/2, or `https`.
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
            )
            .max_decoding_message_size(usize::MAX),
        )
    }
}
