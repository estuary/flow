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
    /// and a retry finds an instance which an earlier call started. `sandbox`
    /// is the id of the instance's sandbox, which a provider may record on it.
    async fn start(&self, sandbox: models::Id, handle: &str) -> anyhow::Result<State>;

    /// Brings a started instance to readiness, performing whatever the
    /// provider requires, after which its sandbox-init can be dialed.
    async fn prepare(&self, state: &State) -> anyhow::Result<()>;

    /// Terminates the instance. An instance which no longer exists is not an
    /// error.
    async fn terminate(&self, state: &State) -> anyhow::Result<()>;

    /// Returns an endpoint for dialing the instance's sandbox-init.
    async fn endpoint(&self, state: &State) -> anyhow::Result<Endpoint>;
}

/// Path of flowctl in the sandbox image (`local/sandbox.Dockerfile`), which
/// providers run as `flowctl raw sandbox-init` through the image's entrypoint.
pub const FLOWCTL_PATH: &str = "/usr/local/bin/flowctl";

/// Memory of each instance, without swap. Every provider gives its instances
/// the same, so a sandbox behaves alike under each. Files of in-memory
/// volumes count against it, and an instance which runs out is killed.
pub const MEMORY_BYTES: u64 = 8 << 30;

/// Size limit of each instance's `/tmp`, an in-memory volume which holds
/// rootless Podman's images and containers, as well as commands' temporary
/// files and caches. Snapshots leave it out.
pub const TMP_BYTES: u64 = 3 << 30;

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
        tower::util::MapResponse<tonic::transport::Channel, fn(HttpResponse) -> HttpResponse>,
        proto_grpc::Metadata,
    >,
>;

type HttpResponse = axum::http::Response<tonic::body::Body>;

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
        let channel = tower::util::MapResponse::new(
            channel,
            grpc_status_of_http_error as fn(HttpResponse) -> HttpResponse,
        );

        Ok(
            proto_grpc::sandbox::sandbox_client::SandboxClient::with_interceptor(
                channel,
                proto_grpc::Metadata(metadata),
            ),
        )
    }
}

/// Maps an HTTP error without a gRPC status, as a proxy in front of an
/// instance answers, to the gRPC status of its HTTP status. A lost Cloud Run
/// instance's URL answers 404 with an HTML body, which tonic would otherwise
/// decode as gRPC messages and fail as INTERNAL. The mapping is gRPC's own
/// (https://github.com/grpc/grpc/blob/master/doc/http-grpc-status-mapping.md),
/// under which a 404 is UNIMPLEMENTED.
pub fn grpc_status_of_http_error(response: HttpResponse) -> HttpResponse {
    use axum::http::StatusCode;

    let status = response.status();
    if status == StatusCode::OK || response.headers().contains_key("grpc-status") {
        return response;
    }
    let code = match status {
        StatusCode::BAD_REQUEST => tonic::Code::Internal,
        StatusCode::UNAUTHORIZED => tonic::Code::Unauthenticated,
        StatusCode::FORBIDDEN => tonic::Code::PermissionDenied,
        StatusCode::NOT_FOUND => tonic::Code::Unimplemented,
        StatusCode::TOO_MANY_REQUESTS
        | StatusCode::BAD_GATEWAY
        | StatusCode::SERVICE_UNAVAILABLE
        | StatusCode::GATEWAY_TIMEOUT => tonic::Code::Unavailable,
        _ => tonic::Code::Unknown,
    };
    tonic::Status::new(code, format!("HTTP {status}")).into_http()
}
