use crate::router;
use futures::StreamExt;
use proto_gazette::broker;
use tonic::transport::Channel;

mod append;
mod gateway;
pub mod list;
pub mod read;

// TODO(johnny): Update usages to gazette::journal::read::ReadJsonLines;
pub use read::{ReadJsonLine, ReadJsonLines};

/// ClientFactory is a standard closure shape that builds Gazette
/// journal Clients. It's used for lazy initialization of Clients
/// in dynamically-authorized contexts.
pub type ClientFactory = std::sync::Arc<
    dyn Fn(
            // Authorization Subject.
            // Generally this is a shard ID or template prefix.
            String,
            // Authorization Object.
            // Generally this is a journal name prefix.
            String,
        ) -> Client
        + Send
        + Sync,
>;

// SubClient is the routed sub-client of Client.
type SubClient = proto_grpc::broker::journal_client::JournalClient<
    tonic::service::interceptor::InterceptedService<Channel, proto_grpc::Metadata>,
>;

// RpcStream is a stream of server-streaming RPC responses, of either transport.
type RpcStream<Response> = futures::stream::BoxStream<'static, tonic::Result<Response>>;

/// Client for interacting with Gazette journals.
///
/// RPCs use gRPC, which dials brokers directly. If the environment has a proxy
/// for the default endpoint (`HTTPS_PROXY`, `ALL_PROXY`, and `NO_PROXY`), then
/// List and Read RPCs instead use the JSON gateway of brokers. The gateway
/// doesn't offer other RPCs.
#[derive(Clone)]
pub struct Client {
    fragment_client: reqwest::Client,
    router: crate::Router,
    tokens: tokens::PendingWatch<(proto_grpc::Metadata, broker::process_spec::Id)>,
}

impl Client {
    /// Build a reqwest Client suited for fetching journal fragments,
    /// and for RPCs of the JSON gateway.
    /// This client should be built once and cloned across many Clients.
    pub fn new_fragment_client() -> reqwest::Client {
        reqwest::Client::builder()
            // Use HTTP/1 for fetching fragments, as storage backends may have
            // restricted HTTP/2 flow control and we may have concurrent streams
            // with high throughput / stuffed flow control windows that we expect
            // to read in specific orders (leading to live-lock).
            .http1_only()
            // Bound connections of gateway RPCs. There's no read timeout, as a
            // blocking RPC may wait indefinitely. `read::FRAGMENT_IDLE_TIMEOUT`
            // further bounds fragment connections and reads.
            .connect_timeout(std::time::Duration::from_secs(60))
            .build()
            .unwrap()
    }

    /// Build a Client which dispatches request to the given default endpoint with the given Metadata.
    pub fn new(
        default_endpoint: String,
        fragment_client: reqwest::Client,
        metadata: proto_grpc::Metadata,
        router: crate::Router,
    ) -> Self {
        Self::new_with_tokens(
            |(metadata, endpoint)| Ok((metadata.clone(), endpoint.clone())),
            fragment_client,
            router,
            tokens::fixed(Ok((metadata, default_endpoint))),
        )
    }

    /// Build a Client which draws Metadata and a default endpoint from a tokens::Watch.
    /// The `extract` closure maps the arbitrary Token type into Metadata and default endpoint.
    pub fn new_with_tokens<Token, Extract>(
        extract: Extract,
        fragment_client: reqwest::Client,
        router: crate::Router,
        tokens: tokens::PendingWatch<Token>,
    ) -> Self
    where
        Token: Send + Sync + 'static,
        Extract:
            Fn(&Token) -> tonic::Result<(proto_grpc::Metadata, String)> + Send + Sync + 'static,
    {
        let tokens = tokens.map(move |token, _prior| {
            let (metadata, default_endpoint) = extract(token)?;

            let default_id = broker::process_spec::Id {
                zone: String::new(),
                suffix: default_endpoint,
            };
            Ok((metadata, default_id))
        });

        Self {
            fragment_client,
            router,
            tokens,
        }
    }

    // TODO(johnny): Remove this method once all clients use tokens.
    pub fn with_endpoint_and_metadata(
        &self,
        default_endpoint: String,
        metadata: proto_grpc::Metadata,
    ) -> Self {
        Self::new(
            default_endpoint,
            self.fragment_client.clone(),
            metadata,
            self.router.clone(),
        )
    }

    /// Invoke the Gazette journal Apply API.
    pub async fn apply(&self, req: broker::ApplyRequest) -> crate::Result<broker::ApplyResponse> {
        let mut client = self
            .subclient(
                &mut None, // No route header (any member can apply).
                router::Mode::Default,
            )
            .await?;

        let resp = client
            .apply(req)
            .await
            .map_err(crate::Error::Grpc)?
            .into_inner();

        check_ok(resp.status(), resp)
    }

    /// Invoke the Gazette journal ListFragments API.
    pub async fn list_fragments(
        &self,
        mut req: broker::FragmentsRequest,
    ) -> crate::Result<broker::FragmentsResponse> {
        let mut client = self
            .subclient(&mut req.header, router::Mode::Replica)
            .await?;

        let resp = client
            .list_fragments(req)
            .await
            .map_err(crate::Error::Grpc)?
            .into_inner();

        check_ok(resp.status(), resp)
    }

    pub async fn fragment_store_health(
        &self,
        req: broker::FragmentStoreHealthRequest,
    ) -> crate::Result<broker::FragmentStoreHealthResponse> {
        let mut client = self
            .subclient(
                &mut None, // No route header (any member can check health).
                router::Mode::Default,
            )
            .await?;

        let resp = client
            .fragment_store_health(req)
            .await
            .map_err(crate::Error::Grpc)?
            .into_inner();

        // Surface the store's own diagnostic, which `check_ok` would discard.
        if resp.status() == broker::Status::FragmentStoreUnhealthy {
            return Err(crate::Error::FragmentStoreUnhealthy(
                resp.store_health_error,
            ));
        }
        check_ok(resp.status(), resp)
    }

    /// Start a List RPC.
    async fn start_list(
        &self,
        req: broker::ListRequest,
    ) -> crate::Result<RpcStream<broker::ListResponse>> {
        let mode = router::Mode::Default; // Any member can answer.

        if let Some(stream) = self
            .start_gateway("/v1/journals/list", None, mode, &req)
            .await?
        {
            return Ok(stream);
        }
        let mut client = self.subclient(&mut None, mode).await?;
        Ok(client.list(req).await?.into_inner().boxed())
    }

    /// Start a Read RPC, which is routed using its header. The header is then
    /// cleared, as with Router::route().
    async fn start_read(
        &self,
        req: &mut broker::ReadRequest,
    ) -> crate::Result<RpcStream<broker::ReadResponse>> {
        let mut route_header = req.header.take();
        let mode = router::Mode::Replica;

        if let Some(stream) = self
            .start_gateway("/v1/journals/read", route_header.as_ref(), mode, req)
            .await?
        {
            return Ok(stream);
        }
        let mut client = self.subclient(&mut route_header, mode).await?;
        Ok(client.read(req.clone()).await?.into_inner().boxed())
    }

    /// Start a server-streaming RPC of the JSON gateway,
    /// or return None if the RPC should use gRPC.
    async fn start_gateway<Request, Response>(
        &self,
        path: &str,
        route_header: Option<&broker::Header>,
        route_mode: router::Mode,
        req: &Request,
    ) -> crate::Result<Option<RpcStream<Response>>>
    where
        Request: serde::Serialize,
        Response: serde::de::DeserializeOwned + Send + 'static,
    {
        let token = self.tokens.ready().await.token();
        let (metadata, default_id) = token.result()?;

        if !gateway::is_proxied(&default_id.suffix) {
            return Ok(None);
        }
        let (_id, endpoint) = self.router.select(route_header, route_mode, default_id);

        let stream =
            gateway::server_streaming(&self.fragment_client, endpoint, path, metadata.clone(), req)
                .await?;

        Ok(Some(stream))
    }

    async fn subclient(
        &self,
        route_header: &mut Option<broker::Header>,
        route_mode: router::Mode,
    ) -> crate::Result<SubClient> {
        let token = self.tokens.ready().await.token();
        let (metadata, default_id) = token.result()?;
        let (channel, _local) = self.router.route(route_header, route_mode, default_id)?;

        // TODO(johnny): Use `_local` to selectively enable LZ4 compression
        // when traversing a non-local zone.
        Ok(
            proto_grpc::broker::journal_client::JournalClient::with_interceptor(
                channel,
                metadata.clone(),
            ),
        )
    }
}

fn check_ok<R>(status: broker::Status, r: R) -> Result<R, crate::Error> {
    if status == broker::Status::Ok {
        Ok(r)
    } else {
        Err(crate::Error::BrokerStatus(status))
    }
}
