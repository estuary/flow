//! Server-streaming RPCs over the JSON gateway which brokers serve at `/v1/`.
//!
//! gRPC requires HTTP/2 end-to-end. The gateway requires only HTTP/1.1, so its
//! RPCs also work through a proxy which terminates TLS and forwards requests
//! as HTTP/1.1.

use futures::{AsyncBufReadExt, StreamExt, TryStreamExt};
use hyper_util::client::proxy::matcher;
use serde::de::value::MapDeserializer;
use std::collections::BTreeMap;

/// Is `endpoint` reached through a proxy of the process environment?
///
/// This is the determination which reqwest makes when it sends a request.
/// gRPC channels ignore proxies and dial directly, so a proxied endpoint
/// must use the gateway.
pub(super) fn is_proxied(endpoint: &str) -> bool {
    static PROXIES: std::sync::LazyLock<matcher::Matcher> =
        std::sync::LazyLock::new(matcher::Matcher::from_system);

    intercepts(&PROXIES, endpoint)
}

fn intercepts(proxies: &matcher::Matcher, endpoint: &str) -> bool {
    // Plaintext endpoints are expected to be loopback or cluster-local,
    // and are always dialed directly.
    endpoint.starts_with("https://")
        && endpoint
            .parse()
            .is_ok_and(|uri| proxies.intercept(&uri).is_some())
}

/// Start the server-streaming RPC at `path` of the `endpoint` gateway.
pub(super) async fn server_streaming<Request, Response>(
    client: &reqwest::Client,
    endpoint: &str,
    path: &str,
    metadata: proto_grpc::Metadata,
    request: &Request,
) -> tonic::Result<super::RpcStream<Response>>
where
    Request: serde::Serialize,
    Response: serde::de::DeserializeOwned + Send + 'static,
{
    let response = client
        .post(format!("{}{path}", endpoint.trim_end_matches('/')))
        .headers(metadata.0.into_headers())
        .json(request)
        .send()
        .await
        .map_err(unavailable)?;

    let http_status = response.status();
    if !http_status.is_success() {
        let body = response.bytes().await.map_err(unavailable)?;
        return Err(parse_failure(http_status, &body));
    }

    Ok(response
        .bytes_stream()
        .map_err(std::io::Error::other)
        .into_async_read()
        // Also yields a final line without a newline, which is how
        // the gateway writes an error that ends a stream.
        .lines()
        .map(|line| parse_line(&line.map_err(unavailable)?))
        .boxed())
}

/// Line is a newline-delimited message of a gateway response body.
/// It borrows the fields of a result, as their content may be large.
#[derive(serde::Deserialize)]
#[serde(rename_all = "lowercase")]
enum Line<'a> {
    #[serde(borrow)]
    Result(BTreeMap<&'a str, &'a serde_json::value::RawValue>),
    Error(Status),
}

/// Status is the gateway's encoding of a gRPC status. Its code is `code` if the
/// RPC failed to start, and `grpcCode` if the RPC started and then failed.
#[derive(serde::Deserialize)]
struct Status {
    #[serde(alias = "grpcCode")]
    code: i32,
    #[serde(default)]
    message: String,
}

impl From<Status> for tonic::Status {
    fn from(Status { code, message }: Status) -> Self {
        tonic::Status::new(code.into(), message)
    }
}

fn parse_line<Response: serde::de::DeserializeOwned>(line: &str) -> tonic::Result<Response> {
    let malformed = |err| tonic::Status::internal(format!("malformed gateway response: {err}"));

    match serde_json::from_str(line).map_err(malformed)? {
        Line::Result(mut response) => {
            // The gateway encodes empty bytes as null, which pbjson refuses.
            response.retain(|_, value| value.get() != "null");
            Response::deserialize(MapDeserializer::new(response.into_iter())).map_err(malformed)
        }
        Line::Error(status) => Err(status.into()),
    }
}

/// Map the body of an unsuccessful HTTP response into a Status.
fn parse_failure(http_status: reqwest::StatusCode, body: &[u8]) -> tonic::Status {
    if let Ok(Line::Error(status)) = serde_json::from_slice(body) {
        return status.into();
    }
    if let Ok(status) = serde_json::from_slice::<Status>(body) {
        return status.into();
    }

    // This response is from an intermediary, and not from the gateway.
    let transient = http_status.is_server_error()
        || http_status == reqwest::StatusCode::REQUEST_TIMEOUT
        || http_status == reqwest::StatusCode::TOO_MANY_REQUESTS;

    let code = if transient {
        tonic::Code::Unavailable
    } else {
        tonic::Code::Unknown
    };
    let body = String::from_utf8_lossy(&body[..body.len().min(256)]);
    tonic::Status::new(code, format!("HTTP status {http_status}: {body}"))
}

fn unavailable(err: impl std::error::Error) -> tonic::Status {
    // The Display of reqwest::Error omits its cause,
    // as does that of an io::Error which wraps it.
    let mut message = err.to_string();
    let mut source = err.source();

    while let Some(err) = source {
        message = format!("{message}: {err}");
        source = err.source();
    }
    tonic::Status::unavailable(message)
}

#[cfg(test)]
mod test {
    use super::*;
    use proto_gazette::broker;

    #[test]
    fn test_intercepts() {
        let proxies = matcher::Matcher::builder()
            .all("http://proxy:3128")
            .no("localhost,cluster.internal")
            .build();

        let cases = [
            "https://broker.example.com",
            "https://broker.example.com:8080",
            "https://broker.cluster.internal",
            "https://localhost:8080",
            "http://broker.example.com",
            "http://127.0.0.1:8080",
            "unix:///broker.sock",
        ]
        .map(|endpoint| (endpoint, intercepts(&proxies, endpoint)));

        insta::assert_debug_snapshot!(cases);

        let proxies = matcher::Matcher::builder().build();
        assert!(!intercepts(&proxies, "https://broker.example.com"));
    }

    #[tokio::test]
    async fn test_server_streaming() {
        // Echo the request, and then respond as directed by its journal.
        async fn serve(
            headers: axum::http::HeaderMap,
            axum::Json(request): axum::Json<serde_json::Value>,
        ) -> (axum::http::StatusCode, String) {
            assert_eq!(headers["authorization"], "Bearer a-token");
            assert_eq!(request["offset"], "-1");

            let (status, body) = match request["journal"].as_str().unwrap() {
                "ok" => (
                    200,
                    concat!(
                        r#"{"result":{"status":"OK","header":null,"offset":"5","writeHead":"10","fragment":{"journal":"ok","begin":"5","end":"10","sum":{"part1":"0","part2":"0","part3":0},"compressionCodec":"GZIP","backingStore":"","modTime":"0","pathPostfix":""},"fragmentUrl":"","content":null}}"#,
                        "\n",
                        r#"{"result":{"status":"OK","header":null,"offset":"5","writeHead":"0","fragment":null,"fragmentUrl":"","content":"aGVsbG8="}}"#,
                        "\n",
                    ),
                ),
                "fails-later" => (
                    200,
                    concat!(
                        r#"{"result":{"status":"OK","offset":"5","content":"aGVsbG8="}}"#,
                        "\n",
                        r#"{"error":{"grpcCode":14,"httpCode":503,"message":"broker is stopping","httpStatus":"Service Unavailable","details":[]}}"#,
                    ),
                ),
                "malformed" => (200, "<html>"),
                "fails-to-stream" => (
                    401,
                    r#"{"error":{"grpcCode":16,"httpCode":401,"message":"missing token","httpStatus":"Unauthorized","details":[]}}"#,
                ),
                "fails-to-start" => (400, r#"{"code":3,"message":"bad journal","details":[]}"#),
                "proxy-refuses" => (403, "host not allowed"),
                "proxy-throttles" => (429, "slow down"),
                "proxy-unavailable" => (502, "bad gateway"),
                journal => panic!("unexpected journal {journal}"),
            };
            (status.try_into().unwrap(), body.to_string())
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/", listener.local_addr().unwrap());
        let app = axum::Router::new().route("/v1/journals/read", axum::routing::post(serve));
        tokio::spawn(async move { axum::serve(listener, app).await });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let mut outcomes = Vec::new();

        for journal in [
            "ok",
            "fails-later",
            "malformed",
            "fails-to-stream",
            "fails-to-start",
            "proxy-refuses",
            "proxy-throttles",
            "proxy-unavailable",
        ] {
            let responses = server_streaming::<_, broker::ReadResponse>(
                &client,
                &endpoint,
                "/v1/journals/read",
                proto_grpc::Metadata::new()
                    .with_bearer_token("a-token")
                    .unwrap(),
                &broker::ReadRequest {
                    journal: journal.to_string(),
                    offset: -1,
                    ..Default::default()
                },
            )
            .await;

            let responses = match responses {
                Ok(stream) => stream.collect::<Vec<_>>().await,
                Err(status) => vec![Err(status)],
            };
            let responses: Vec<_> = responses
                .into_iter()
                .map(|r| r.map_err(|status| format!("{:?}: {}", status.code(), status.message())))
                .collect();

            outcomes.push((journal, responses));
        }
        insta::assert_debug_snapshot!(outcomes);
    }
}
