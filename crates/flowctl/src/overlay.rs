//! Decryption of the encrypted overlays of task logs, by a reactor of the
//! task's data plane.
use anyhow::Context;

/// Path of overlay decryption on a reactor front door. Mirrors
/// `OverlayDecryptPath` in `go/runtime/overlay_http.go`.
const DECRYPT_PATH: &str = "/v1/overlay/decrypt";

/// Decrypts overlays of the logs of a task.
pub struct Decrypter {
    auth: tokens::PendingWatch<models::authorizations::UserTaskAuthorization>,
    client: reqwest::Client,
    // If set, the reactor didn't respond and isn't asked again until this time.
    retry_at: Option<std::time::Instant>,
}

impl Decrypter {
    pub fn new(
        auth: tokens::PendingWatch<models::authorizations::UserTaskAuthorization>,
    ) -> anyhow::Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()?;
        Ok(Self {
            auth,
            client,
            retry_at: None,
        })
    }

    /// Merge the overlay of `log`, if it has one. If the overlay can't be
    /// decrypted then warn and return `log` as it is.
    ///
    /// After a request which gets no response, logs are returned as they are for
    /// a minute. Otherwise each of many overlays would wait for the timeout.
    pub async fn decrypt(&mut self, mut log: serde_json::Value) -> serde_json::Value {
        let Some(sealed) = log["fields"][overlay::FIELD].as_str() else {
            return log;
        };
        if self
            .retry_at
            .is_some_and(|at| std::time::Instant::now() < at)
        {
            return log;
        }
        match self.request(sealed).await {
            Ok(overlay) => {
                log["fields"]
                    .as_object_mut()
                    .expect("fields hold the overlay")
                    .remove(overlay::FIELD);
                overlay::merge(&mut log, overlay);
            }
            Err(err) => {
                if err.is::<reqwest::Error>() {
                    self.retry_at =
                        Some(std::time::Instant::now() + std::time::Duration::from_secs(60));
                }
                tracing::warn!(error = %format!("{err:#}"), "failed to decrypt a log")
            }
        }
        log
    }

    async fn request(&self, sealed: &str) -> anyhow::Result<serde_json::Value> {
        #[derive(serde::Deserialize)]
        struct Response {
            overlay: serde_json::Value,
        }
        #[derive(serde::Deserialize)]
        struct ErrorResponse {
            error: ErrorMessage,
        }
        #[derive(serde::Deserialize)]
        struct ErrorMessage {
            message: String,
        }

        // Decryption is authorized by the token which reads the log journal.
        // Fetch it on each request, as a followed read can outlive a token.
        let (address, token) = {
            let ready = self.auth.ready().await.token();
            let model = ready.result()?;
            (model.reactor_address.clone(), model.broker_token.clone())
        };
        let url = url::Url::parse(&address)
            .and_then(|url| url.join(DECRYPT_PATH))
            .with_context(|| format!("building a decrypt URL from reactor address {address}"))?;

        let response = self
            .client
            .post(url)
            .bearer_auth(token)
            .json(&serde_json::json!({"overlay": sealed}))
            .send()
            .await?;
        let status = response.status();
        let body = response.bytes().await?;

        if !status.is_success() {
            // A proxy, or a reactor without this endpoint, doesn't respond in JSON.
            match serde_json::from_slice::<ErrorResponse>(&body) {
                Ok(ErrorResponse { error }) => anyhow::bail!("{status}: {}", error.message),
                Err(_) => anyhow::bail!("{status}"),
            }
        }
        let Response { overlay } = serde_json::from_slice(&body).context("decoding response")?;
        Ok(overlay)
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[tokio::test]
    async fn decrypts_logs() {
        let app = axum::Router::new().route(
            DECRYPT_PATH,
            axum::routing::post(|headers: axum::http::HeaderMap, body: String| async move {
                assert_eq!(headers["authorization"], "Bearer a-broker-token");
                match body.as_str() {
                    r#"{"overlay":"good"}"# => (
                        axum::http::StatusCode::OK,
                        r#"{"overlay":{"fields":{"validation":{"document":{"count":"many"}}}}}"#,
                    ),
                    r#"{"overlay":"bad"}"# => (
                        axum::http::StatusCode::NOT_FOUND,
                        r#"{"error":{"grpcCode":5,"httpCode":404,"message":"cannot be decrypted"}}"#,
                    ),
                    _ => (axum::http::StatusCode::BAD_GATEWAY, "<html>"),
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}/", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let auth = tokens::fixed(Ok(models::authorizations::UserTaskAuthorization {
            reactor_address: address,
            reactor_token: "a-reactor-token".to_string(),
            broker_token: "a-broker-token".to_string(),
            ..Default::default()
        }));
        let mut decrypter = Decrypter::new(auth).unwrap();
        let log =
            |fields: serde_json::Value| serde_json::json!({"message": "hi", "fields": fields});

        let decrypted = decrypter
            .decrypt(log(serde_json::json!({
                "encryptedOverlay": "good",
                "validation": {"basic_output": []},
            })))
            .await;
        assert_eq!(
            decrypted,
            log(serde_json::json!({
                "validation": {"basic_output": [], "document": {"count": "many"}},
            })),
        );

        // Logs without an overlay, or whose overlay can't be decrypted, are unchanged.
        for fields in [
            serde_json::json!(null),
            serde_json::json!({"other": 1}),
            serde_json::json!({"encryptedOverlay": "bad"}),
        ] {
            assert_eq!(decrypter.decrypt(log(fields.clone())).await, log(fields));
        }

        let mut errors = Vec::new();
        for sealed in ["bad", "proxied"] {
            errors.push(decrypter.request(sealed).await.unwrap_err().to_string());
        }
        assert_eq!(decrypter.retry_at, None);

        // If nothing responds, then later overlays aren't tried for a while.
        server.abort();
        _ = server.await;
        let sealed = log(serde_json::json!({"encryptedOverlay": "good"}));
        assert_eq!(decrypter.decrypt(sealed.clone()).await, sealed);
        let retry_at = decrypter.retry_at;
        assert!(retry_at.is_some());
        assert_eq!(decrypter.decrypt(sealed.clone()).await, sealed);
        assert_eq!(decrypter.retry_at, retry_at);

        insta::assert_debug_snapshot!(errors, @r#"
        [
            "404 Not Found: cannot be decrypted",
            "502 Bad Gateway",
        ]
        "#);
    }
}
