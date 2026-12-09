//! A [`Provider`] of Cloud Run instances, which hosts sandboxes in production.
//!
//! An instance runs one container of the sandbox image, by digest. Its
//! entrypoint, `sandbox-entry`, runs `flowctl raw sandbox-init`, which listens
//! for plaintext HTTP/2 on [`PORT`]. Instances don't set `$PORT`. The instance
//! has [`MEMORY_BYTES`] of memory and [`CPU`] vCPU, and in-memory volumes at
//! `/work`, sized to the snapshot cap, and `/tmp` ([`TMP_BYTES`]). Its egress
//! leaves through the configured VPC subnet. It runs as the runtime service
//! account, which holds no roles, because commands can read its tokens from
//! the metadata server.
//!
//! The provider calls the Cloud Run Admin API (v2 `instances`) rather than
//! `gcloud beta run instances deploy`, which leaves SSH enabled with no flag
//! to disable it. Its credentials are `gcp_auth::provider`'s: a key named by
//! `GOOGLE_APPLICATION_CREDENTIALS` locally, or the metadata server in
//! production.
//!
//! Each instance has a URL, `https://HANDLE-PROJECT_NUMBER.REGION.run.app`,
//! which IAM gates. An endpoint's metadata carries an ID token of the invoker
//! service account, whose audience is the URL. The invoker holds only
//! `roles/run.invoker`. A lost instance's URL answers 404, which
//! `provider::Endpoint::dial` maps to UNIMPLEMENTED.
//!
//! Instances are labeled with their sandbox and handle, and the configured
//! labels. Nothing reaps orphans yet: `gcloud beta run instances list
//! --filter=labels.flow-sandbox:*` finds them.

use super::provider::{Endpoint, FLOWCTL_PATH, MEMORY_BYTES, Provider, State, TMP_BYTES};
use anyhow::Context;

/// Port of sandbox-init in each instance.
pub const PORT: u16 = 8080;
/// vCPU of each instance.
pub const CPU: &str = "2";

/// How long `start` waits for an instance to have a URL, including waiting
/// out the deletion of a failed instance under the same handle (about 26s).
const START_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);
/// How long `prepare` waits for an instance to become ready, and its
/// sandbox-init to answer. A cold image takes about 30s.
const PREPARE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(180);
/// Bounds each probe of a ready instance's sandbox-init.
const PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// Interval of polls of an instance which isn't ready.
const POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
/// An ID token is minted again when less than this remains of it.
const ID_TOKEN_MIN_REMAINING: chrono::TimeDelta = chrono::TimeDelta::minutes(5);

const SCOPES: &[&str] = &[
    "https://www.googleapis.com/auth/cloud-platform",
    // Lets tokeninfo report the email of the resolved identity.
    "https://www.googleapis.com/auth/userinfo.email",
];

/// The provider, whose fields are arguments of an agent. It's configured when
/// any of them are given.
#[derive(Debug, Default, clap::Args)]
#[group(id = "cloud_run_sandbox", multiple = true)]
pub struct CloudRun {
    /// GCP project of Cloud Run sandboxes.
    #[arg(
        id = "cloud_run_sandbox_project",
        long = "cloud-run-sandbox-project",
        env = "CLOUD_RUN_SANDBOX_PROJECT"
    )]
    pub project: Option<String>,
    /// Region of Cloud Run sandboxes, such as `us-east4`.
    #[arg(
        id = "cloud_run_sandbox_region",
        long = "cloud-run-sandbox-region",
        env = "CLOUD_RUN_SANDBOX_REGION"
    )]
    pub region: Option<String>,
    /// Image of Cloud Run sandboxes, by digest (`REPOSITORY/flow-sandbox@sha256:...`).
    #[arg(
        id = "cloud_run_sandbox_image",
        long = "cloud-run-sandbox-image",
        env = "CLOUD_RUN_SANDBOX_IMAGE"
    )]
    pub image: Option<String>,
    /// Email of the service account which instances run as. It must hold no
    /// roles: commands can read its tokens.
    #[arg(
        id = "cloud_run_sandbox_runtime_account",
        long = "cloud-run-sandbox-runtime-account",
        env = "CLOUD_RUN_SANDBOX_RUNTIME_ACCOUNT"
    )]
    pub runtime_account: Option<String>,
    /// Email of the service account whose ID tokens clients present to
    /// instances. It must hold only `roles/run.invoker`.
    #[arg(
        id = "cloud_run_sandbox_invoker_account",
        long = "cloud-run-sandbox-invoker-account",
        env = "CLOUD_RUN_SANDBOX_INVOKER_ACCOUNT"
    )]
    pub invoker_account: Option<String>,
    /// VPC network of instances' egress.
    #[arg(
        id = "cloud_run_sandbox_network",
        long = "cloud-run-sandbox-network",
        env = "CLOUD_RUN_SANDBOX_NETWORK"
    )]
    pub network: Option<String>,
    /// Subnet of instances' egress, within the network.
    #[arg(
        id = "cloud_run_sandbox_subnet",
        long = "cloud-run-sandbox-subnet",
        env = "CLOUD_RUN_SANDBOX_SUBNET"
    )]
    pub subnet: Option<String>,
    /// Labels of each instance, as comma-separated `key=value`.
    #[arg(
        id = "cloud_run_sandbox_labels",
        long = "cloud-run-sandbox-labels",
        env = "CLOUD_RUN_SANDBOX_LABELS",
        value_delimiter = ','
    )]
    pub labels: Vec<String>,

    /// Environment of each instance's sandbox-init, which its commands inherit.
    #[arg(skip)]
    pub env: std::collections::BTreeMap<String, String>,
    /// Size limit of each instance's `/work`, in bytes.
    #[arg(skip)]
    pub work_bytes: u64,
    #[arg(skip)]
    clients: Clients,
}

/// Persisted identity of an instance.
#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Instance {
    /// Instance id, which is its handle.
    pub instance: String,
    /// URL of the instance, which serves its sandbox-init.
    pub url: String,
}

/// What an instance read from the API is doing.
#[derive(Debug, PartialEq)]
pub enum Status {
    /// It's being created or started.
    Pending,
    /// It's running.
    Ready,
    /// It failed, or stopped, and won't run again.
    Failed(String),
    /// It's being deleted.
    Deleting,
}

/// An instance as read from the API.
#[derive(Debug, PartialEq)]
pub struct Observed {
    pub status: Status,
    pub url: Option<String>,
}

impl CloudRun {
    /// Validates a configured provider.
    pub fn validate(&self) -> anyhow::Result<()> {
        for (value, arg) in [
            (&self.project, "--cloud-run-sandbox-project"),
            (&self.region, "--cloud-run-sandbox-region"),
            (&self.image, "--cloud-run-sandbox-image"),
            (&self.runtime_account, "--cloud-run-sandbox-runtime-account"),
            (&self.invoker_account, "--cloud-run-sandbox-invoker-account"),
            (&self.network, "--cloud-run-sandbox-network"),
            (&self.subnet, "--cloud-run-sandbox-subnet"),
        ] {
            anyhow::ensure!(value.is_some(), "{arg} is required by Cloud Run sandboxes");
        }
        let image = self.image.as_deref().unwrap();
        anyhow::ensure!(
            image.contains("@sha256:"),
            "--cloud-run-sandbox-image must pin a digest (@sha256:...), not {image:?}"
        );
        parse_labels(&self.labels)?;
        Ok(())
    }

    fn instances_url(&self) -> String {
        format!(
            "https://run.googleapis.com/v2/projects/{}/locations/{}/instances",
            self.project.as_deref().unwrap(),
            self.region.as_deref().unwrap(),
        )
    }

    async fn get(&self, handle: &str) -> anyhow::Result<Option<Observed>> {
        let api = self.clients.api().await?;
        let request = api.http.get(format!("{}/{handle}", self.instances_url()));
        let response = api.send(request).await?;

        let Some(body) = json_or_missing(response, "getting Cloud Run instance").await? else {
            return Ok(None);
        };
        Ok(Some(parse_instance(&body)))
    }

    async fn create(&self, sandbox: models::Id, handle: &str) -> anyhow::Result<()> {
        let api = self.clients.api().await?;
        let request = api
            .http
            .post(self.instances_url())
            .query(&[("instanceId", handle)])
            .json(&instance_body(self, sandbox, handle));
        let response = api.send(request).await?;

        // Another call created it first, or a deleted instance of the same
        // name hasn't gone yet. Either way, `start` reads it again.
        if response.status() == reqwest::StatusCode::CONFLICT {
            return Ok(());
        }
        let operation = json_or_missing(response, "creating Cloud Run instance")
            .await?
            .context("creating Cloud Run instance: not found")?;
        tracing::info!(handle, operation = ?operation.get("name"), "creating Cloud Run instance");
        Ok(())
    }

    async fn delete(&self, handle: &str) -> anyhow::Result<()> {
        let api = self.clients.api().await?;
        let request = api
            .http
            .delete(format!("{}/{handle}", self.instances_url()));
        let response = api.send(request).await?;

        if json_or_missing(response, "deleting Cloud Run instance")
            .await?
            .is_some()
        {
            tracing::info!(handle, "deleting Cloud Run instance");
        }
        Ok(())
    }

    /// An ID token of the invoker whose audience is `url`, and its expiry.
    /// Tokens are cached by URL.
    async fn id_token(&self, url: &str) -> anyhow::Result<(String, chrono::DateTime<chrono::Utc>)> {
        let now = chrono::Utc::now();
        if let Some((token, expires_at)) = self.clients.id_tokens.lock().unwrap().get(url) {
            if *expires_at - now > ID_TOKEN_MIN_REMAINING {
                return Ok((token.clone(), *expires_at));
            }
        }

        let api = self.clients.api().await?;
        let request = api
            .http
            .post(format!(
                "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{}:generateIdToken",
                self.invoker_account.as_deref().unwrap(),
            ))
            .json(&serde_json::json!({"audience": url}));
        let response = api.send(request).await?;

        let body = json_or_missing(response, "minting Cloud Run sandbox ID token")
            .await?
            .context("minting Cloud Run sandbox ID token: invoker account not found")?;
        let token = body
            .get("token")
            .and_then(|token| token.as_str())
            .context("generateIdToken response has no token")?
            .to_string();
        let expires_at = jwt_expiry(&token)?;

        // Tokens of terminated instances' URLs are dropped as they expire.
        let mut tokens = self.clients.id_tokens.lock().unwrap();
        tokens.retain(|_, (_, expires_at)| *expires_at > now);
        tokens.insert(url.to_string(), (token.clone(), expires_at));

        Ok((token, expires_at))
    }
}

#[async_trait::async_trait]
impl Provider for CloudRun {
    fn kind(&self) -> &'static str {
        "cloud-run"
    }

    async fn start(&self, sandbox: models::Id, handle: &str) -> anyhow::Result<State> {
        let deadline = tokio::time::Instant::now() + START_TIMEOUT;

        // A retry finds the instance which an earlier call created. One which
        // failed holds nothing yet, so it's deleted and created again.
        let url = loop {
            let observed = self.get(handle).await?;
            match observed {
                None => self.create(sandbox, handle).await?,
                Some(Observed {
                    status: Status::Failed(message),
                    ..
                }) => {
                    tracing::warn!(
                        handle,
                        message,
                        "Cloud Run instance failed, so recreating it"
                    );
                    self.delete(handle).await?;
                }
                Some(Observed {
                    status: Status::Pending | Status::Ready,
                    url: Some(url),
                }) => break url,
                Some(_) => {}
            }
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "Cloud Run instance {handle} has no URL after {START_TIMEOUT:?}"
            );
            tokio::time::sleep(POLL_INTERVAL).await;
        };

        let state = Instance {
            instance: handle.to_string(),
            url,
        };
        Ok(serde_json::to_value(state).expect("serializes"))
    }

    async fn prepare(&self, state: &State) -> anyhow::Result<()> {
        let Instance { instance, .. } = parse(state)?;
        let deadline = tokio::time::Instant::now() + PREPARE_TIMEOUT;

        loop {
            match self.get(&instance).await?.map(|observed| observed.status) {
                Some(Status::Ready) => break,
                Some(Status::Pending) => {}
                Some(Status::Failed(message)) => {
                    anyhow::bail!("Cloud Run instance {instance} failed: {message}")
                }
                Some(Status::Deleting) | None => {
                    anyhow::bail!("Cloud Run instance {instance} no longer exists")
                }
            }
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "Cloud Run instance {instance} isn't ready after {PREPARE_TIMEOUT:?}"
            );
            tokio::time::sleep(POLL_INTERVAL).await;
        }

        // The instance is ready before its URL routes to sandbox-init. An idle
        // Snapshot which can never be idle long enough doesn't fence an armed
        // sandbox-init, and an unarmed one refuses it: either has answered.
        loop {
            let mut client = self.endpoint(state).await?.dial()?;
            let request = proto_flow::sandbox::SnapshotRequest {
                if_idle_for_ms: Some(u64::MAX),
            };
            // sandbox-init answers with its first message, so an error may
            // arrive at the call or at the first read.
            let answered = tokio::time::timeout(PROBE_TIMEOUT, async {
                client.snapshot(request).await?.into_inner().message().await
            })
            .await;
            let err = match answered {
                Err(elapsed) => tonic::Status::deadline_exceeded(elapsed.to_string()),
                Ok(Ok(_)) => return Ok(()),
                Ok(Err(status)) if status.code() == tonic::Code::FailedPrecondition => {
                    return Ok(());
                }
                Ok(Err(status))
                    if matches!(
                        status.code(),
                        tonic::Code::Unimplemented | tonic::Code::Unavailable
                    ) =>
                {
                    status
                }
                Ok(Err(status)) => {
                    return Err(proto_grpc::status_to_anyhow(status))
                        .with_context(|| format!("dialing sandbox-init of {instance}"));
                }
            };
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "sandbox-init of Cloud Run instance {instance} isn't answering after \
                 {PREPARE_TIMEOUT:?}: {err:?}"
            );
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    async fn terminate(&self, state: &State) -> anyhow::Result<()> {
        let Instance { instance, url } = parse(state)?;
        self.delete(&instance).await?;
        self.clients.id_tokens.lock().unwrap().remove(&url);
        Ok(())
    }

    async fn endpoint(&self, state: &State) -> anyhow::Result<Endpoint> {
        let Instance { url, .. } = parse(state)?;
        let (token, expires_at) = self.id_token(&url).await?;

        Ok(Endpoint {
            url,
            metadata: vec![("authorization".to_string(), format!("Bearer {token}"))],
            expires_at: Some(expires_at),
        })
    }
}

/// Returns the body which creates instance `handle` of `sandbox`.
pub fn instance_body(config: &CloudRun, sandbox: models::Id, handle: &str) -> serde_json::Value {
    let env: Vec<_> = config
        .env
        .iter()
        .map(|(name, value)| serde_json::json!({"name": name, "value": value}))
        .collect();

    let mut labels =
        parse_labels(&config.labels).expect("labels are validated with the configuration");
    labels.insert("flow-sandbox".to_string(), sandbox.to_string());
    labels.insert("flow-sandbox-handle".to_string(), handle.to_string());

    serde_json::json!({
        "containers": [{
            "image": config.image,
            // The image's entrypoint runs these arguments. A `command` would
            // replace it.
            "args": [FLOWCTL_PATH, "raw", "sandbox-init", "--port", PORT.to_string()],
            "env": env,
            "resources": {"limits": {"cpu": CPU, "memory": mebibytes(MEMORY_BYTES)}},
            // The port's name selects plaintext HTTP/2 to the container.
            "ports": [{"name": "h2c", "containerPort": PORT}],
            "volumeMounts": [
                {"name": "work", "mountPath": "/work"},
                {"name": "tmp", "mountPath": "/tmp"},
            ],
        }],
        "volumes": [
            {"name": "work", "emptyDir": {"medium": "MEMORY", "sizeLimit": mebibytes(config.work_bytes)}},
            {"name": "tmp", "emptyDir": {"medium": "MEMORY", "sizeLimit": mebibytes(TMP_BYTES)}},
        ],
        // All egress leaves through the subnet, whose IPv6 /64 and Cloud NAT
        // are what destinations see.
        "vpcAccess": {
            "egress": "ALL_TRAFFIC",
            "networkInterfaces": [{"network": config.network, "subnetwork": config.subnet}],
        },
        "ingress": "INGRESS_TRAFFIC_ALL",
        // A crashed sandbox-init has lost `/work`. The instance stays down,
        // and its sandbox fails.
        "restartPolicy": "NEVER",
        "serviceAccount": config.runtime_account,
        "sshEnabled": false,
        "labels": labels,
    })
}

/// Parses an instance read from the API.
pub fn parse_instance(body: &serde_json::Value) -> Observed {
    let url = body
        .pointer("/urls/0")
        .and_then(|url| url.as_str())
        .map(str::to_string);

    let condition = body.get("terminalCondition");
    let field = |name: &str| {
        condition
            .and_then(|c| c.get(name))
            .and_then(|v| v.as_str())
            .unwrap_or_default()
    };
    let status = if body.get("deleteTime").is_some() {
        Status::Deleting
    } else {
        match field("state") {
            "CONDITION_SUCCEEDED" => Status::Ready,
            "CONDITION_FAILED" => Status::Failed(
                [field("reason"), field("instanceReason"), field("message")]
                    .into_iter()
                    .filter(|part| !part.is_empty())
                    .collect::<Vec<_>>()
                    .join(": "),
            ),
            _ => Status::Pending,
        }
    };
    Observed { status, url }
}

/// Returns the expiry of a JWT, which it reads without verifying.
pub fn jwt_expiry(token: &str) -> anyhow::Result<chrono::DateTime<chrono::Utc>> {
    use base64::Engine;

    let payload = token.split('.').nth(1).context("ID token isn't a JWT")?;
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .context("decoding ID token payload")?;
    let claims: serde_json::Value =
        serde_json::from_slice(&payload).context("parsing ID token claims")?;
    let exp = claims
        .get("exp")
        .and_then(|exp| exp.as_i64())
        .context("ID token has no exp")?;

    chrono::DateTime::from_timestamp(exp, 0).context("ID token exp is out of range")
}

fn parse_labels(labels: &[String]) -> anyhow::Result<std::collections::BTreeMap<String, String>> {
    labels
        .iter()
        .map(|label| {
            let (key, value) = label
                .split_once('=')
                .with_context(|| format!("Cloud Run sandbox label {label:?} isn't key=value"))?;
            Ok((key.to_string(), value.to_string()))
        })
        .collect()
}

fn mebibytes(bytes: u64) -> String {
    format!("{}Mi", bytes >> 20)
}

fn parse(state: &State) -> anyhow::Result<Instance> {
    serde_json::from_value(state.clone())
        .with_context(|| format!("invalid Cloud Run sandbox state {state}"))
}

/// Returns the JSON body of a successful response, or None if it's a 404.
/// Any other failure is an error with its status and body.
async fn json_or_missing(
    response: reqwest::Response,
    what: &str,
) -> anyhow::Result<Option<serde_json::Value>> {
    let status = response.status();
    if status == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        anyhow::bail!("{what} failed ({status}): {body}");
    }
    let body = response
        .json()
        .await
        .with_context(|| format!("{what}: reading response"))?;
    Ok(Some(body))
}

/// Clients of Google APIs, and the cache of ID tokens. Credentials are found
/// on first use.
#[derive(Default)]
struct Clients {
    api: tokio::sync::OnceCell<Api>,
    /// ID tokens and their expiry, by instance URL.
    id_tokens: std::sync::Mutex<
        std::collections::HashMap<String, (String, chrono::DateTime<chrono::Utc>)>,
    >,
}

impl std::fmt::Debug for Clients {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Clients").finish_non_exhaustive()
    }
}

struct Api {
    http: reqwest::Client,
    tokens: std::sync::Arc<dyn gcp_auth::TokenProvider>,
}

const RETRIES: u32 = 5;

impl Clients {
    async fn api(&self) -> anyhow::Result<&Api> {
        self.api
            .get_or_try_init(|| async {
                let tokens = gcp_auth::provider()
                    .await
                    .context("finding GCP credentials for Cloud Run sandboxes")?;
                let http = reqwest::Client::builder()
                    .connect_timeout(std::time::Duration::from_secs(30))
                    .timeout(std::time::Duration::from_secs(60))
                    .build()
                    .context("building Cloud Run HTTP client")?;
                let api = Api { http, tokens };
                api.log_identity().await;
                Ok(api)
            })
            .await
    }
}

impl Api {
    /// Sends a request with a bearer token, retrying a transient failure.
    async fn send(&self, request: reqwest::RequestBuilder) -> anyhow::Result<reqwest::Response> {
        let token = self
            .tokens
            .token(SCOPES)
            .await
            .context("fetching GCP access token")?;
        let mut attempt = 0;
        loop {
            let retry = request
                .try_clone()
                .expect("requests have in-memory bodies")
                .bearer_auth(token.as_str())
                .send()
                .await;

            attempt += 1;
            let transient = match &retry {
                Ok(response) => {
                    let status = response.status();
                    status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS
                }
                Err(err) => err.is_connect() || err.is_timeout(),
            };
            if !transient || attempt == RETRIES {
                return retry.context("calling Google API");
            }
            tokio::time::sleep(std::time::Duration::from_millis(250 << attempt)).await;
        }
    }

    /// Logs the identity which the credentials resolved to. On a GCE VM
    /// without `GOOGLE_APPLICATION_CREDENTIALS`, it's the VM's own account.
    async fn log_identity(&self) {
        let lookup = async {
            let token = self.tokens.token(SCOPES).await?;
            let info: serde_json::Value = self
                .http
                .get("https://oauth2.googleapis.com/tokeninfo")
                .query(&[("access_token", token.as_str())])
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            anyhow::Ok(info.get("email").cloned().unwrap_or_default())
        };
        match lookup.await {
            Ok(email) => tracing::info!(%email, "Cloud Run sandboxes use GCP identity"),
            Err(err) => tracing::warn!(
                ?err,
                "failed to look up the GCP identity of Cloud Run sandboxes"
            ),
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    fn config() -> CloudRun {
        CloudRun {
            project: Some("acme-sandboxes".to_string()),
            region: Some("us-east4".to_string()),
            image: Some(
                "us-east4-docker.pkg.dev/acme-sandboxes/sandbox/flow-sandbox@sha256:0123"
                    .to_string(),
            ),
            runtime_account: Some(
                "sandbox-runtime@acme-sandboxes.iam.gserviceaccount.com".to_string(),
            ),
            invoker_account: Some(
                "sandbox-invoker@acme-sandboxes.iam.gserviceaccount.com".to_string(),
            ),
            network: Some("sandbox".to_string()),
            subnet: Some("sandbox-us-east4".to_string()),
            labels: vec!["team=platform".to_string()],
            env: [
                (
                    "FLOW_AGENT_URL".to_string(),
                    "https://agent.example/".to_string(),
                ),
                (
                    "FLOW_DASHBOARD_URL".to_string(),
                    "https://dashboard.example/".to_string(),
                ),
            ]
            .into(),
            work_bytes: 1 << 30,
            clients: Default::default(),
        }
    }

    #[test]
    fn create_body() {
        let config = config();
        config.validate().unwrap();
        let sandbox = models::Id::new([1, 2, 3, 4, 5, 6, 7, 8]);
        insta::assert_json_snapshot!(instance_body(&config, sandbox, "sbx-0123456789abcdef"));
    }

    #[test]
    fn validation() {
        let mut unpinned = config();
        unpinned.image =
            Some("us-east4-docker.pkg.dev/acme-sandboxes/sandbox/flow-sandbox:v1".to_string());
        let mut bad_label = config();
        bad_label.labels = vec!["team".to_string()];
        let mut missing = config();
        missing.subnet = None;

        let errors: Vec<_> = [unpinned, bad_label, missing]
            .iter()
            .map(|config| config.validate().unwrap_err().to_string())
            .collect();
        insta::assert_json_snapshot!(errors);
    }

    #[test]
    fn instances() {
        let url = "https://sbx-0123456789abcdef-1234.us-east4.run.app";
        let cases = [
            (
                "creating",
                serde_json::json!({
                    "name": "projects/acme-sandboxes/locations/us-east4/instances/sbx-0123456789abcdef",
                    "reconciling": true,
                    "terminalCondition": {"type": "Ready", "state": "CONDITION_PENDING"},
                }),
            ),
            (
                "ready",
                serde_json::json!({
                    "urls": [url],
                    "terminalCondition": {"type": "Ready", "state": "CONDITION_SUCCEEDED"},
                }),
            ),
            (
                "failed",
                serde_json::json!({
                    "urls": [url],
                    "terminalCondition": {
                        "type": "Ready",
                        "state": "CONDITION_FAILED",
                        "reason": "CONTAINER_MISSING",
                        "message": "Image not found.",
                    },
                }),
            ),
            (
                "exited",
                serde_json::json!({
                    "urls": [url],
                    "terminalCondition": {
                        "type": "Ready",
                        "state": "CONDITION_FAILED",
                        "instanceReason": "INSTANCE_NON_ZERO_EXIT_CODE",
                    },
                }),
            ),
            (
                "deleting",
                serde_json::json!({
                    "urls": [url],
                    "deleteTime": "2026-12-08T00:00:00Z",
                    "terminalCondition": {"type": "Ready", "state": "CONDITION_SUCCEEDED"},
                }),
            ),
        ];
        let parsed: Vec<_> = cases
            .iter()
            .map(|(name, body)| format!("{name}: {:?}", parse_instance(body)))
            .collect();
        insta::assert_json_snapshot!(parsed);
    }

    #[test]
    fn id_token_expiry() {
        use base64::Engine;
        let encode = |value: serde_json::Value| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.to_string())
        };
        let token = format!(
            "{}.{}.signature",
            encode(serde_json::json!({"alg": "RS256"})),
            encode(serde_json::json!({"aud": "https://sbx.run.app", "exp": 1796774400})),
        );
        assert_eq!(
            jwt_expiry(&token).unwrap().to_rfc3339(),
            "2026-12-09T00:00:00+00:00"
        );
        assert!(jwt_expiry("opaque").is_err());
    }

    #[test]
    fn state_round_trip() {
        let state = serde_json::to_value(Instance {
            instance: "sbx-0123456789abcdef".to_string(),
            url: "https://sbx-0123456789abcdef-1234.us-east4.run.app".to_string(),
        })
        .unwrap();
        insta::assert_json_snapshot!(state);
        assert!(parse(&serde_json::json!({"container": "x"})).is_err());
    }
}
