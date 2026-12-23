use crate::{local_connector, local_specs};
use anyhow::{Context, bail};
use std::{
    collections::HashMap,
    fmt::Debug,
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Debug, clap::Args)]
#[clap(rename_all = "kebab-case")]
pub struct Oauth {
    /// Path or URL to a Flow specification file.
    #[clap(long)]
    source: String,
    /// Name of the task to test oauth for.
    #[clap(long)]
    task: Option<String>,
    /// Your OAuth application's client ID. This corresponds to the
    /// `connectors.oauth2_client_id` column in the database
    #[clap(long)]
    client_id: String,
    /// Your OAuth application's client secret. This corresponds to the
    /// `connectors.oauth2_client_secret` column in the database
    #[clap(long)]
    client_secret: String,
    /// The endpoint config you want to test with. This is the config for a
    /// sample user account that will perform the end-to-end consent flow
    #[clap(long, value_parser = parse_json)]
    endpoint_config: serde_json::Value,
    /// If the connector's oauth spec required needs any other values injected.
    /// This will match the `connectors.oauth2_injected_values` column in the database.
    #[clap(long, value_parser = parse_json)]
    injected_values: Option<serde_json::Value>,
}

// Unless it's given a parser, clap builds a `serde_json::Value` flag with
// `From<String>`, which makes a JSON string instead of parsing the text.
fn parse_json(input: &str) -> Result<serde_json::Value, serde_json::Error> {
    serde_json::from_str(input)
}

const OAUTH_CREDENTIALS_KEY: &str = "credentials";

pub async fn do_oauth(
    ctx: &mut crate::CliContext,
    Oauth {
        source,
        task,
        client_id,
        client_secret,
        endpoint_config,
        injected_values,
    }: &Oauth,
) -> anyhow::Result<()> {
    let Some(user_access_token) = ctx.access_token() else {
        anyhow::bail!("This command can only be run when authenticated");
    };
    let source = build::arg_source_to_url(source, false)?;
    let mut draft = local_specs::surface_errors(local_specs::load(&source).await.into_result())?;
    sources::inline_draft_catalog(&mut draft);

    // Identify the capture to inspect.
    // TODO (jshearer): materialization support
    let needle = if let Some(needle) = task {
        needle.as_str()
    } else if draft.captures.len() == 1 {
        draft.captures.first().unwrap().capture.as_str()
    } else if draft.captures.is_empty() {
        anyhow::bail!("sourced specification files do not contain any captures");
    } else {
        anyhow::bail!(
            "sourced specification files contain multiple captures. Use --capture to identify a specific one"
        );
    };

    let capture = match draft
        .captures
        .binary_search_by_key(&needle, |c| c.capture.as_str())
    {
        Ok(index) => &draft.captures[index],
        Err(_) => anyhow::bail!("could not find the capture {needle}"),
    };
    let model = capture.model.as_ref().expect("not a deletion");

    println!(
        "Performing oauth flow on task '{}'",
        capture.capture.as_str()
    );

    let spec_req = validation::capture_spec_request(&model.endpoint, &model.shards);

    // Get the task spec's oauth field
    let router = ctx.local_connector_router();
    let spec_response =
        local_connector::spec_capture(&*router, model.shards.log_level.as_deref(), spec_req)
            .await?;

    let oauth_spec = spec_response
        .oauth2
        .expect("Connector did not return an oauth config");

    // Let's make sure that the provided endpoint config matches the
    // schema emitted by the connector
    let curi = url::Url::parse("flow://fixture").unwrap();
    let mut parsed_schema: serde_json::Value =
        serde_json::from_slice(&spec_response.config_schema_json).unwrap();

    // We have to remove the special "credentials" key from the list of required fields
    // because the whole point of this command is to generate it, so it's expected
    // to be missing from the input. Also validate that it's there in the first place,
    // as it needs to be for oauth to work properly.
    let creds_key_position = parsed_schema
        .get("required")
        .and_then(|val| val.as_array())
        .and_then(|required_fields| {
            required_fields.iter().position(|item| {
                item.as_str()
                    .map(|str| str.eq(OAUTH_CREDENTIALS_KEY))
                    .unwrap_or(false)
            })
        })
        .expect(format!("{OAUTH_CREDENTIALS_KEY} must be a required field").as_str());

    // Unwrap here because we already validate above
    parsed_schema
        .get_mut("required")
        .unwrap()
        .as_array_mut()
        .unwrap()
        .remove(creds_key_position);

    let schema = json::schema::build(&curi, &parsed_schema).unwrap();
    let mut validator = doc::Validator::new(schema).unwrap();

    validator
        .validate(endpoint_config, |_| None)
        .map_err(|invalid| {
            anyhow::anyhow!("Provided endpoint config did not match schema: {invalid}")
        })?;

    println!(
        "Got connector's OAuth spec: {}",
        serde_json::to_string_pretty(&oauth_spec)?
    );

    let port = 16963;

    let redirect_uri = format!("http://localhost:{port}/");
    tracing::warn!(
        "Make sure that your application has {redirect_uri} set as an allowed redirect URL"
    );

    let mut oauth_endpoint = ctx.config.get_pg_url().clone();
    oauth_endpoint.set_path("functions/v1/oauth");

    #[derive(serde::Deserialize, serde::Serialize)]
    struct AuthorizeResponse {
        url: String,
        state: String,
        code_verifier: String,
    }

    let authorize_response_bytes = reqwest::Client::new()
        .post(oauth_endpoint.clone())
        .bearer_auth(&user_access_token)
        .header("apikey", ctx.config.get_pg_public_token())
        .json(&serde_json::json!({
            "operation": "auth-url",
            "connector_config": {
                "oauth2_client_id": client_id,
                "oauth2_spec": oauth_spec
            },
            "redirect_uri": redirect_uri,
            "config": endpoint_config
        }))
        .send()
        .await
        .context("Fetching auth-url")?
        .bytes()
        .await?;

    let authorize_response = serde_json::from_slice::<AuthorizeResponse>(&authorize_response_bytes)
        .with_context(|| {
            let str = std::str::from_utf8(&authorize_response_bytes).unwrap();
            format!("Unexpected auth-url response body: {str}")
        })?;

    println!(
        "Got authorize response: {}",
        serde_json::to_string_pretty(&authorize_response).unwrap()
    );
    println!("Opening authorize URL {}", authorize_response.url);

    if let Err(error) = open::that(&authorize_response.url) {
        tracing::warn!(%error, "Couldn't open a browser. Open the authorize URL above yourself");
    }

    let redirect_params = get_single_request_query(([127, 0, 0, 1], port)).await?;

    println!("Got auth code response parameters: {:?}", redirect_params);

    let mut code_request_body = serde_json::json!({
        "operation": "access-token",
        "connector_config": {
            "oauth2_client_id": client_id,
            "oauth2_client_secret": client_secret,
            "oauth2_injected_values": injected_values.as_ref().unwrap_or(&serde_json::json!(null)),
            "oauth2_spec": oauth_spec
        },
        "state": authorize_response.state,
        "code_verifier": authorize_response.code_verifier,
        "config": endpoint_config,
        "redirect_uri": redirect_uri
    });

    let code_request_map = code_request_body.as_object_mut().unwrap();

    for (k, v) in redirect_params.into_iter() {
        code_request_map.insert(k, serde_json::Value::String(v));
    }

    println!(
        "Exchanging auth code for access token. Request map: {}",
        serde_json::to_string_pretty(&code_request_map).unwrap()
    );

    let code_response = reqwest::Client::new()
        .post(oauth_endpoint)
        .bearer_auth(&user_access_token)
        .header("apikey", ctx.config.get_pg_public_token())
        .json(&code_request_body)
        .send()
        .await?;

    let status = code_response.status();
    let code_response_bytes = code_response.bytes().await?;

    if !status.is_success() {
        bail!(
            "Access token request failed with status {status}: {}",
            String::from_utf8_lossy(&code_response_bytes)
        );
    }

    let code_response = serde_json::from_slice::<serde_json::Value>(&code_response_bytes)
        .with_context(|| {
            let str = String::from_utf8_lossy(&code_response_bytes);
            format!("Unexpected access-token response body: {str}")
        })?;

    // Some providers reject a token request with a success status and an
    // error body. The edge function then finds none of the fields that
    // `accessTokenResponseMap` names, and returns an empty object.
    if code_response == serde_json::json!({}) {
        bail!("Access token response held none of the fields in accessTokenResponseMap");
    }

    println!(
        "🎉 Got access token response: \n{}",
        serde_json::to_string_pretty(&code_response)?
    );

    Ok(())
}

/// Spawns an HTTP server that listens for a single request
/// then shuts down and returns that requet's query params.
pub async fn get_single_request_query<S>(listen_addr: S) -> anyhow::Result<HashMap<String, String>>
where
    std::net::SocketAddr: From<S>,
    S: Debug,
{
    let (tx, rx) = tokio::sync::oneshot::channel::<HashMap<String, String>>();
    // All this because a oneshot Sender's `.send()` method consumes `self`
    let wrapped = Arc::new(Mutex::new(Some(tx)));

    let app = axum::Router::new().route("/", axum::routing::get({
        let tx = wrapped.clone();
        move |axum::extract::Query(query): axum::extract::Query<HashMap<String, String>>| async move {
            let mut maybe_sender = tx.try_lock().unwrap();
            if let Some(tx) = maybe_sender.take() {
                tx.send(query).unwrap();
                axum::response::Html("You may close this window now.")
            } else {
                axum::response::Html("Something went wrong")
            }
        }
    }));

    let addr = std::net::SocketAddr::from(listen_addr);
    let listener = tokio::net::TcpListener::bind(addr).await?;

    tokio::select! {
        result = axum::serve(listener, app) => {
            result?;
            bail!("Server exited early")
        }
        _ = tokio::time::sleep(Duration::from_secs(90)) => {
            bail!("Timed out waiting for auth code redirect")
        }
        resp = rx => {
            return Ok(resp?)
        }
    }
}

#[cfg(test)]
mod test {
    use super::Oauth;

    #[derive(clap::Parser)]
    struct Cli {
        #[clap(flatten)]
        oauth: Oauth,
    }

    #[test]
    fn json_flags_are_parsed_as_json() {
        let cli = <Cli as clap::Parser>::try_parse_from([
            "oauth",
            "--source=flow.yaml",
            "--client-id=id",
            "--client-secret=secret",
            r#"--endpoint-config={"host":"example.com"}"#,
            r#"--injected-values={"tenant":"acmeCo"}"#,
        ])
        .unwrap();

        assert_eq!(
            cli.oauth.endpoint_config,
            serde_json::json!({"host": "example.com"})
        );
        assert_eq!(
            cli.oauth.injected_values,
            Some(serde_json::json!({"tenant": "acmeCo"}))
        );
    }
}
