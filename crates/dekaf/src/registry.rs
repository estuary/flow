use super::App;
use crate::{
    CollectionUnavailable, DekafError, SessionAuthentication, from_downstream_topic_name,
    log_appender, task_manager, to_downstream_topic_name,
};
use anyhow::Context;
use axum::extract::Request;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum_extra::headers;
use itertools::Itertools;
use kafka_protocol::{messages::TopicName, protocol::StrBytes};
use std::sync::Arc;

// Build an axum::Router which implements a subset of the Confluent Schema Registry API,
// sufficient for decoding Avro-encoded topic data.
pub fn build_router(app: Arc<App>) -> axum::Router<()> {
    use axum::routing::get;

    let schema_router = axum::Router::new()
        .route("/subjects", get(all_subjects))
        .route(
            "/subjects/{subject}/versions/latest",
            get(get_subject_latest),
        )
        .route("/schemas/ids/{id}", get(get_schema_by_id))
        .layer(axum::middleware::from_fn_with_state(
            app.clone(),
            authenticate_and_proxy,
        ))
        .layer(tower_http::trace::TraceLayer::new_for_http())
        .with_state(app);

    schema_router
}

// List all collections as "subjects", which are generally Kafka topics in the ecosystem.
#[tracing::instrument(skip_all)]
async fn all_subjects(
    axum::extract::Extension(mut auth): axum::extract::Extension<SessionAuthentication>,
) -> Response {
    wrap(async move {
        let strict_topic_names = match &auth {
            SessionAuthentication::Task(auth) => auth.config.strict_topic_names,
            SessionAuthentication::Redirect { config, .. } => config.strict_topic_names,
        };

        auth.fetch_all_collection_names()
            .await
            .context("failed to list collections from the control plane")
            .map(|collections| {
                collections
                    .into_iter()
                    .map(|name| {
                        if strict_topic_names {
                            to_downstream_topic_name(TopicName::from(StrBytes::from_string(name)))
                                .to_string()
                        } else {
                            name
                        }
                    })
                    .flat_map(|collection| {
                        vec![format!("{collection}-key"), format!("{collection}-value")]
                    })
                    .collect_vec()
            })
    })
    .await
}

// Fetch the "latest" schema for a subject (collection).
#[tracing::instrument(skip(auth))]
async fn get_subject_latest(
    axum::extract::Extension(mut auth): axum::extract::Extension<SessionAuthentication>,
    axum::extract::Path(subject): axum::extract::Path<String>,
) -> Response {
    wrap(async move {
        let (is_key, collection) = if subject.ends_with("-value") {
            (false, &subject[..subject.len() - 6])
        } else if subject.ends_with("-key") {
            (true, &subject[..subject.len() - 4])
        } else {
            anyhow::bail!("expected subject to end with -key or -value")
        };

        let client = &auth.flow_client().await?.pg_client();

        let collection = match super::Collection::new(
            &auth,
            &from_downstream_topic_name(TopicName::from(StrBytes::from_string(
                collection.to_string(),
            ))),
        )
        .await
        .context("failed to fetch collection metadata")?
        .ready()
        {
            Ok(c) => c,
            Err(CollectionUnavailable::NotFound) => {
                anyhow::bail!("collection {collection} does not exist")
            }
            Err(CollectionUnavailable::NotReady) => {
                anyhow::bail!("collection {collection} exists but has no journals available")
            }
        };

        let (key_id, value_id) = collection
            .registered_schema_ids(&client)
            .await
            .context("failed to resolve registered Avro schemas")?;

        let (id, schema) = if is_key {
            (key_id, &collection.key_schema)
        } else {
            (value_id, &collection.value_schema)
        };

        let serialized_schema =
            serde_json::to_string(schema).context("Cannot parse Schema from JSON")?;

        Ok(serde_json::json!({
            "id": id,
            "schema": serialized_schema,
            "schemaType": "AVRO",
            "subject": subject,
            "version": 1,
        }))
    })
    .await
}

// Fetch the schema with the given ID.
// Schemas are content-addressed and immutable, so an ID uniquely identifies a Avro schema.
#[tracing::instrument(skip(app, auth))]
async fn get_schema_by_id(
    axum::extract::State(app): axum::extract::State<Arc<App>>,
    axum::extract::Extension(mut auth): axum::extract::Extension<SessionAuthentication>,
    axum::extract::Path(id): axum::extract::Path<u32>,
) -> Response {
    wrap(async move {
        let client = &auth.flow_client().await?.pg_client();

        let SessionAuthentication::Task(task_auth) = &auth else {
            unreachable!("flow_client() fails for a redirected session");
        };
        let task_state = task_auth.task_state_listener.get().await?;

        #[derive(serde::Deserialize)]
        struct Row {
            avro_schema: serde_json::Value,
            catalog_name: String,
        }

        let now = time::OffsetDateTime::now_utc();
        let now = now
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();

        let response = client
            .from("registered_avro_schemas")
            .eq("registry_id", format!("{id}"))
            .update(serde_json::json!({"updated_at": now}).to_string())
            .select("avro_schema,catalog_name")
            .execute()
            .await
            .and_then(|r| r.error_for_status())
            .context("querying for an already-registered schema")?;

        let bytes = response.bytes().await?;
        let mut rows: Vec<Row> = serde_json::from_slice(&bytes)?;

        let Some(Row {
            avro_schema,
            catalog_name,
        }) = rows.pop()
        else {
            anyhow::bail!("could not find schema with registry id {id}");
        };

        let spec = match task_state.as_ref() {
            task_manager::TaskState::Authorized { spec, .. }
            | task_manager::TaskState::Redirect { spec, .. } => spec,
        };

        // Answer as for an unknown ID.
        if let Err(err) = check_task_binds(&app, &task_auth.task_name, spec, &catalog_name).await {
            tracing::warn!(
                { log_appender::EXCLUDE_FROM_TASK_LOGGING } = true,
                ?err,
                task_name = task_auth.task_name,
                registry_id = id,
                catalog_name,
                "schema lookup refused"
            );
            anyhow::bail!("could not find schema with registry id {id}");
        }

        Ok(serde_json::json!({
            "schema": avro_schema.to_string(),
        }))
    })
    .await
}

// Succeeds if the task binds collection `catalog_name`.
// `spec` may predate the task's latest publication, so a miss re-fetches it.
async fn check_task_binds(
    app: &App,
    task_name: &str,
    spec: &proto_flow::flow::MaterializationSpec,
    catalog_name: &str,
) -> anyhow::Result<()> {
    let binds = |spec: &proto_flow::flow::MaterializationSpec| {
        spec.resolved_bindings().any(|(_binding, resolved)| {
            resolved.is_some_and(|(collection, _identity)| collection.name == catalog_name)
        })
    };
    if binds(spec) {
        return Ok(());
    }

    let (task_manager::DekafTaskAuth::Auth { spec, .. }
    | task_manager::DekafTaskAuth::Redirect { spec, .. }) = tokio::time::timeout(
        app.task_manager.timeout,
        task_manager::fetch_dekaf_task_auth(
            &app.client_base,
            task_name,
            &app.data_plane_fqdn,
            &app.data_plane_signer,
        ),
    )
    .await
    .context("timed out fetching the task spec")??;

    anyhow::ensure!(binds(&spec), "task doesn't bind the schema's collection");

    tracing::info!(
        { log_appender::EXCLUDE_FROM_TASK_LOGGING } = true,
        task_name,
        catalog_name,
        "schema lookup allowed after fetching the task spec"
    );
    Ok(())
}

async fn wrap<F, T>(fut: F) -> Response
where
    T: serde::Serialize,
    F: std::future::Future<Output = anyhow::Result<T>>,
{
    match fut.await {
        Ok(inner) => (axum::http::StatusCode::OK, axum::Json::from(inner)).into_response(),
        Err(err) => {
            let err = format!("{err:#?}");
            tracing::warn!(err, "request failed");
            (axum::http::StatusCode::BAD_REQUEST, err).into_response()
        }
    }
}

async fn proxy_request_to_target(
    target_dekaf_registry_address: &str,
    uri: axum::http::Uri,
    auth: headers::Authorization<headers::authorization::Basic>,
) -> Response {
    let target_url = format!(
        "{}{}",
        target_dekaf_registry_address,
        uri.path_and_query().map(|pq| pq.as_str()).unwrap_or("/")
    );

    let client = reqwest::Client::new();

    match client
        .get(&target_url)
        .basic_auth(auth.username(), Some(auth.password()))
        .send()
        .await
    {
        Ok(response) => {
            let status = response.status();
            let headers = response.headers().clone();

            match response.bytes().await {
                Ok(body) => {
                    let mut response = axum::response::Response::new(axum::body::Body::from(body));
                    *response.status_mut() = axum::http::StatusCode::from_u16(status.as_u16())
                        .unwrap_or(axum::http::StatusCode::INTERNAL_SERVER_ERROR);

                    // Copy relevant headers from the proxied response
                    for (name, value) in headers.iter() {
                        if let Ok(header_name) =
                            axum::http::HeaderName::from_bytes(name.as_str().as_bytes())
                        {
                            if let Ok(header_value) =
                                axum::http::HeaderValue::from_bytes(value.as_bytes())
                            {
                                response.headers_mut().insert(header_name, header_value);
                            }
                        }
                    }

                    response
                }
                Err(err) => {
                    let err = format!("Failed to read response body: {err:#?}");
                    tracing::error!(err, "proxy request failed");
                    (axum::http::StatusCode::BAD_GATEWAY, err).into_response()
                }
            }
        }
        Err(err) => {
            let err = format!("Failed to proxy request to {}: {err:#?}", target_url);
            tracing::error!(err, "proxy request failed");
            (axum::http::StatusCode::BAD_GATEWAY, err).into_response()
        }
    }
}

async fn authenticate_and_proxy(
    axum::extract::State(app): axum::extract::State<Arc<App>>,
    axum_extra::TypedHeader(auth): axum_extra::TypedHeader<
        headers::Authorization<headers::authorization::Basic>,
    >,
    uri: axum::http::Uri,
    mut req: Request,
    next: Next,
) -> Response {
    match app.authenticate(auth.username(), auth.password()).await {
        Ok(SessionAuthentication::Redirect {
            target_dekaf_registry_address,
            target_dataplane_fqdn,
            ..
        }) => match target_dekaf_registry_address {
            Some(addr) => proxy_request_to_target(&addr, uri, auth).await,
            None => {
                let err = format!(
                    "Cannot redirect to dataplane {}: it has no Dekaf schema registry configured",
                    target_dataplane_fqdn
                );
                tracing::error!(err, "proxy request failed");
                (axum::http::StatusCode::BAD_GATEWAY, err).into_response()
            }
        },
        Ok(auth) => {
            // Insert the authentication into request extensions so handlers can access it
            req.extensions_mut().insert(auth);
            next.run(req).await
        }
        Err(DekafError::Authentication(auth_err)) => {
            let err = format!("{auth_err:#?}");
            tracing::warn!(err, "authentication failed");
            (axum::http::StatusCode::UNAUTHORIZED, err).into_response()
        }
        Err(err) => {
            let err = format!("{err:#?}");
            tracing::error!(err, "unexpected error during authentication");
            (axum::http::StatusCode::INTERNAL_SERVER_ERROR, err).into_response()
        }
    }
}
