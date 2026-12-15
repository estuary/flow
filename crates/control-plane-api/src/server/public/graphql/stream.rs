//! GraphQL over Server-Sent Events. Only the authenticated POST transport
//! is supported. Keep credentials and log search terms out of the URL.
use super::{GraphQLRequest, GraphQLSchema, authorization, task_logs::Failure};
use async_graphql::parser::types;
use axum::response::{IntoResponse, sse};
use futures::StreamExt;
use std::time::Duration;

/// A single, direct selection keeps the cost of each returned record bounded.
/// Expanding aliases or fragments could repeat a large field many times.
fn valid_document(doc: &types::ExecutableDocument) -> bool {
    let mut operations = doc.operations.iter();
    let Some((_, op)) = operations.next() else {
        return false;
    };
    if operations.next().is_some()
        || op.node.ty != types::OperationType::Subscription
        || !doc.fragments.is_empty()
    {
        return false;
    }
    let root = &op.node.selection_set.node;
    if root.items.len() != 1
        || !matches!(&root.items[0].node, types::Selection::Field(f) if f.node.name.node == "taskLogs")
    {
        return false;
    }
    fn direct(set: &types::SelectionSet, depth: usize) -> bool {
        if set.items.is_empty() {
            return true;
        }
        if depth == 0 || set.items.len() > 16 {
            return false;
        }
        let mut names = std::collections::HashSet::new();
        set.items.iter().all(|item| match &item.node {
            types::Selection::Field(f) => {
                f.node.alias.is_none()
                    && names.insert(&f.node.name.node)
                    && direct(&f.node.selection_set.node, depth - 1)
            }
            _ => false,
        })
    }
    direct(root, 3)
}

fn next_event(mut response: async_graphql::Response) -> sse::Event {
    // Subscription setup errors bypass GraphQL's execute extension. Preserve
    // typed denials, but never forward parser text, broker errors or signed URLs.
    for error in &mut response.errors {
        if error
            .source::<authorization::AuthorizationDenied>()
            .is_some()
        {
            authorization::format_denial(error);
            continue;
        }
        let failure = match error.source::<crate::ApiError>() {
            Some(crate::ApiError::Status(s))
                if matches!(
                    s.code(),
                    tonic::Code::Internal
                        | tonic::Code::NotFound
                        | tonic::Code::Unavailable
                        | tonic::Code::DeadlineExceeded
                ) =>
            {
                Failure::Unavailable
            }
            _ => error
                .source::<Failure>()
                .copied()
                .unwrap_or(Failure::InvalidInput),
        };
        let (code, message) = failure.details();
        *error = async_graphql::ServerError::new(message, None);
        error
            .extensions
            .get_or_insert_with(Default::default)
            .set("code", code);
    }
    sse::Event::default()
        .event("next")
        .json_data(response)
        .expect("GraphQL response is JSON")
}

#[axum::debug_handler(state=std::sync::Arc<crate::App>)]
pub(crate) async fn graphql_stream(
    axum::extract::State(app): axum::extract::State<std::sync::Arc<crate::App>>,
    axum::Extension(schema): axum::Extension<GraphQLSchema>,
    env: crate::Envelope,
    headers: axum::http::HeaderMap,
    axum::Json(GraphQLRequest(mut req)): axum::Json<GraphQLRequest>,
) -> axum::response::Response {
    if !headers
        .get("accept")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',').any(|part| {
                part.split(';')
                    .next()
                    .unwrap()
                    .trim()
                    .eq_ignore_ascii_case("text/event-stream")
            })
        })
    {
        return axum::http::StatusCode::NOT_ACCEPTABLE.into_response();
    }
    if !req.parsed_query().is_ok_and(valid_document) {
        return axum::http::StatusCode::BAD_REQUEST.into_response();
    }
    // A client following a 307 before Retry-After can wait for a new
    // authorization snapshot in Envelope::authorization_outcome. Allow
    // the full refresh interval before charging the usual setup timeout.
    let mut setup_timeout = Duration::from_secs(15);
    if env.retry_after > tokens::now() {
        setup_timeout += crate::Snapshot::MIN_REFRESH_INTERVAL.to_std().unwrap();
    }
    let mut stream =
        schema.execute_stream_with_session_data(req.data(app).data(env), Default::default());
    // A retry has to be an HTTP redirect, before the first SSE frame.
    let first = match tokio::time::timeout(setup_timeout, stream.next()).await {
        Ok(Some(first)) => first,
        Ok(None) => return axum::http::StatusCode::BAD_REQUEST.into_response(),
        Err(_) => return axum::http::StatusCode::GATEWAY_TIMEOUT.into_response(),
    };
    if let Some(retry) = super::authorization_retry(&first) {
        return retry;
    }
    let events = futures::stream::iter([first])
        .chain(stream)
        .map(next_event)
        .chain(futures::stream::iter([sse::Event::default()
            .event("complete")
            .data("")]))
        .map(Ok::<_, std::convert::Infallible>);
    let mut response = sse::Sse::new(events)
        .keep_alive(sse::KeepAlive::new().interval(Duration::from_secs(5)))
        .into_response();
    response
        .headers_mut()
        .insert("cache-control", "no-store, no-transform".parse().unwrap());
    response
        .headers_mut()
        .insert("x-accel-buffering", "no".parse().unwrap());
    response
}
