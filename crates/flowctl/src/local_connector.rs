use proto_flow::{capture, connector, derive, flow, materialize};

/// Adapts flowctl's local connector calls to ordinary execution.
/// Normalizing owned requests keeps the caller's catalog intact for publication.
pub(crate) struct Router {
    inner: std::sync::Arc<dyn proto_grpc::connector::Router>,
    noticed: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl Router {
    pub(crate) fn new(inner: std::sync::Arc<dyn proto_grpc::connector::Router>) -> Self {
        Self {
            inner,
            noticed: Default::default(),
        }
    }
}

impl proto_grpc::connector::Router for Router {
    fn open(
        &self,
        task_type: ops::TaskType,
        task_name: &str,
        mut request_rx: tokio::sync::mpsc::Receiver<connector::Request>,
    ) -> tokio::sync::mpsc::Receiver<tonic::Result<connector::Response>> {
        let (ordinary_tx, ordinary_rx) = tokio::sync::mpsc::channel(proto_grpc::CHANNEL_BUFFER);
        let noticed = self.noticed.clone();

        tokio::spawn(async move {
            loop {
                let mut request = tokio::select! {
                    request = request_rx.recv() => match request {
                        Some(request) => request,
                        None => return,
                    },
                    () = ordinary_tx.closed() => return,
                };
                if ordinary(&mut request)
                    && !noticed.swap(true, std::sync::atomic::Ordering::Relaxed)
                {
                    tracing::warn!(
                        "Local connectors run without VMM isolation or task egress filtering."
                    );
                }
                if ordinary_tx.send(request).await.is_err() {
                    return;
                }
            }
        });

        self.inner.open(task_type, task_name, ordinary_rx)
    }
}

/// The service requires Start.execution to agree with the built spec in Apply
/// or Open. Returns whether the request asked for isolation or egress filtering.
fn ordinary(request: &mut connector::Request) -> bool {
    let connector::Request { start, kind, .. } = request;

    let spec = match kind {
        Some(connector::request::Kind::Capture(capture::Request {
            kind: Some(capture::request::Kind::Apply(apply)),
            ..
        })) => apply.capture.as_mut().map(|spec| &mut spec.execution),
        Some(connector::request::Kind::Capture(capture::Request {
            kind: Some(capture::request::Kind::Open(open)),
            ..
        })) => open.capture.as_mut().map(|spec| &mut spec.execution),
        Some(connector::request::Kind::Derive(derive::Request {
            kind: Some(derive::request::Kind::Open(open)),
            ..
        })) => open
            .collection
            .as_mut()
            .filter(|spec| {
                spec.derivation
                    .as_ref()
                    .is_some_and(|derivation| derivation.execution.is_some())
            })
            .and_then(|spec| proto_flow::Arc::make_mut(spec).derivation.as_mut())
            .map(|derivation| &mut derivation.execution),
        Some(connector::request::Kind::Materialize(materialize::Request {
            kind: Some(materialize::request::Kind::Apply(apply)),
            ..
        })) => apply
            .materialization
            .as_mut()
            .map(|spec| &mut spec.execution),
        Some(connector::request::Kind::Materialize(materialize::Request {
            kind: Some(materialize::request::Kind::Open(open)),
            ..
        })) => open
            .materialization
            .as_mut()
            .map(|spec| &mut spec.execution),
        _ => None,
    };
    let start = start.as_mut().map(|start| &mut start.execution);

    start
        .into_iter()
        .chain(spec)
        .fold(false, |ignored, execution| {
            let requested = execution.take();
            ignored
                || requested
                    .is_some_and(|requested| *requested != flow::ConnectorExecution::default())
        })
}

pub(crate) async fn unary(
    router: &dyn proto_grpc::connector::Router,
    log_level: Option<&str>,
    kind: proto_flow::connector::request::Kind,
) -> anyhow::Result<(
    proto_flow::connector::response::Started,
    proto_flow::connector::response::Kind,
)> {
    proto_grpc::connector::unary(
        router,
        &ops::tracing_log_handler,
        proto_flow::connector::Request {
            start: Some(proto_flow::connector::request::Start {
                log_level: log_level
                    .and_then(ops::LogLevel::from_str_name)
                    .unwrap_or_default() as i32,
                ..Default::default()
            }),
            kind: Some(kind),
            ..Default::default()
        },
        std::time::Duration::MAX,
        std::time::Duration::MAX,
    )
    .await
}

pub(crate) async fn spec_capture(
    router: &dyn proto_grpc::connector::Router,
    log_level: Option<&str>,
    spec: proto_flow::capture::request::Spec,
) -> anyhow::Result<proto_flow::capture::response::Spec> {
    let (_started, response) = unary(
        router,
        log_level,
        proto_flow::connector::request::Kind::Capture(proto_flow::capture::Request {
            kind: Some(proto_flow::capture::request::Kind::Spec(spec)),
            ..Default::default()
        }),
    )
    .await?;
    let Some(proto_flow::capture::Response {
        kind: Some(proto_flow::capture::response::Kind::Spec(spec)),
        ..
    }) = proto_grpc::connector::unwrap_capture(response)
    else {
        anyhow::bail!("connector didn't send expected capture Spec response");
    };
    Ok(*spec)
}

pub(crate) async fn spec_derive(
    router: &dyn proto_grpc::connector::Router,
    log_level: Option<&str>,
    spec: proto_flow::derive::request::Spec,
) -> anyhow::Result<proto_flow::derive::response::Spec> {
    let (_started, response) = unary(
        router,
        log_level,
        proto_flow::connector::request::Kind::Derive(proto_flow::derive::Request {
            kind: Some(proto_flow::derive::request::Kind::Spec(spec)),
            ..Default::default()
        }),
    )
    .await?;
    let Some(proto_flow::derive::Response {
        kind: Some(proto_flow::derive::response::Kind::Spec(spec)),
        ..
    }) = proto_grpc::connector::unwrap_derive(response)
    else {
        anyhow::bail!("connector didn't send expected derive Spec response");
    };
    Ok(*spec)
}

pub(crate) async fn spec_materialize(
    router: &dyn proto_grpc::connector::Router,
    log_level: Option<&str>,
    spec: proto_flow::materialize::request::Spec,
) -> anyhow::Result<proto_flow::materialize::response::Spec> {
    let (_started, response) = unary(
        router,
        log_level,
        proto_flow::connector::request::Kind::Materialize(proto_flow::materialize::Request {
            kind: Some(proto_flow::materialize::request::Kind::Spec(spec)),
            ..Default::default()
        }),
    )
    .await?;
    let Some(proto_flow::materialize::Response {
        kind: Some(proto_flow::materialize::response::Kind::Spec(spec)),
        ..
    }) = proto_grpc::connector::unwrap_materialize(response)
    else {
        anyhow::bail!("connector didn't send expected materialize Spec response");
    };
    Ok(*spec)
}

#[cfg(test)]
mod test {
    use super::{capture, connector, derive, flow, materialize};

    fn vmm() -> Option<Box<flow::ConnectorExecution>> {
        Some(Box::new(flow::ConnectorExecution {
            vmm: true,
            egress: Some(Default::default()),
        }))
    }

    fn derive_open(collection: proto_flow::Arc<flow::CollectionSpec>) -> connector::request::Kind {
        connector::request::Kind::Derive(derive::Request {
            kind: Some(derive::request::Kind::Open(Box::new(
                derive::request::Open {
                    collection: Some(collection),
                    ..Default::default()
                },
            ))),
            ..Default::default()
        })
    }

    fn embedding_spec(execution: Option<Box<flow::ConnectorExecution>>) -> Vec<connector::Request> {
        let capture_spec = Some(flow::CaptureSpec {
            execution: execution.clone(),
            ..Default::default()
        });
        let materialization_spec = Some(flow::MaterializationSpec {
            execution: execution.clone(),
            ..Default::default()
        });
        let collection = proto_flow::Arc::new(flow::CollectionSpec {
            derivation: Some(Box::new(flow::collection_spec::Derivation {
                execution: execution.clone(),
                ..Default::default()
            })),
            ..Default::default()
        });
        let of_capture = |kind| {
            connector::request::Kind::Capture(capture::Request {
                kind: Some(kind),
                ..Default::default()
            })
        };
        let of_materialize = |kind| {
            connector::request::Kind::Materialize(materialize::Request {
                kind: Some(kind),
                ..Default::default()
            })
        };

        [
            of_capture(capture::request::Kind::Apply(Box::new(
                capture::request::Apply {
                    capture: capture_spec.clone(),
                    ..Default::default()
                },
            ))),
            of_capture(capture::request::Kind::Open(Box::new(
                capture::request::Open {
                    capture: capture_spec,
                    ..Default::default()
                },
            ))),
            derive_open(collection),
            of_materialize(materialize::request::Kind::Apply(Box::new(
                materialize::request::Apply {
                    materialization: materialization_spec.clone(),
                    ..Default::default()
                },
            ))),
            of_materialize(materialize::request::Kind::Open(Box::new(
                materialize::request::Open {
                    materialization: materialization_spec,
                    ..Default::default()
                },
            ))),
        ]
        .into_iter()
        .map(|kind| connector::Request {
            start: Some(connector::request::Start {
                execution: execution.clone(),
                ..Default::default()
            }),
            kind: Some(kind),
            ..Default::default()
        })
        .collect()
    }

    #[test]
    fn ordinary_clears_start_and_built_spec_together() {
        for (mut request, expect) in embedding_spec(vmm()).into_iter().zip(embedding_spec(None)) {
            assert!(super::ordinary(&mut request));
            assert_eq!(request, expect);
        }
        for mut request in embedding_spec(None) {
            assert!(!super::ordinary(&mut request));
        }
    }

    #[test]
    fn ordinary_leaves_a_shared_spec_unchanged() {
        let shared = proto_flow::Arc::new(flow::CollectionSpec {
            derivation: Some(Box::new(flow::collection_spec::Derivation {
                execution: vmm(),
                ..Default::default()
            })),
            ..Default::default()
        });
        let mut request = connector::Request {
            start: Some(connector::request::Start {
                execution: vmm(),
                ..Default::default()
            }),
            kind: Some(derive_open(shared.clone())),
            ..Default::default()
        };

        assert!(super::ordinary(&mut request));
        assert_eq!(shared.derivation.as_ref().unwrap().execution, vmm());
        assert_eq!(
            request.kind,
            Some(derive_open(proto_flow::Arc::new(flow::CollectionSpec {
                derivation: Some(Default::default()),
                ..Default::default()
            })))
        );
    }
}
