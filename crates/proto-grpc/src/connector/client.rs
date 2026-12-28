use proto_flow::{capture, connector, derive, materialize, ops};
use tokio::sync::mpsc;

/// Distinguishes execution refusals from connector errors, which may use
/// the same status code. Later requests may also be refused if their built
/// specs change the session's execution.
const EXECUTION_REFUSED: &str = "connector-execution-refused";

/// Mark `status` as the connector service's refusal of a requested execution.
pub fn refuse_execution(mut status: tonic::Status) -> tonic::Status {
    status.metadata_mut().insert(
        EXECUTION_REFUSED,
        tonic::metadata::MetadataValue::from_static("true"),
    );
    status
}

/// Whether `status` is a connector service's refusal of a requested
/// execution (see [`refuse_execution`]).
pub fn is_execution_refused(status: &tonic::Status) -> bool {
    status.metadata().contains_key(EXECUTION_REFUSED)
}

/// Sink of the logs which a connector interleaves with its responses. Logging may
/// wait, and the connector's stream isn't read further until it resolves.
///
/// An `Fn(&ops::Log)` is a sink which never waits or fails.
pub trait LogSink: Sync {
    fn log(&self, log: ops::Log) -> futures::future::BoxFuture<'static, tonic::Result<()>>;
}

impl<F: Fn(&ops::Log) + Sync> LogSink for F {
    fn log(&self, log: ops::Log) -> futures::future::BoxFuture<'static, tonic::Result<()>> {
        self(&log);
        Box::pin(std::future::ready(Ok(())))
    }
}

/// Open `first` through `router`, sink logs until the connector reports
/// `Started`, and return the sender, remaining response receiver, and `Started`.
pub async fn start(
    router: &dyn super::Router,
    logger: &dyn LogSink,
    task_name: &str,
    first: connector::Request,
) -> anyhow::Result<(
    mpsc::Sender<connector::Request>,
    mpsc::Receiver<tonic::Result<connector::Response>>,
    connector::response::Started,
)> {
    if first.start.is_none() {
        return Err(
            tonic::Status::invalid_argument("first Connector request must set `start`").into(),
        );
    }
    let kind = first.kind.as_ref().ok_or_else(|| {
        tonic::Status::invalid_argument("first Connector request must set a protocol request")
    })?;
    let task_type = super::task_type(kind);
    let (request_tx, request_rx) = mpsc::channel(crate::CHANNEL_BUFFER);
    request_tx.try_send(first).expect("channel is empty");
    let mut response_rx = router.open(task_type, task_name, request_rx);
    let verify = crate::verify("Connector", "Started", "connector");

    let started = loop {
        match response_rx.recv().await {
            Some(Err(status)) => return Err(crate::status_to_anyhow(status)),
            item => match verify.not_eof(item)? {
                connector::Response {
                    kind: Some(connector::response::Kind::Started(started)),
                    ..
                } => break started,
                connector::Response {
                    kind: Some(connector::response::Kind::Log(log)),
                    ..
                } => logger.log(log).await.map_err(crate::status_to_anyhow)?,
                response => return Err(verify.fail_msg(response)),
            },
        }
    };
    Ok((request_tx, response_rx, started))
}

/// Drive one Connector request through `router`, consuming `Started`, one
/// protocol response, interleaved logs, and the closing EOF. Timeout errors
/// carry a `tokio::time::error::Elapsed` source so callers can add context.
pub async fn unary(
    router: &dyn super::Router,
    logger: &dyn LogSink,
    request: connector::Request,
    start_timeout: std::time::Duration,
    completion_timeout: std::time::Duration,
) -> anyhow::Result<(connector::response::Started, connector::response::Kind)> {
    let kind = request.kind.as_ref().ok_or_else(|| {
        tonic::Status::invalid_argument("Connector request must set a protocol request")
    })?;
    let (task_type, task_name) = super::task_identity(kind)?;
    let task_name = task_name.to_string();

    // Both the Started Spec and the unary response must be of the request's
    // protocol. `next` enforces the latter and also rejects a second Started
    // or an empty response, as neither is of any protocol.
    let (spec_matches, unwrap): (
        fn(&connector::response::Started) -> bool,
        fn(connector::response::Kind) -> Option<connector::response::Kind>,
    ) = match kind {
        connector::request::Kind::Capture(_) => (
            |started| {
                matches!(
                    started.spec,
                    Some(connector::response::started::Spec::Capture(_))
                )
            },
            |kind| matches!(kind, connector::response::Kind::Capture(_)).then_some(kind),
        ),
        connector::request::Kind::Derive(_) => (
            |started| {
                matches!(
                    started.spec,
                    Some(connector::response::started::Spec::Derive(_))
                )
            },
            |kind| matches!(kind, connector::response::Kind::Derive(_)).then_some(kind),
        ),
        connector::request::Kind::Materialize(_) => (
            |started| {
                matches!(
                    started.spec,
                    Some(connector::response::started::Spec::Materialize(_))
                )
            },
            |kind| matches!(kind, connector::response::Kind::Materialize(_)).then_some(kind),
        ),
    };

    let (request_tx, response_rx, started) =
        tokio::time::timeout(start_timeout, start(router, logger, &task_name, request))
            .await
            .map_err(|elapsed| {
                anyhow::Error::new(elapsed).context("timed out waiting for connector Started")
            })??;

    std::mem::drop(request_tx); // Send EOF after unary request.

    let mut first_error = (!spec_matches(&started)).then(|| {
        anyhow::anyhow!(
            "connector Started has no Spec matching {}",
            task_type.as_str_name()
        )
    });
    let mut unary = None;

    let mut responses = Responses::new(response_rx);

    // Drain through EOF so that a protocol error is preferred over a timeout.
    let completed = async {
        while let Some(item) = responses.next(logger, unwrap).await {
            let err = match item {
                Err(status) => crate::status_to_anyhow(status),
                Ok(_) if unary.is_some() => {
                    anyhow::anyhow!("connector returned more than one unary response")
                }
                Ok(kind) => {
                    unary = Some(kind);
                    continue;
                }
            };
            first_error.get_or_insert(err);
        }
    };
    let completed = tokio::time::timeout(completion_timeout, completed).await;

    if let Some(err) = first_error {
        return Err(err);
    }
    if let Err(elapsed) = completed {
        return Err(
            anyhow::Error::new(elapsed).context("timed out completing unary connector request")
        );
    }
    let response =
        unary.ok_or_else(|| anyhow::anyhow!("connector closed without a unary response"))?;

    Ok((started, response))
}

/// Responses of a started connector.
pub struct Responses {
    rx: mpsc::Receiver<tonic::Result<connector::Response>>,
    /// The last received log, while its sink is still waiting. It's held here so
    /// that a cancelled `next` doesn't lose it.
    logging: Option<futures::future::BoxFuture<'static, tonic::Result<()>>>,
}

impl Responses {
    pub fn new(rx: mpsc::Receiver<tonic::Result<connector::Response>>) -> Self {
        Self { rx, logging: None }
    }

    /// Read the next protocol response while sinking interleaved logs. Returns
    /// `None` at EOF. Fails if a log does, or upon a response of another protocol.
    /// Cancel-safe.
    pub async fn next<R>(
        &mut self,
        logger: &dyn LogSink,
        unwrap: fn(connector::response::Kind) -> Option<R>,
    ) -> Option<tonic::Result<R>> {
        loop {
            if let Err(status) = self.logged().await {
                return Some(Err(status));
            }
            match self.rx.recv().await {
                None => return None,
                Some(Err(status)) => return Some(Err(status)),
                Some(Ok(connector::Response {
                    kind: Some(connector::response::Kind::Log(log)),
                    ..
                })) => self.logging = Some(logger.log(log)),
                Some(Ok(response)) => {
                    return Some(response.kind.and_then(unwrap).ok_or_else(|| {
                        crate::bounded_unknown_status(
                            "connector response is not of this stream's protocol".to_string(),
                        )
                    }));
                }
            }
        }
    }

    /// Sink the logs which are already queued, and return the terminal error which
    /// follows them, if any. Fails if a log does. A ready response is discarded.
    ///
    /// It waits only on `logger`. Logs queued after it's called aren't read, so a
    /// connector which keeps logging can't hold it up.
    pub async fn finish_ready(
        &mut self,
        logger: &dyn LogSink,
    ) -> tonic::Result<Option<tonic::Status>> {
        for _ in 0..self.rx.len() {
            () = self.logged().await?;

            match self.rx.try_recv() {
                Ok(Err(status)) => return Ok(Some(status)),
                Ok(Ok(connector::Response {
                    kind: Some(connector::response::Kind::Log(log)),
                    ..
                })) => self.logging = Some(logger.log(log)),
                _ => return Ok(None),
            }
        }
        () = self.logged().await?;

        Ok(None)
    }

    /// Wait for the last received log to be sunk. Cancel-safe.
    async fn logged(&mut self) -> tonic::Result<()> {
        let Some(logging) = &mut self.logging else {
            return Ok(());
        };
        let result = logging.await;
        self.logging = None;
        result
    }
}

pub fn wrap_capture(request: capture::Request) -> connector::Request {
    connector::Request {
        start: None,
        kind: Some(connector::request::Kind::Capture(request)),
        ..Default::default()
    }
}
pub fn wrap_derive(request: derive::Request) -> connector::Request {
    connector::Request {
        start: None,
        kind: Some(connector::request::Kind::Derive(request)),
        ..Default::default()
    }
}
pub fn wrap_materialize(request: materialize::Request) -> connector::Request {
    connector::Request {
        start: None,
        kind: Some(connector::request::Kind::Materialize(request)),
        ..Default::default()
    }
}
pub fn unwrap_capture(response: connector::response::Kind) -> Option<capture::Response> {
    match response {
        connector::response::Kind::Capture(response) => Some(response),
        _ => None,
    }
}
pub fn unwrap_derive(response: connector::response::Kind) -> Option<derive::Response> {
    match response {
        connector::response::Kind::Derive(response) => Some(response),
        _ => None,
    }
}
pub fn unwrap_materialize(response: connector::response::Kind) -> Option<materialize::Response> {
    match response {
        connector::response::Kind::Materialize(response) => Some(response),
        _ => None,
    }
}

#[cfg(test)]
mod test {
    use proto_flow::{capture, connector, ops};
    use tokio::sync::mpsc;

    struct TestRouter {
        response_rx: std::sync::Mutex<Option<mpsc::Receiver<tonic::Result<connector::Response>>>>,
        _response_tx: Option<mpsc::Sender<tonic::Result<connector::Response>>>,
    }

    impl TestRouter {
        fn new(
            responses: impl IntoIterator<Item = tonic::Result<connector::Response>>,
            remain_open: bool,
        ) -> Self {
            let (response_tx, response_rx) = mpsc::channel(crate::CHANNEL_BUFFER);
            for response in responses {
                response_tx
                    .try_send(response)
                    .expect("test responses fit the channel");
            }
            Self {
                response_rx: std::sync::Mutex::new(Some(response_rx)),
                _response_tx: remain_open.then_some(response_tx),
            }
        }
    }

    impl super::super::Router for TestRouter {
        fn open(
            &self,
            _task_type: ops::TaskType,
            _task_name: &str,
            _request_rx: mpsc::Receiver<connector::Request>,
        ) -> mpsc::Receiver<tonic::Result<connector::Response>> {
            self.response_rx.lock().unwrap().take().unwrap()
        }
    }

    fn request() -> connector::Request {
        request_with(None)
    }

    fn request_with(execution: Option<proto_flow::flow::ConnectorExecution>) -> connector::Request {
        connector::Request {
            start: Some(connector::request::Start {
                execution: execution.map(Box::new),
                ..Default::default()
            }),
            kind: Some(connector::request::Kind::Capture(capture::Request {
                kind: Some(capture::request::Kind::Validate(Box::new(
                    capture::request::Validate {
                        name: "acmeCo/capture".to_string(),
                        ..Default::default()
                    },
                ))),
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    fn started() -> connector::Response {
        connector::Response {
            kind: Some(connector::response::Kind::Started(
                connector::response::Started {
                    spec: Some(connector::response::started::Spec::Capture(Box::new(
                        Default::default(),
                    ))),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
    }

    fn validated() -> connector::Response {
        connector::Response {
            kind: Some(connector::response::Kind::Capture(capture::Response {
                kind: Some(capture::response::Kind::Validated(Default::default())),
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn unary_sinks_logs_and_returns_started_and_response() {
        let router = TestRouter::new(
            [
                Ok(connector::Response {
                    kind: Some(connector::response::Kind::Log(Default::default())),
                    ..Default::default()
                }),
                Ok(started()),
                Ok(connector::Response {
                    kind: Some(connector::response::Kind::Log(Default::default())),
                    ..Default::default()
                }),
                Ok(validated()),
            ],
            false,
        );
        let logs = std::sync::atomic::AtomicUsize::new(0);
        let logger = |_log: &ops::Log| {
            _ = logs.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        };

        let (started, response) = super::unary(
            &router,
            &logger,
            request(),
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap();

        assert!(started.spec.is_some());
        assert!(matches!(response, connector::response::Kind::Capture(_)));
        assert_eq!(logs.load(std::sync::atomic::Ordering::Relaxed), 2);
    }

    /// Sink which waits for a permit per log, and fails once closed.
    struct GatedSink(std::sync::Arc<tokio::sync::Semaphore>);

    impl super::LogSink for GatedSink {
        fn log(&self, _log: ops::Log) -> futures::future::BoxFuture<'static, tonic::Result<()>> {
            let permits = self.0.clone();
            Box::pin(async move {
                match permits.acquire().await {
                    Ok(permit) => Ok(permit.forget()),
                    Err(_closed) => Err(tonic::Status::not_found("no journal")),
                }
            })
        }
    }

    #[tokio::test]
    async fn responses_wait_for_logs_and_survive_cancellation() {
        let log = || {
            Ok(connector::Response {
                kind: Some(connector::response::Kind::Log(Default::default())),
                ..Default::default()
            })
        };
        let (tx, rx) = mpsc::channel(8);
        for response in [log(), Ok(validated()), log(), Ok(validated())] {
            tx.try_send(response).unwrap();
        }
        let mut responses = super::Responses::new(rx);
        let permits = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let sink = GatedSink(permits.clone());

        // The response which follows a waiting log isn't read, and cancelling
        // the read loses neither.
        for _ in 0..2 {
            let next = responses.next(&sink, super::unwrap_capture);
            assert!(futures::FutureExt::now_or_never(next).is_none());
        }
        permits.add_permits(1);
        let next = responses.next(&sink, super::unwrap_capture).await;
        assert!(next.unwrap().is_ok());
        assert_eq!(permits.available_permits(), 0, "the log was sunk once");

        // A failure to log is returned in place of the response.
        permits.close();
        let next = responses.next(&sink, super::unwrap_capture).await;
        assert_eq!(next.unwrap().unwrap_err().code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    async fn ready_logs_are_sunk_ahead_of_a_ready_error() {
        let log = || {
            Ok(connector::Response {
                kind: Some(connector::response::Kind::Log(Default::default())),
                ..Default::default()
            })
        };
        let (tx, rx) = mpsc::channel(8);
        tx.try_send(log()).unwrap();
        tx.try_send(log()).unwrap();
        tx.try_send(Err(tonic::Status::unknown("connector failed")))
            .unwrap();
        let mut responses = super::Responses::new(rx);
        let permits = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let sink = GatedSink(permits.clone());

        let mut finish = Box::pin(responses.finish_ready(&sink));
        assert!(futures::poll!(&mut finish).is_pending());
        permits.add_permits(1);
        assert!(futures::poll!(&mut finish).is_pending());
        permits.add_permits(1);
        let error = finish.await.unwrap();
        assert_eq!(error.unwrap().message(), "connector failed");
        assert!(responses.finish_ready(&sink).await.unwrap().is_none());

        // A failure to log isn't mistaken for the connector's error.
        tx.try_send(log()).unwrap();
        permits.close();
        let failed = responses.finish_ready(&sink).await.unwrap_err();
        assert_eq!(failed.code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    async fn unary_preserves_a_protocol_error_when_drain_times_out() {
        let router = TestRouter::new([Ok(started()), Ok(validated()), Ok(validated())], true);

        let err = super::unary(
            &router,
            &|_: &ops::Log| {},
            request(),
            std::time::Duration::from_secs(1),
            std::time::Duration::from_millis(1),
        )
        .await
        .unwrap_err();

        assert!(err.to_string().contains("more than one unary response"));
    }

    #[tokio::test]
    async fn unary_timeouts_expose_elapsed_for_caller_context() {
        let router = TestRouter::new([], true);

        let err = super::unary(
            &router,
            &|_: &ops::Log| {},
            request(),
            std::time::Duration::from_millis(1),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap_err();

        assert!(
            err.to_string()
                .contains("timed out waiting for connector Started")
        );
        assert!(
            err.downcast_ref::<tokio::time::error::Elapsed>().is_some(),
            "callers add data-plane context only to timeout errors"
        );
    }

    #[tokio::test]
    async fn start_returns_an_execution_refusal() {
        let router = TestRouter::new(
            [Err(super::refuse_execution(
                tonic::Status::failed_precondition(
                    "this data plane does not support VMM execution",
                ),
            ))],
            false,
        );
        let vmm = proto_flow::flow::ConnectorExecution {
            vmm: true,
            egress: Some(Default::default()),
        };

        let err = super::start(
            &router,
            &|_: &ops::Log| {},
            "acmeCo/capture",
            request_with(Some(vmm)),
        )
        .await
        .unwrap_err();

        let status = err.downcast_ref::<crate::StatusError>().unwrap();
        assert!(super::is_execution_refused(status));
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            status.message(),
            "this data plane does not support VMM execution"
        );
    }
}
