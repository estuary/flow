//! The shard's client of the `connector.Connector` protocol.
//!
//! `Started` is consumed here, so callers see only their connector's protocol
//! messages and interleaved logs.

pub(crate) use ::connector::proto; // Re-export.
use tokio::sync::mpsc;

pub(crate) use proto_grpc::connector::{
    Responses, unwrap_capture, unwrap_derive, unwrap_materialize, wrap_capture, wrap_derive,
    wrap_materialize,
};

/// What the connector's `Started` told us, for the session which drives it.
pub(crate) struct Started {
    pub container: Option<crate::proto::Container>,
    pub codec: connector_init::Codec,
    pub token_restart_at: Option<std::time::SystemTime>,
}

/// Sinks a connector's logs into the task's [`Logger`](crate::Logger).
pub(crate) struct LogSink<'l, L>(pub &'l L);

impl<L: crate::Logger> proto_grpc::connector::LogSink for LogSink<'_, L> {
    fn log(&self, log: ops::Log) -> futures::future::BoxFuture<'static, tonic::Result<()>> {
        let logger = self.0.clone();
        Box::pin(async move { logger.log(log).await.map_err(proto_grpc::anyhow_to_status) })
    }
}

/// Route, open, and start a connector; returns once it's `Started`.
///
/// `task_name` is the caller's identity for the task; its type is that of
/// `initial`, taken through the same [`task_type`](proto_grpc::connector::task_type) the
/// serving side authorizes with. Together they route and authenticate.
///
/// A connector logs while it starts — an image pull can run for minutes — and
/// those logs stream ahead of `Started`, so they're sunk into `logger` here.
pub(crate) async fn start(
    connector_router: &dyn proto_grpc::connector::Router,
    logger: &impl crate::Logger,
    task_name: &str,
    start: proto::request::Start,
    initial: proto::request::Kind,
) -> anyhow::Result<(mpsc::Sender<proto::Request>, Responses, Started)> {
    let (connector_tx, connector_rx, started) = proto_grpc::connector::start(
        connector_router,
        &LogSink(logger),
        task_name,
        proto::Request {
            start: Some(start),
            kind: Some(initial),
            ..Default::default()
        },
    )
    .await?;
    let proto::response::Started {
        container,
        codec,
        token_restart_at,
        process,
        spec: _,
    } = started;

    if let Some(process) = &process {
        tracing::debug!(task_name, ?process, "connector started on a remote reactor");
    }

    let codec = match proto::response::started::Codec::try_from(codec) {
        Ok(proto::response::started::Codec::Proto) => connector_init::Codec::Proto,
        Ok(proto::response::started::Codec::Json) => connector_init::Codec::Json,
        _ => anyhow::bail!("connector Started has an invalid codec {codec}"),
    };

    Ok((
        connector_tx,
        Responses::new(connector_rx),
        Started {
            container,
            codec,
            token_restart_at: token_restart_at.map(proto_flow::from_timestamp),
        },
    ))
}

/// Read the next protocol response, sinking interleaved logs into `logger`.
/// Cancel-safe.
pub(crate) async fn next<R>(
    connector_rx: &mut Responses,
    logger: &impl crate::Logger,
    unwrap: fn(proto::response::Kind) -> Option<R>,
) -> Option<tonic::Result<R>> {
    connector_rx.next(&LogSink(logger), unwrap).await
}

/// Wait until a session's logs are written, before it reports a clean stop. That
/// includes connector logs which are queued but not yet read. The session is over,
/// so an error the connector may also have queued no longer matters.
///
/// The controller isn't read meanwhile, so give up if it hangs up.
pub(crate) async fn finish_logs<M>(
    connector_rx: &mut Responses,
    logger: &impl crate::Logger,
    controller_tx: &mpsc::UnboundedSender<tonic::Result<M>>,
) -> anyhow::Result<()> {
    let finish = async {
        let ready = connector_rx.finish_ready(&LogSink(logger)).await;
        _ = ready.map_err(proto_grpc::status_to_anyhow)?;
        logger.flush().await
    };
    tokio::select! {
        biased;
        result = finish => result,
        () = controller_tx.closed() => {
            anyhow::bail!("controller hung up while the task's logs were waiting to be written")
        }
    }
}

/// Replace a leader-stream failure with the connector's own terminal error,
/// if the connector has already failed and its error is immediately ready.
///
/// The leader fails a session when any of its shards does, and broadcasts that
/// failure to every shard — including the shard whose connector caused it. Both
/// errors are then ready at once, and while the `biased` select prefers the
/// connector arm, that only helps if the loop polls again: an error surfaced by
/// the leader arm in the meantime would report the leader's echo of this
/// shard's own failure, rather than the connector error which caused it.
///
/// A ready *response* is discarded rather than handled: the session is failing
/// either way, and the only question is which error describes why.
///
/// The connector's logs come first, and may wait. The controller isn't read
/// meanwhile, so keep the leader's error if it hangs up.
pub(crate) async fn prefer_error<M>(
    connector_rx: &mut Responses,
    logger: &impl crate::Logger,
    controller_tx: &mpsc::UnboundedSender<tonic::Result<M>>,
    source: &'static str,
    err: anyhow::Error,
) -> anyhow::Error {
    let sink = LogSink(logger);
    let ready = tokio::select! {
        biased;
        ready = connector_rx.finish_ready(&sink) => ready,
        () = controller_tx.closed() => return err,
    };
    match ready {
        Ok(Some(status)) | Err(status) => {
            crate::verify_connector(source, "connector response").fail_status(status)
        }
        Ok(None) => err,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn connector_error_wins_over_the_leaders_echo() {
        let leader_err = || anyhow::anyhow!("leader session failed: some peer shard failed");
        let (controller_tx, _controller_rx) =
            mpsc::unbounded_channel::<tonic::Result<crate::proto::Materialize>>();

        // A connector error which is already ready replaces the leader's error:
        // the leader is echoing this shard's own failure back at it.
        let (tx, rx) = mpsc::channel(1);
        tx.send(Err(tonic::Status::unknown(
            "commit failed: refusing to commit store table",
        )))
        .await
        .unwrap();
        let mut connector_rx = Responses::new(rx);

        let err = prefer_error(
            &mut connector_rx,
            &crate::TracingLogger,
            &controller_tx,
            "Materialize",
            leader_err(),
        )
        .await;
        assert_eq!(
            format!("{err:#}"),
            "commit failed: refusing to commit store table"
        );

        // A healthy connector leaves the leader's error in place, as does a
        // connector which has merely reached EOF.
        let (_tx, rx) = mpsc::channel::<tonic::Result<proto::Response>>(1);
        let mut connector_rx = Responses::new(rx);
        let err = prefer_error(
            &mut connector_rx,
            &crate::TracingLogger,
            &controller_tx,
            "Materialize",
            leader_err(),
        )
        .await;
        assert_eq!(
            format!("{err:#}"),
            "leader session failed: some peer shard failed"
        );

        let (tx, rx) = mpsc::channel::<tonic::Result<proto::Response>>(1);
        drop(tx);
        let mut connector_rx = Responses::new(rx);
        let err = prefer_error(
            &mut connector_rx,
            &crate::TracingLogger,
            &controller_tx,
            "Materialize",
            leader_err(),
        )
        .await;
        assert_eq!(
            format!("{err:#}"),
            "leader session failed: some peer shard failed"
        );
    }

    fn connector_log(message: &str) -> tonic::Result<proto::Response> {
        Ok(proto::Response {
            kind: Some(proto::response::Kind::Log(ops::Log {
                message: message.to_string(),
                ..Default::default()
            })),
            ..Default::default()
        })
    }

    #[tokio::test]
    async fn a_clean_stop_writes_the_logs_which_are_queued() {
        let (controller_tx, _controller_rx) = mpsc::unbounded_channel::<tonic::Result<()>>();
        let (tx, rx) = mpsc::channel(4);
        for message in ["one", "two", "three"] {
            tx.send(connector_log(message)).await.unwrap();
        }
        let mut connector_rx = Responses::new(rx);
        let logger = crate::logger::RecordingLogger::default();

        finish_logs(&mut connector_rx, &logger, &controller_tx)
            .await
            .unwrap();

        let logs = logger.logs.lock().unwrap();
        let messages: Vec<_> = logs.iter().map(|log| log.message.as_str()).collect();
        assert_eq!(messages, ["one", "two", "three"]);
    }

    /// Logger of a journal which never accepts an append.
    #[derive(Clone)]
    struct StalledLogger;

    impl crate::Logger for StalledLogger {
        async fn log(&self, _log: ops::Log) -> anyhow::Result<()> {
            std::future::pending().await
        }
        async fn flush(&self) -> anyhow::Result<()> {
            std::future::pending().await
        }
    }

    /// A shard waiting on a stalled logs journal must still end with its controller.
    #[tokio::test]
    async fn waiting_to_log_ends_when_the_controller_hangs_up() {
        let (controller_tx, controller_rx) = mpsc::unbounded_channel::<tonic::Result<()>>();
        let (tx, rx) = mpsc::channel(4);
        tx.send(connector_log("one")).await.unwrap();
        let mut connector_rx = Responses::new(rx);

        let mut finish = Box::pin(finish_logs(
            &mut connector_rx,
            &StalledLogger,
            &controller_tx,
        ));
        assert!(futures::poll!(&mut finish).is_pending());
        drop(finish);

        let mut prefer = Box::pin(prefer_error(
            &mut connector_rx,
            &StalledLogger,
            &controller_tx,
            "Materialize",
            anyhow::anyhow!("leader failed"),
        ));
        assert!(futures::poll!(&mut prefer).is_pending());

        drop(controller_rx);
        assert_eq!(prefer.await.to_string(), "leader failed");
        insta::assert_snapshot!(
            finish_logs(&mut connector_rx, &StalledLogger, &controller_tx)
                .await
                .unwrap_err(),
            @"controller hung up while the task's logs were waiting to be written"
        );
    }
}
