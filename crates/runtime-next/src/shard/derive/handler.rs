use super::startup;
use crate::proto;
use anyhow::Context;
use futures::StreamExt;
use tokio::sync::mpsc;
use tracing::Instrument;

pub(crate) async fn serve<R, P: crate::PublisherFactory, L: crate::LoggerFactory>(
    service: crate::shard::Service<P, L>,
    controller_rx: R,
    controller_tx: mpsc::UnboundedSender<tonic::Result<proto::Derive>>,
) -> anyhow::Result<()>
where
    R: futures::Stream<Item = tonic::Result<proto::Derive>> + Send + Unpin + 'static,
{
    // After a session reads the controller's EOF, the session loop reads
    // again. Unfused, `proto_grpc::chunk::join` panics on that read.
    let mut controller_rx = controller_rx.fuse();

    let verify = crate::verify("Derive", "SessionLoop", "controller");
    while let Some(result) = controller_rx.next().await {
        match verify.ok(result)? {
            proto::Derive {
                session_loop: Some(session_loop),
                ..
            } => {
                return serve_session_loop(
                    &service,
                    &mut controller_rx,
                    &controller_tx,
                    session_loop,
                )
                .await;
            }

            request => return Err(verify.fail_msg(request)),
        }
    }
    Ok(())
}

async fn serve_session_loop<R, P: crate::PublisherFactory, L: crate::LoggerFactory>(
    service: &crate::shard::Service<P, L>,
    controller_rx: &mut R,
    controller_tx: &mpsc::UnboundedSender<tonic::Result<proto::Derive>>,
    session_loop: proto::SessionLoop,
) -> anyhow::Result<()>
where
    R: futures::Stream<Item = tonic::Result<proto::Derive>> + Send + Unpin + 'static,
{
    let proto::SessionLoop {
        rocksdb_descriptor,
        initial_connector_state_json,
        report_final_state,
    } = session_loop;
    let mut db = crate::shard::RocksDB::open(rocksdb_descriptor).await?;

    if !initial_connector_state_json.is_empty() {
        db = db
            .put_connector_state_base(&initial_connector_state_json)
            .await
            .context("applying SessionLoop initial connector state")?;
    }

    // Producer identities selected once and held constant across every session
    // of the loop. Two distinct producers: `shard_producer` sequences this
    // shard's derived documents; `leader_producer` is forwarded by shard zero
    // in Task and sequences the leader's stats / ACK-intent Publisher.
    let shard_producer = crate::new_producer();
    let leader_producer = crate::new_producer();

    // The inferred document shape is held only in memory and accumulates
    // across every session of this Shard stream, until the collection is reset.
    let mut inferred_shape: Option<doc::Shape> = None;

    // This shard's disk, attached by the first session which needs it, and
    // held across every later session of the loop.
    let mut disk: Option<crate::shard::disk::Attached> = None;

    let verify = crate::verify("Derive", "Join", "controller");
    while let Some(result) = controller_rx.next().await {
        match verify.ok(result)? {
            proto::Derive {
                join: Some(join), ..
            } => {
                db = serve_session(
                    service,
                    controller_rx,
                    controller_tx,
                    db,
                    &mut disk,
                    join,
                    shard_producer,
                    leader_producer,
                    report_final_state,
                    &mut inferred_shape,
                )
                .await?;
            }

            // A Stop addressed to a session which has already returned here;
            // see the materialize session loop for how the controller comes to
            // send one, and why failing the stream over it strands the shard.
            proto::Derive { stop: Some(_), .. } => continue,

            request => return Err(verify.fail_msg(request)),
        };
    }

    if let Some(disk) = disk {
        () = disk.close().await?;
    }
    Ok(())
}

async fn serve_session<R, P: crate::PublisherFactory, L: crate::LoggerFactory>(
    service: &crate::shard::Service<P, L>,
    controller_rx: &mut R,
    controller_tx: &mpsc::UnboundedSender<tonic::Result<proto::Derive>>,
    db: crate::shard::RocksDB,
    disk: &mut Option<crate::shard::disk::Attached>,
    join: proto::Join,
    shard_producer: proto_gazette::uuid::Producer,
    leader_producer: proto_gazette::uuid::Producer,
    report_final_state: bool,
    inferred_shape: &mut Option<doc::Shape>,
) -> anyhow::Result<crate::shard::RocksDB>
where
    R: futures::Stream<Item = tonic::Result<proto::Derive>> + Send + Unpin + 'static,
{
    let handler = service.registry.register("shard.derive");
    let span = handler.span();
    serve_session_inner(
        service,
        controller_rx,
        controller_tx,
        db,
        disk,
        join,
        shard_producer,
        leader_producer,
        report_final_state,
        inferred_shape,
        handler,
    )
    .instrument(span)
    .await
}

async fn serve_session_inner<R, P: crate::PublisherFactory, L: crate::LoggerFactory>(
    service: &crate::shard::Service<P, L>,
    controller_rx: &mut R,
    controller_tx: &mpsc::UnboundedSender<tonic::Result<proto::Derive>>,
    db: crate::shard::RocksDB,
    disk: &mut Option<crate::shard::disk::Attached>,
    join: proto::Join,
    shard_producer: proto_gazette::uuid::Producer,
    leader_producer: proto_gazette::uuid::Producer,
    report_final_state: bool,
    inferred_shape: &mut Option<doc::Shape>,
    mut handler: service_kit::HandlerGuard,
) -> anyhow::Result<crate::shard::RocksDB>
where
    R: futures::Stream<Item = tonic::Result<proto::Derive>> + Send + Unpin + 'static,
{
    let proto::join::Shard {
        etcd_create_revision: _,
        id: shard_id,
        labeling,
        reactor: _,
    } = join
        .shards
        .get(join.shard_index as usize)
        .context("missing shard for shard index")?;

    let labeling = labeling.as_ref().context("missing shard labeling")?.clone();
    let log_level = labeling.log_level();
    let max_pinned_segments = crate::shard::max_pinned_segments(&labeling);
    let shard_id = shard_id.clone();
    let shard_index = join.shard_index;
    let shuffle_directory = join.shuffle_directory.clone();

    service.set_log_level(log_level);

    handler.set_label(&shard_id);
    handler.set_field("shard_index", shard_index);
    handler.set_field("etcd_mod_revision", join.etcd_mod_revision);
    handler.set_phase("joining");

    let logger = service.logger_factory.open(&service.task_name);
    let metrics = super::Metrics::new(&shard_id);

    service_kit::event!(
        tracing::Level::INFO,
        "leader",
        shard_index,
        leader_endpoint = join.leader_endpoint.clone(),
        "dialing leader and sending Join",
    );

    // A Stop before Joined abandons this Join. Retrying at the Join's own
    // revision lets the controller rebuild its Join at once.
    let join_revision = join.etcd_mod_revision;
    let (joined, leader_stream) = tokio::select! {
        biased;
        result = startup::dial_and_join(join, service.data_plane_signer.as_ref()) => result?,
        request = controller_rx.next() => {
            let verify = crate::verify("Derive", "Stop", "controller");
            match request.map(|result| verify.ok(result)).transpose()? {
                Some(proto::Derive { stop: Some(_), .. }) => {
                    service_kit::event!(tracing::Level::INFO, "leader", "controller abandoned Join");
                    (proto::Joined { max_etcd_revision: join_revision }, None)
                }
                None => {
                    handler.finish_ok();
                    return Ok(db);
                }
                Some(request) => return Err(verify.fail_msg(request)),
            }
        }
    };

    _ = controller_tx.send(Ok(proto::Derive {
        joined: Some(joined),
        ..Default::default()
    }));
    let Some((leader_tx, leader_rx)) = leader_stream else {
        service_kit::event!(
            tracing::Level::DEBUG,
            "leader",
            "controller must retry Join",
        );
        handler.set_phase("awaiting-retry");
        handler.finish_ok();
        return Ok(db);
    };

    handler.set_phase("starting");

    let startup::Startup {
        accumulator,
        codec,
        mut connector_rx,
        connector_tx,
        db,
        mut leader_rx,
        leader_tx,
        publisher,
        shuffle_reader,
        task,
    } = startup::run(
        controller_rx,
        controller_tx,
        db,
        disk,
        labeling,
        leader_producer,
        leader_rx,
        leader_tx,
        log_level,
        &logger,
        service,
        shard_id,
        shard_index,
        shard_producer,
        shuffle_directory,
    )
    .await?;

    handler.set_phase("running");

    // Restore the inferred shape accumulated by prior sessions, and stow the
    // session's final shape back when it ends.
    let shape = task.shape_by_generation(inferred_shape.take());

    let result = super::actor::Actor::new(
        codec,
        connector_tx,
        controller_tx.clone(),
        db,
        disk.take(),
        leader_tx,
        metrics,
        logger,
        publisher,
        std::sync::Arc::new(task),
        shape,
    )
    .serve(
        accumulator,
        &mut connector_rx,
        controller_rx,
        &mut leader_rx,
        max_pinned_segments,
        shuffle_reader,
    )
    .await;

    let db = match result {
        Ok((db, shape, attached)) => {
            handler.finish_ok();
            *inferred_shape = Some(shape);
            *disk = attached;
            db
        }
        Err(err) => {
            handler.finish_err(&format!("{err:#}"));
            return Err(err);
        }
    };

    let (db, stopped) = crate::shard::stopped_message(db, report_final_state).await?;
    _ = controller_tx.send(Ok(proto::Derive {
        stopped: Some(stopped),
        ..Default::default()
    }));

    Ok(db)
}

#[cfg(test)]
mod test {
    use super::*;

    #[tokio::test]
    async fn stops_before_join_or_joined_leave_the_session_loop_serving() {
        let registry = service_kit::Registry::new();
        let (_connector_svc, connector_router) = ::connector::Service::new_local(
            String::new(),
            None,
            registry.clone(),
            std::sync::Arc::new(flow_client_next::secret_resolver::NoOp),
        );
        let service = crate::shard::Service::new(
            std::sync::Arc::new(connector_router),
            None,
            "test/task".to_string(),
            crate::publish::RecordingPublisherFactory,
            crate::TracingLoggerFactory,
            registry,
            None,
            crate::shard::Disks::Persistent { uds_path: None },
        );

        let (controller_tx, controller_rx) = mpsc::unbounded_channel();
        let mut responses = service.spawn_derive(proto_grpc::chunk::join(
            tokio_stream::wrappers::UnboundedReceiverStream::new(controller_rx),
        ));

        controller_tx
            .send(Ok(proto::Derive {
                session_loop: Some(proto::SessionLoop {
                    rocksdb_descriptor: None,
                    ..Default::default()
                }),
                ..Default::default()
            }))
            .unwrap();
        let stop = proto::Derive {
            stop: Some(proto::Stop {}),
            ..Default::default()
        };
        controller_tx.send(Ok(stop.clone())).unwrap();

        // This listener accepts connections but never answers, so each Join
        // waits on it forever.
        let silent_leader = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let join = proto::Derive {
            join: Some(proto::Join {
                etcd_mod_revision: 42,
                shards: vec![proto::join::Shard {
                    id: "derive/test/task/0".to_string(),
                    labeling: Some(Default::default()),
                    ..Default::default()
                }],
                leader_endpoint: format!("http://{}", silent_leader.local_addr().unwrap()),
                ..Default::default()
            }),
            ..Default::default()
        };

        // The controller abandons a Join with Stop, and the session loop
        // serves the next Join. EOF during that Join ends the loop cleanly.
        controller_tx.send(Ok(join.clone())).unwrap();
        controller_tx.send(Ok(stop)).unwrap();
        controller_tx.send(Ok(join)).unwrap();
        std::mem::drop(controller_tx);

        let mut collected = Vec::new();
        while let Some(response) = responses.recv().await {
            collected.push(response.unwrap());
        }
        insta::assert_json_snapshot!(collected, @r#"
        [
          {
            "joined": {
              "maxEtcdRevision": "42"
            }
          }
        ]
        "#);
    }

    fn test_service()
    -> crate::shard::Service<crate::publish::RecordingPublisherFactory, crate::TracingLoggerFactory>
    {
        let registry = service_kit::Registry::new();
        let (_connector_svc, connector_router) = ::connector::Service::new_local(
            String::new(),
            None,
            registry.clone(),
            std::sync::Arc::new(flow_client_next::secret_resolver::NoOp),
        );
        crate::shard::Service::new(
            std::sync::Arc::new(connector_router),
            None,
            "test/task".to_string(),
            crate::publish::RecordingPublisherFactory,
            crate::TracingLoggerFactory,
            registry,
            None,
            crate::shard::Disks::Persistent { uds_path: None },
        )
    }

    fn session_loop() -> proto::Derive {
        proto::Derive {
            session_loop: Some(proto::SessionLoop {
                rocksdb_descriptor: None,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn join(leader_endpoint: String) -> proto::Derive {
        proto::Derive {
            join: Some(proto::Join {
                etcd_mod_revision: 42,
                shards: vec![proto::join::Shard {
                    id: "derive/test/task/0".to_string(),
                    labeling: Some(Default::default()),
                    ..Default::default()
                }],
                leader_endpoint,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn stop() -> proto::Derive {
        proto::Derive {
            stop: Some(proto::Stop {}),
            ..Default::default()
        }
    }

    // The Stop becomes ready in the same poll as the leader's consensus
    // Joined. `fixtures::gated` withholds it until the leader has written
    // Joined and does not wake the session, so the session first sees the
    // Stop in the poll that the leader stream wakes.
    #[tokio::test]
    async fn stop_ready_with_consensus_joined() {
        let service = test_service();
        let (leader_endpoint, joined_written) =
            crate::shard::fixtures::serve_consensus_leader().await;

        let (controller_tx, tail) = mpsc::unbounded_channel();
        controller_tx.send(Ok(stop())).unwrap();

        let mut responses =
            service.spawn_derive(proto_grpc::chunk::join(crate::shard::fixtures::gated(
                vec![session_loop(), join(leader_endpoint)],
                tail,
                joined_written,
            )));

        let mut collected = vec![responses.recv().await.unwrap()];
        std::mem::drop(controller_tx);
        while let Some(response) = responses.recv().await {
            collected.push(response);
        }
        insta::assert_json_snapshot!(crate::shard::fixtures::snapshot(collected), @r#"
        [
          {
            "Ok": {
              "joined": {}
            }
          },
          {
            "Err": "Derive protocol error (expected Task) from controller: {\"stop\":{}}"
          }
        ]
        "#);
    }

    // The Stop arrives after the session has forwarded a consensus Joined.
    #[tokio::test]
    async fn stop_after_forwarded_consensus_joined() {
        let service = test_service();
        let (leader_endpoint, _joined_written) =
            crate::shard::fixtures::serve_consensus_leader().await;

        let (controller_tx, controller_rx) = mpsc::unbounded_channel();
        let mut responses = service.spawn_derive(proto_grpc::chunk::join(
            tokio_stream::wrappers::UnboundedReceiverStream::new(controller_rx),
        ));
        controller_tx.send(Ok(session_loop())).unwrap();
        controller_tx.send(Ok(join(leader_endpoint))).unwrap();

        let mut collected = vec![responses.recv().await.unwrap()];
        controller_tx.send(Ok(stop())).unwrap();
        std::mem::drop(controller_tx);
        while let Some(response) = responses.recv().await {
            collected.push(response);
        }
        insta::assert_json_snapshot!(crate::shard::fixtures::snapshot(collected), @r#"
        [
          {
            "Ok": {
              "joined": {}
            }
          },
          {
            "Err": "Derive protocol error (expected Task) from controller: {\"stop\":{}}"
          }
        ]
        "#);
    }
}
