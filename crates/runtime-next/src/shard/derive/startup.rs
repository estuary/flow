use super::Task;
use crate::proto;
use crate::shard::connector;
use anyhow::Context;
use futures::StreamExt;
use prost::Message;
use proto_flow::{derive, flow};
use tokio::sync::mpsc;

pub async fn dial_and_join(
    join: proto::Join,
    signer: Option<&proto_grpc::Signer>,
) -> anyhow::Result<(
    proto::Joined,
    Option<(
        mpsc::UnboundedSender<proto::Derive>,
        futures::stream::BoxStream<'static, tonic::Result<proto::Derive>>,
    )>,
)> {
    let leader_endpoint = join.leader_endpoint.clone();

    let channel = proto_grpc::dial_channel(&leader_endpoint).context("failed to dial leader")?;
    let shard_id = &join.shards[join.shard_index as usize].id;
    let metadata = crate::shard::leader_bearer(signer, shard_id)?;
    let mut leader_client =
        proto_grpc::runtime::leader_client::LeaderClient::with_interceptor(channel, metadata)
            .max_decoding_message_size(proto_grpc::MAX_MESSAGE_SIZE)
            .max_encoding_message_size(usize::MAX);

    // Unbounded: we never pump messages to the leader (strictly request / response).
    let (leader_tx, leader_rx) = mpsc::unbounded_channel();
    let mut leader_rx = proto_grpc::chunk::join(
        leader_client
            .derive(proto_grpc::chunk::split_requests(
                tokio_stream::wrappers::UnboundedReceiverStream::new(leader_rx),
            ))
            .await
            .context("opening leader Derive stream")?
            .into_inner(),
    );

    let verify = crate::verify("Derive", "Joined", "leader");

    _ = leader_tx.send(proto::Derive {
        join: Some(join),
        ..Default::default()
    });
    let joined = match verify.not_eof(leader_rx.next().await)? {
        proto::Derive {
            joined: Some(joined),
            ..
        } => joined,
        response => return Err(verify.fail_msg(response)),
    };

    if joined.max_etcd_revision != 0 {
        () = verify.eof(leader_rx.next().await)?;
        Ok((joined, None))
    } else {
        Ok((joined, Some((leader_tx, leader_rx))))
    }
}

pub(super) struct Startup<P: crate::Publisher> {
    pub accumulator: crate::Accumulator,
    pub codec: connector_init::Codec,
    pub connector_rx: mpsc::Receiver<tonic::Result<connector::proto::Response>>,
    pub connector_tx: mpsc::Sender<connector::proto::Request>,
    pub db: crate::shard::RocksDB,
    pub leader_rx: futures::stream::BoxStream<'static, tonic::Result<proto::Derive>>,
    pub leader_tx: mpsc::UnboundedSender<proto::Derive>,
    pub publisher: P,
    pub shuffle_reader: shuffle::log::Reader,
    pub task: Task,
}

pub(super) async fn run<R, P: crate::PublisherFactory, L: crate::LoggerFactory>(
    controller_rx: &mut R,
    controller_tx: &mpsc::UnboundedSender<tonic::Result<proto::Derive>>,
    db: crate::shard::RocksDB,
    disk: &mut Option<crate::shard::disk::Attached>,
    labeling: ops::proto::ShardLabeling,
    leader_producer: proto_gazette::uuid::Producer,
    mut leader_rx: futures::stream::BoxStream<'static, tonic::Result<proto::Derive>>,
    leader_tx: mpsc::UnboundedSender<proto::Derive>,
    log_level: ops::LogLevel,
    logger: &L::Logger,
    service: &crate::shard::Service<P, L>,
    shard_id: String,
    shard_index: u32,
    shard_producer: proto_gazette::uuid::Producer,
    shuffle_directory: String,
) -> anyhow::Result<Startup<P::Publisher>>
where
    R: futures::Stream<Item = tonic::Result<proto::Derive>> + Send + Unpin + 'static,
{
    // Receive L:Task from controller.
    let verify = crate::verify("Derive", "Task", "controller");
    let l_task = match verify.not_eof(controller_rx.next().await)? {
        proto::Derive {
            task: Some(task), ..
        } => task,
        other => return Err(verify.fail_msg(other)),
    };
    // Shard zero (only) forwards L:Task to the leader.
    if shard_index == 0 {
        _ = leader_tx.send(proto::Derive {
            task: Some(proto::Task {
                publisher_id: bytes::Bytes::copy_from_slice(leader_producer.as_bytes()),
                ..l_task.clone()
            }),
            ..Default::default()
        });
    }

    let proto::Task {
        max_transactions: _,
        spec: spec_bytes,
        sqlite_vfs_uri,
        publisher_id: _, // Consumed above; the leader, not this shard, uses it.
    } = l_task;

    let spec =
        flow::CollectionSpec::decode(spec_bytes.as_ref()).context("invalid Task derivation")?;
    let task = Task::new(&spec).context("building task definition")?;

    // The derived collection is the single additional publisher binding;
    // publisher binding zero is the fixed ops-stats journal.
    let publisher = service
        .publisher_factory
        .open(
            shard_id, // Shard ID is AuthZ subject.
            shard_producer,
            &labeling.stats_journal,
            &[&spec],
            &[0], // The derived collection is the shard's single binding.
        )
        .context("opening publisher")?;

    // Scan and send L:Recover state from RocksDB. Derivations have no max-keys
    // (connector state is a singleton), but the committed/hinted frontier is
    // per-transform, keyed by each transform's `state_key`.
    let (mut db, mut recover) = db
        .scan(task.binding_state_keys.iter())
        .await
        .context("scanning RocksDB")?;
    if shard_index == 0 {
        db = db.seed_connector_state(&mut recover).await?;
    }

    _ = leader_tx.send(proto::Derive {
        recover: Some(recover),
        ..Default::default()
    });

    // Read and apply L:Persist from the leader until L:Open. Derive has no
    // Apply phase: the leader opens connectors directly after Recover.
    let open = loop {
        let verify = crate::verify("Derive", "Persist or Open", "leader");
        match verify.not_eof(leader_rx.next().await)? {
            proto::Derive {
                persist: Some(persist),
                ..
            } => {
                db = db
                    .persist(&persist, &task.binding_state_keys)
                    .await
                    .context("Persist failed")?;

                _ = leader_tx.send(proto::Derive {
                    persisted: Some(proto::Persisted {
                        seq_no: persist.seq_no,
                    }),
                    ..Default::default()
                });
            }
            proto::Derive {
                open: Some(open), ..
            } => break open,

            other => return Err(verify.fail_msg(other)),
        }
    };

    // Start the connector and send C:Open.
    let proto::Open {
        connector_state_json,
        max_keys: _,
        range,
        spec: open_spec,
        version,
        disk_ack_intents,
    } = open;

    let disk_template = spec
        .derivation
        .as_ref()
        .and_then(|derivation| derivation.disk_journal_template.as_ref());
    let volume = service
        .disks
        .for_shard(&labeling, disk_template, &disk_ack_intents, disk)
        .await?;

    let open_spec = flow::CollectionSpec::decode(open_spec.as_ref())
        .context("invalid CollectionSpec in L:Open")?;
    let execution = open_spec
        .derivation
        .as_ref()
        .and_then(|d| d.execution.clone());

    let initial = derive::Request {
        kind: Some(derive::request::Kind::Open(Box::new(
            derive::request::Open {
                collection: Some(proto_flow::Arc::new(open_spec)),
                version,
                range,
                state_json: connector_state_json,
            },
        ))),
        ..Default::default()
    };

    // `sqlite_vfs_uri` threads this shard's recorded SQLite VFS to a
    // derive-sqlite connector; it's empty (and rejected) for every other type.
    let (
        connector_tx,
        mut connector_rx,
        connector::Started {
            container, codec, ..
        },
    ) = connector::start(
        &*service.connector_router,
        logger,
        &labeling.task_name,
        connector::proto::request::Start {
            log_level: log_level as i32,
            sqlite_vfs_uri,
            volume,
            execution,
        },
        connector::proto::request::Kind::Derive(initial),
    )
    .await?;

    let verify = crate::verify_connector("Derive", "Opened");
    let next = connector::next(&mut connector_rx, logger, connector::unwrap_derive);
    let opened = match verify.not_eof(next.await)? {
        derive::Response {
            kind: Some(derive::response::Kind::Opened(opened)),
            ..
        } => opened,
        other => return Err(verify.fail_msg(other)),
    };
    let derive::response::Opened { runtime_checkpoint } = opened;

    // Tell the leader (checkpoint, no container) and controller (container, no checkpoint).
    _ = leader_tx.send(proto::Derive {
        opened: Some(proto::derive::Opened {
            container: None,
            connector_checkpoint: runtime_checkpoint,
        }),
        ..Default::default()
    });
    _ = controller_tx.send(Ok(proto::Derive {
        opened: Some(proto::derive::Opened {
            container,
            connector_checkpoint: None,
        }),
        ..Default::default()
    }));

    let shuffle_reader =
        shuffle::log::Reader::new(std::path::Path::new(&shuffle_directory), shard_index);

    let accumulator =
        crate::Accumulator::new(task.combine_spec()?).context("building derive output combiner")?;

    Ok(Startup {
        accumulator,
        codec,
        connector_rx,
        connector_tx,
        db,
        leader_rx,
        leader_tx,
        publisher,
        shuffle_reader,
        task,
    })
}
