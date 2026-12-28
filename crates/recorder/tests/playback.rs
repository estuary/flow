//! Recordings of this crate, played back by the Go Player through a real broker.

use anyhow::Context;
use proto_gazette::{broker, recoverylog};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const LOG: &str = "recovery/acmeCo/task";
const FORKED_LOG: &str = "recovery/acmeCo/task-split";

struct Fixture {
    data_plane: e2e_support::DataPlane,
    dir: tempfile::TempDir,
    player: PathBuf,
}

/// Output of `tests/player`.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Exported {
    hints: Vec<u8>,
    links: BTreeMap<i64, Vec<String>>,
    next_seq_no: i64,
    next_checksum: u32,
    author: u32,
    fence: Vec<u8>,
    write_head: i64,
}

struct TakeOver {
    dir: PathBuf,
    /// Hints of Go's recorder, as it was exported.
    hints: recoverylog::FsmHints,
    recorder: Arc<recorder::Recorder>,
}

impl Fixture {
    async fn start() -> anyhow::Result<Self> {
        let dir = tempfile::tempdir()?;
        let player = dir.path().join("player");
        let output = async_process::output(
            async_process::Command::new("go")
                .args(["build", "-o"])
                .arg(&player)
                .arg("./tests/player")
                .current_dir(env!("CARGO_MANIFEST_DIR")),
        )
        .await?;
        anyhow::ensure!(
            output.status.success(),
            "building player: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let data_plane =
            e2e_support::DataPlane::start(e2e_support::DataPlaneArgs { broker_count: 1 }).await?;

        let changes = [LOG, FORKED_LOG]
            .map(|name| broker::apply_request::Change {
                upsert: Some(broker::JournalSpec {
                    name: name.to_string(),
                    replication: 1,
                    labels: Some(broker::LabelSet {
                        labels: vec![broker::Label {
                            name: "content-type".to_string(),
                            value: "application/x-gazette-recoverylog".to_string(),
                            prefix: false,
                        }],
                    }),
                    fragment: Some(broker::journal_spec::Fragment {
                        length: 1 << 26,
                        compression_codec: broker::CompressionCodec::None as i32,
                        stores: vec!["file:///".to_string()],
                        refresh_interval: Some(std::time::Duration::from_secs(60).into()),
                        ..Default::default()
                    }),
                    flags: 4, // O_RDWR.
                    ..Default::default()
                }),
                ..Default::default()
            })
            .to_vec();
        data_plane
            .journal_client
            .apply(broker::ApplyRequest { changes })
            .await
            .context("creating recovery logs")?;

        Ok(Self {
            data_plane,
            dir,
            player,
        })
    }

    /// Have Go play `hints` into the new directory `name` and take over the
    /// log, fencing any current Recorder. Then continue from Go's recorder.
    async fn take_over(
        &self,
        name: &str,
        log: &str,
        hints: &recoverylog::FsmHints,
    ) -> anyhow::Result<TakeOver> {
        let dir = self.dir.path().join(name);
        std::fs::create_dir(&dir)?;

        let gazette = &self.data_plane.gazette;
        let output = async_process::input_output(
            async_process::Command::new(&self.player)
                .arg(format!("--broker={}", gazette.brokers[0].endpoint))
                .arg(format!("--auth-keys={}", gazette.auth_keys))
                .arg(format!("--dir={}", dir.display()))
                .arg(format!("--log={log}")),
            &prost::Message::encode_to_vec(hints),
        )
        .await?;
        anyhow::ensure!(
            output.status.success(),
            "player failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let exported: Exported = serde_json::from_slice(&output.stdout)?;

        let hints: recoverylog::FsmHints = prost::Message::decode(exported.hints.as_slice())?;
        let recorder = recorder::Recorder::new(
            self.data_plane.journal_client.clone(),
            dir.clone(),
            prost::Message::decode(exported.fence.as_slice())?,
            recorder::State {
                hints: hints.clone(),
                links: exported.links,
                next_seq_no: exported.next_seq_no,
                next_checksum: exported.next_checksum,
                author: exported.author,
                write_head: exported.write_head,
            },
        )?;
        Ok(TakeOver {
            dir,
            hints,
            recorder: Arc::new(recorder),
        })
    }
}

fn empty_hints() -> recoverylog::FsmHints {
    recoverylog::FsmHints {
        log: LOG.to_string(),
        ..Default::default()
    }
}

/// Content of every file of `dir`, other than those RocksDB doesn't record.
fn files(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().into_string().unwrap(),
                std::fs::read(entry.path()).unwrap(),
            )
        })
        .filter(|(name, _)| name != "LOCK" && !name.starts_with("LOG"))
        .collect()
}

#[track_caller]
fn assert_same_files(expect: &BTreeMap<String, Vec<u8>>, actual: &BTreeMap<String, Vec<u8>>) {
    let names = |files: &BTreeMap<String, Vec<u8>>| files.keys().cloned().collect::<Vec<_>>();
    assert_eq!(names(expect), names(actual));
    for (name, content) in expect {
        assert!(content == &actual[name], "content of {name:?} differs");
    }
}

/// A xorshift generator, so that a failure reproduces.
struct Rng(u64);

impl Rng {
    fn next(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % bound as u64) as usize
    }
}

/// Apply random operations to the files of `dir`, and record each.
fn random_operations(rng: &mut Rng, dir: &Path, recorder: &recorder::Recorder) {
    use std::os::unix::fs::FileExt;

    let mut fnodes: BTreeMap<String, i64> = BTreeMap::new(); // Of files created here.
    let path = |name: &str| dir.join(name).into_os_string().into_string().unwrap();

    for _ in 0..200 {
        let names: Vec<String> = files(dir).into_keys().collect();
        let src = names[rng.next(names.len())].clone();
        let target = format!("file-{}", rng.next(40));

        match rng.next(10) {
            0..=2 => {
                // As RocksDB does, replace rather than truncate a linked file.
                _ = std::fs::remove_file(path(&target));
                std::fs::File::create(path(&target)).unwrap();
                fnodes.insert(target.clone(), recorder.create(&path(&target)).unwrap());
            }
            3..=6 => {
                let Some(fnode) = fnodes.get(&src) else {
                    continue;
                };
                let data = vec![rng.next(256) as u8; rng.next(3000)];
                let offset = rng.next(5000);
                std::fs::File::options()
                    .write(true)
                    .open(path(&src))
                    .unwrap()
                    .write_all_at(&data, offset as u64)
                    .unwrap();
                recorder.write(*fnode, offset as i64, &data).unwrap();
            }
            7 if names.len() > 3 => {
                std::fs::remove_file(path(&src)).unwrap();
                recorder.remove(&path(&src)).unwrap();
                fnodes.remove(&src);
            }
            8 if !names.contains(&target) => {
                std::fs::hard_link(path(&src), path(&target)).unwrap();
                recorder.link(&path(&src), &path(&target)).unwrap();
                if let Some(fnode) = fnodes.get(&src) {
                    fnodes.insert(target, *fnode);
                }
            }
            9 if src != target && !names.contains(&target) => {
                std::fs::rename(path(&src), path(&target)).unwrap();
                recorder.rename(&path(&src), &path(&target)).unwrap();
                if let Some(fnode) = fnodes.remove(&src) {
                    fnodes.insert(target, fnode);
                }
            }
            _ => (),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn random_operations_play_back() -> anyhow::Result<()> {
    let fixture = Fixture::start().await?;
    let mut rng = Rng(0x9E3779B97F4A7C15);
    let mut hints = empty_hints();

    for round in 0..8 {
        // Half way, the log is forked, as by a shard split.
        let log = if round < 4 { LOG } else { FORKED_LOG };
        let TakeOver {
            dir,
            hints: exported,
            recorder,
        } = fixture
            .take_over(&format!("round-{round}"), log, &hints)
            .await?;

        tokio::task::block_in_place(|| random_operations(&mut rng, &dir, &recorder));
        hints = recorder.hints().await?;

        // Play from the latest hints and also from those which were exported, as
        // after a crash before later ones were stored. Each playback replaces
        // the `from-go` file.
        let mut expect = files(&dir);
        expect.insert("from-go".to_string(), b"recorded by Go".to_vec());

        for (name, hints) in [("exported", &exported), ("latest", &hints)] {
            let TakeOver { dir: played, .. } = fixture
                .take_over(&format!("round-{round}-{name}"), log, hints)
                .await?;
            assert_same_files(&expect, &files(&played));
        }
    }
    fixture.data_plane.graceful_stop().await
}

fn open_db(dir: &Path, env: &rocksdb::Env) -> anyhow::Result<rocksdb::DB> {
    let mut options = rocksdb::Options::default();
    options.set_env(env);
    options.create_if_missing(true);
    // Small sizes, so that a test flushes, compacts and rolls its manifest.
    options.set_max_manifest_file_size(1 << 14);
    options.set_write_buffer_size(1 << 16);
    options.set_level_zero_file_num_compaction_trigger(2);
    options.set_max_background_jobs(4);
    Ok(rocksdb::DB::open(&options, dir)?)
}

fn put(db: &rocksdb::DB, key: &str, value: &[u8]) -> Result<(), rocksdb::Error> {
    let mut options = rocksdb::WriteOptions::new();
    options.set_sync(true);
    db.put_opt(key, value, &options)
}

#[tokio::test(flavor = "multi_thread")]
async fn rocksdb_plays_back() -> anyhow::Result<()> {
    let fixture = Fixture::start().await?;
    let mut hints = empty_hints();

    for round in 0..3u8 {
        let TakeOver {
            dir,
            hints: exported,
            recorder,
        } = fixture
            .take_over(&format!("round-{round}"), LOG, &hints)
            .await?;

        tokio::task::block_in_place(|| -> anyhow::Result<()> {
            let db = open_db(&dir, &recorder.new_env())?;
            if round != 0 {
                assert_eq!(db.get("round")?.unwrap(), [round - 1]);
            }
            for i in 0..1000 {
                put(&db, &format!("key-{:03}", i * 7 % 500), &[round; 400])?;
            }
            put(&db, "round", &[round])?;
            Ok(()) // Closes the database, after which its files don't change.
        })?;
        hints = recorder.hints().await?;
        let expect = files(&dir);
        assert!(expect.contains_key("IDENTITY"));

        for (name, hints) in [("exported", &exported), ("latest", &hints)] {
            let TakeOver { dir: played, .. } = fixture
                .take_over(&format!("round-{round}-{name}"), LOG, hints)
                .await?;
            assert_same_files(&expect, &files(&played));
        }
    }
    fixture.data_plane.graceful_stop().await
}

/// While threads of a database are writing, another process takes over its log.
/// Each thread then fails, and none hangs. Every write which was acknowledged
/// is recovered.
#[tokio::test(flavor = "multi_thread")]
async fn fenced_while_writing() -> anyhow::Result<()> {
    const WRITERS: usize = 8;

    let fixture = Fixture::start().await?;
    let TakeOver { dir, recorder, .. } = fixture.take_over("fenced", LOG, &empty_hints()).await?;
    let db = Arc::new(tokio::task::block_in_place(|| {
        open_db(&dir, &recorder.new_env())
    })?);

    let (progress_tx, mut progress_rx) = tokio::sync::mpsc::unbounded_channel();
    let writers: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let (db, progress_tx) = (db.clone(), progress_tx.clone());
            std::thread::spawn(move || {
                for i in 0u32.. {
                    if let Err(err) = put(&db, &format!("writer-{writer}"), &i.to_be_bytes()) {
                        return (i, err.to_string());
                    }
                    _ = progress_tx.send(());
                }
                unreachable!()
            })
        })
        .collect();

    // Hints are built as the files change.
    let mut hints = recorder.hints().await?;
    for _ in 0..5 {
        for _ in 0..200 {
            progress_rx.recv().await.unwrap();
        }
        hints = recorder.hints().await?;
    }
    let next = fixture.take_over("next", LOG, &hints).await?;

    let outcomes = tokio::task::spawn_blocking(move || {
        writers
            .into_iter()
            .map(|writer| writer.join().unwrap())
            .collect::<Vec<_>>()
    });
    let outcomes = tokio::time::timeout(std::time::Duration::from_secs(20), outcomes)
        .await
        .context("writers didn't stop")??;

    let err = recorder.hints().await.unwrap_err().to_string();
    insta::assert_snapshot!(err, @r#"recorder has faulted: appending to recovery log recovery/acmeCo/task: code: 'The operation was aborted', message: "journal recovery/acmeCo/task registers do not match""#);

    tokio::task::block_in_place(|| -> anyhow::Result<()> {
        drop(db);
        let db = open_db(&next.dir, &next.recorder.new_env())?;

        for (writer, (failed, err)) in outcomes.into_iter().enumerate() {
            let recovered = db.get(format!("writer-{writer}"))?.context("no value")?;
            let recovered = u32::from_be_bytes(recovered.try_into().unwrap());

            // The write which failed may also have been appended.
            assert!(
                recovered + 1 == failed || recovered == failed,
                "writer {writer} failed at {failed}, but {recovered} was recovered"
            );
            assert!(err.contains("registers do not match"), "{err}");
        }
        Ok(())
    })?;
    fixture.data_plane.graceful_stop().await
}
