use futures::StreamExt;
use proto_gazette::{broker, uuid};
use std::io::Write;
use task_logs::{Filter, Limits, Read, Stop};

/// Compare journal offsets across pages. Timestamps and UUIDs may repeat.
async fn verify(
    client: &gazette::journal::Client,
    journal: &str,
    expected: &[i64],
    filter: Filter,
    limits: Limits,
) -> Vec<(Stop, usize)> {
    let mut history = Vec::new();
    for read in [Read::History, Read::Follow] {
        let mut cursor = task_logs::open(client, journal).await.unwrap();
        if read == Read::Follow {
            cursor.next = cursor.floor;
        }
        let mut actual = Vec::new();
        for page in 0..1000 {
            let before = cursor.next;
            let base = actual.len();
            let mut bytes = 0;
            let mut scan = std::pin::pin!(task_logs::scan(
                client.clone(),
                journal.into(),
                read,
                cursor,
                filter.clone(),
                limits,
            ));
            let mut terminal = None;
            while let Some(batch) = scan.next().await {
                let batch = batch.unwrap();
                assert!(terminal.is_none());
                terminal = batch.stop;
                assert!(batch.stats.work <= limits.work_bytes);
                assert_eq!(batch.stats.examined, before.abs_diff(batch.cursor.next));
                assert_eq!(batch.cursor.skipped, 0);
                bytes += batch
                    .rows
                    .iter()
                    .map(|r| serde_json::to_vec(r).unwrap().len())
                    .sum::<usize>();
                assert!(bytes <= limits.result_bytes);
                cursor = batch.cursor;
                let mut offsets: Vec<_> = batch.rows.iter().map(|r| r.position).collect();
                assert!(offsets.windows(2).all(|w| w[0] > w[1]));
                if read == Read::Follow {
                    offsets.reverse();
                }
                actual.extend(offsets);
            }
            let hits = actual.len() - base;
            assert!(hits <= limits.rows);
            if read == Read::History {
                history.push((terminal.unwrap(), hits));
            }
            match (read, terminal) {
                (Read::History, Some(Stop::Exhausted)) => break,
                (Read::Follow, Some(Stop::Limit | Stop::Bytes | Stop::Time))
                    if cursor.next == cursor.head =>
                {
                    break;
                }
                (_, Some(Stop::Limit | Stop::Bytes | Stop::Time)) => (),
                _ => panic!("{journal} {read:?} page {page}: {terminal:?} {cursor:?}"),
            }
            assert_ne!(before, cursor.next);
        }
        if read == Read::History {
            actual.reverse();
        }
        assert_eq!(actual, expected, "{journal} {read:?}");
    }
    history
}

fn offsets(lines: &mut [FixtureLine]) -> Vec<i64> {
    let mut next = 0;
    lines
        .iter_mut()
        .map(|l| {
            l.offset = next;
            next += l.content.len() as i64;
            l.offset
        })
        .collect()
}

#[tokio::test]
async fn journal_reads() {
    let plane = e2e_support::DataPlane::start(e2e_support::DataPlaneArgs { broker_count: 1 })
        .await
        .expect("local data plane");
    let client = &plane.journal_client;
    let limits = Limits {
        duration: std::time::Duration::from_millis(500),
        ..Default::default()
    };
    let all = |name: &str, read, cursor, limits| {
        task_logs::scan(
            client.clone(),
            name.into(),
            read,
            cursor,
            Filter::default(),
            limits,
        )
        .boxed()
    };
    let one = Limits { rows: 1, ..limits };
    let wait = Limits {
        duration: std::time::Duration::from_secs(5),
        ..limits
    };

    let small = "ops/tasks/public/test/logs/kind=capture/name=acmeCo%2Fsmall/pivot=00";
    let resumed = "acmeCo/logs/resumed";
    create_journal(&plane, small, &[]).await;
    plane.create_json_lines(resumed, Some(1000)).await.unwrap();
    let mut lines = fixture_lines(day(1), 12, chrono::TimeDelta::seconds(1));
    let expected = offsets(&mut lines);
    // The first spool after suspension starts at the expired journal's head.
    for (journal, floor) in [(small, 0), (resumed, 1000)] {
        let empty = task_logs::open(client, journal).await.unwrap();
        assert_eq!((empty.floor, empty.head), (floor, floor));
        let mut live = all(journal, Read::Follow, empty, wait);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), live.next())
                .await
                .is_err()
        );
        let head = plane.append(journal, 0, content(&lines)).await.unwrap();
        let arrived = live.next().await.unwrap().unwrap();
        let positions: Vec<_> = expected.iter().map(|p| p + floor).collect();
        assert!(
            arrived
                .rows
                .iter()
                .rev()
                .map(|r| r.position)
                .eq(positions.iter().copied())
        );
        let reopened = task_logs::open(client, journal).await.unwrap();
        assert_eq!((reopened.floor, reopened.head), (floor, head));
        for page in [
            Limits {
                result_bytes: 501,
                ..limits
            },
            Limits { rows: 2, ..limits },
        ] {
            verify(client, journal, &positions, Filter::default(), page).await;
        }
    }

    let journal = "ops/tasks/public/test/logs/kind=capture/name=acmeCo%2Fpersist/pivot=00";
    create_journal(&plane, journal, &[&lines[..6], &lines[6..]]).await;
    verify(
        client,
        journal,
        &expected,
        Filter {
            since: Some(day(1)),
            until: Some(day(1) + chrono::TimeDelta::seconds(12)),
            ..Default::default()
        },
        limits,
    )
    .await;
    verify(
        client,
        journal,
        &[expected[7]],
        Filter {
            // Row 0 has the wrong level and row 10 lands on the exclusive end.
            levels: vec![task_logs::Level::Info, task_logs::Level::Warn],
            since: Some(lines[0].ts),
            until: Some(lines[10].ts),
            text: Some("0".into()),
        },
        limits,
    )
    .await;

    // The broker resolves a read in a retention hole to the next fragment.
    // Committing that jump would silently lose the intervening bytes.
    let journal = "ops/tasks/public/test/logs/kind=capture/name=acmeCo%2Fhole/pivot=00";
    create_journal(&plane, journal, &[&lines[1..3], &lines[6..]]).await;
    let cursor = task_logs::open(client, journal).await.unwrap();
    assert_eq!(cursor.floor, expected[1]);
    let mut scan = all(journal, Read::History, cursor, limits);
    assert_eq!(scan.next().await.unwrap().unwrap().cursor.next, expected[6]);
    assert_eq!(scan.next().await.unwrap().unwrap().stop, Some(Stop::Gap));
    let tiny = Limits {
        work_bytes: 10,
        ..limits
    };
    let mut stalled = all(journal, Read::History, cursor, tiny);
    assert_eq!(
        stalled.next().await.unwrap().unwrap().stop,
        Some(Stop::Stalled)
    );

    // Gazette waits for a fresh missing fragment, just as it waits at the tail.
    let journal = "acmeCo/logs/recent-gap";
    let mut fresh = fixture_lines(chrono::Utc::now(), 3, chrono::TimeDelta::seconds(1));
    let positions = offsets(&mut fresh);
    create_journal(&plane, journal, &[&fresh[..1], &fresh[2..]]).await;
    let mut cursor = task_logs::open(client, journal).await.unwrap();
    for (next, stop) in [(cursor.head, Stop::Time), (positions[1], Stop::Stalled)] {
        cursor.next = next;
        let batch = all(journal, Read::Follow, cursor, limits)
            .next()
            .await
            .unwrap()
            .unwrap();
        assert_eq!((batch.cursor.next, batch.stop), (next, Some(stop)));
    }

    let journal = "ops/tasks/public/test/logs/kind=capture/name=acmeCo%2Fskew/pivot=00";
    let mut lines = fixture_lines(day(1), 2, chrono::TimeDelta::minutes(8));
    lines.reverse();
    let expected = offsets(&mut lines);
    create_journal(&plane, journal, &[]).await;
    plane.append(journal, 0, content(&lines)).await.unwrap();
    verify(
        client,
        journal,
        &expected[..1],
        Filter {
            since: Some(day(1) + chrono::TimeDelta::minutes(7)),
            ..Default::default()
        },
        limits,
    )
    .await;

    // The frozen head belongs to history, and the next append only to follow.
    let snapshot = task_logs::open(client, journal).await.unwrap();
    plane
        .append(journal, snapshot.head, content(&lines))
        .await
        .unwrap();
    let mut history = all(journal, Read::History, snapshot, limits);
    let result = history.next().await.unwrap().unwrap();
    assert_eq!(
        result.rows.iter().map(|r| r.position).collect::<Vec<_>>(),
        [expected[1], 0]
    );
    let mut follow = all(journal, Read::Follow, snapshot, one);
    let first = follow.next().await.unwrap().unwrap();
    assert_eq!(first.rows[0].position, snapshot.head);
    let mut resumed = all(journal, Read::Follow, first.cursor, one);
    assert_eq!(
        resumed.next().await.unwrap().unwrap().rows[0].position,
        snapshot.head + expected[1]
    );

    let journal = "ops/tasks/public/test/logs/kind=capture/name=acmeCo%2Flarge/pivot=00";
    let mut lines = fixture_lines(day(1), 40, chrono::TimeDelta::seconds(1));
    let padding = "x".repeat(500_000);
    for line in &mut lines {
        line.content = line
            .content
            .replace(r#""i":"#, &format!(r#""pad":"{padding}","i":"#));
    }
    let expected = offsets(&mut lines);
    create_journal(&plane, journal, &[&lines[..]]).await;
    verify(
        client,
        journal,
        &expected,
        Filter::default(),
        Limits {
            result_bytes: 16 << 20,
            duration: std::time::Duration::from_secs(2),
            ..limits
        },
    )
    .await;

    let journal = "ops/tasks/public/test/logs/kind=capture/name=acmeCo%2Fspool/pivot=00";
    let mut lines = fixture_lines(day(1), 6000, chrono::TimeDelta::seconds(1));
    let expected = offsets(&mut lines);
    create_journal(&plane, journal, &[]).await;
    plane.append(journal, 0, content(&lines)).await.unwrap();
    verify(
        client,
        journal,
        &expected,
        Filter::default(),
        Limits {
            rows: 500,
            ..limits
        },
    )
    .await;

    // Disconnect after the first results batch, before all the queued
    // matches have been sent, then resume from the committed frontier.
    for read in [Read::History, Read::Follow] {
        let mut cursor = task_logs::open(client, journal).await.unwrap();
        if read == Read::Follow {
            cursor.next = 0;
        }
        for batch in 0..2 {
            let mut stream = all(journal, read, cursor, limits);
            let page = stream.next().await.unwrap().unwrap();
            assert_eq!(page.rows.len(), 50);
            let first = if read == Read::History {
                expected.len() - (batch + 1) * 50
            } else {
                batch * 50
            };
            assert_eq!(
                page.rows
                    .iter()
                    .rev()
                    .map(|r| r.position)
                    .collect::<Vec<_>>(),
                expected[first..first + 50]
            );
            cursor = page.cursor;
        }
    }

    let sparse = Filter {
        text: Some("disk full on volume 0".into()),
        ..Default::default()
    };
    let pages = verify(
        client,
        journal,
        &[0],
        sparse,
        Limits {
            work_bytes: 1 << 20,
            ..limits
        },
    )
    .await;
    assert_eq!(pages, [(Stop::Bytes, 0), (Stop::Exhausted, 1)]);
    plane.graceful_stop().await.expect("stop");
}

// A metadata read can observe an append before a different replica has
// applied it. A sparse follower must stay attached through all those heads.
#[tokio::test]
async fn follow_replicated_appends() {
    let plane = e2e_support::DataPlane::start(e2e_support::DataPlaneArgs { broker_count: 3 })
        .await
        .expect("local data plane");
    let client = &plane.journal_client;
    let journal = "ops/tasks/public/test/logs/kind=capture/name=acmeCo%2Flive/pivot=00";
    create_journal(&plane, journal, &[]).await;
    let start = task_logs::open(client, journal).await.unwrap();
    let mut lines = fixture_lines(day(1), 513, chrono::TimeDelta::seconds(1));
    let expected = offsets(&mut lines)[512];
    let write = async {
        for chunk in lines.chunks(4) {
            plane
                .append(journal, chunk[0].offset, content(chunk))
                .await
                .unwrap();
        }
    };
    let read = async {
        let mut scan = std::pin::pin!(task_logs::scan(
            client.clone(),
            journal.into(),
            Read::Follow,
            start,
            Filter {
                text: Some("512".to_owned()),
                ..Default::default()
            },
            Limits {
                rows: 1,
                duration: std::time::Duration::from_secs(15),
                ..Default::default()
            },
        ));
        let mut hits = Vec::new();
        let mut terminal = None;
        while let Some(batch) = scan.next().await {
            let batch = batch.unwrap();
            hits.extend(batch.rows.iter().map(|row| row.position));
            terminal = batch.stop;
        }
        assert_eq!(terminal, Some(Stop::Limit));
        assert_eq!(hits, vec![expected]);
    };
    tokio::join!(write, read);
    plane.graceful_stop().await.unwrap();
}

struct FixtureLine {
    offset: i64,
    ts: chrono::DateTime<chrono::Utc>,
    content: String,
}

fn fixture_lines(
    begin: chrono::DateTime<chrono::Utc>,
    count: usize,
    step: chrono::TimeDelta,
) -> Vec<FixtureLine> {
    (0..count)
        .map(|i| {
            let ts = begin + step * i as i32;
            let (level, message) = match i {
                i if i % 17 == 0 => ("error", format!("disk full on volume {i}")),
                i if i % 7 == 0 => ("warn", "retrying request after 503".to_string()),
                _ => ("info", "transaction committed".to_string()),
            };
            let clock = uuid::Clock::from_unix(ts.timestamp() as u64, ts.timestamp_subsec_nanos());
            let uuid = uuid::build(uuid::Producer([1, 2, 3, 4, 5, 6]), clock, uuid::Flags::OUTSIDE_TXN);
            let ts_str = ts.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

            let content = format!(
                r#"{{"_meta":{{"uuid":"{uuid}"}},"shard":{{"kind":"capture","name":"acmeCo/orders","keyBegin":"00000000","rClockBegin":"00000000"}},"ts":"{ts_str}","level":"{level}","message":"{message}","fields":{{"i":{i}}}}}"#
            ) + "\n";

            FixtureLine { offset: 0, ts, content }
        })
        .collect()
}

/// Write `fragments` as persisted fragment files, each persisted a minute
/// after the day of its last line, and then create `journal` over them.
async fn create_journal(
    plane: &e2e_support::DataPlane,
    journal: &str,
    fragments: &[&[FixtureLine]],
) {
    let root = &plane.gazette.fragment_root;
    for fragment in fragments {
        let begin = fragment[0].offset;
        let last = fragment.last().unwrap();
        let end = last.offset + last.content.len() as i64;
        let dir = root.join(journal);
        std::fs::create_dir_all(&dir).unwrap();

        let path = dir.join(format!("{begin:016x}-{end:016x}-{:040x}.gz", end));
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        for line in fragment.iter() {
            gz.write_all(line.content.as_bytes()).unwrap();
        }
        std::fs::write(&path, gz.finish().unwrap()).unwrap();

        let persisted = last.ts.date_naive().succ_opt().unwrap();
        let persisted = persisted.and_hms_opt(0, 1, 0).unwrap().and_utc();
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        file.set_modified(persisted.into()).unwrap();
    }

    plane.create_json_lines(journal, None).await.unwrap();
    let client = &plane.journal_client;
    // Wait for the broker to list the fragment files.
    for _ in 0..300 {
        let listed = client
            .list_fragments(broker::FragmentsRequest {
                journal: journal.to_string(),
                ..Default::default()
            })
            .await;
        if matches!(&listed, Ok(resp) if resp.fragments.len() >= fragments.len()) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("broker didn't list the fragments of {journal}");
}

fn content(lines: &[FixtureLine]) -> String {
    lines.iter().map(|line| line.content.as_str()).collect()
}

fn day(n: u32) -> chrono::DateTime<chrono::Utc> {
    chrono::NaiveDate::from_ymd_opt(2026, 1, n)
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
}
