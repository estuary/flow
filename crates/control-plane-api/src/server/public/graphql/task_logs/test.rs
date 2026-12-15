use crate::test_server;
use futures::{StreamExt, TryStreamExt};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::io::AsyncBufReadExt;

const ALICE: uuid::Uuid = uuid::Uuid::from_bytes([0x11; 16]);
const TASK: &str = "aliceCo/in/capture-foo";
const JOURNAL: &str =
    "ops/tasks/public/one/logs/gen1234/kind=capture/name=aliceCo%2Fin%2Fcapture-foo/pivot=00";
const READ: &str = r#"
subscription ReadTaskLogs($input: TaskLogsInput!) {
  taskLogs(input: $input) {
    cursor followCursor stoppedBy skippedRecords
    rows { position ts level message fields matchPath matchExcerpt truncated }
  }
}"#;

fn post(server: &test_server::TestServer, token: &str, input: Value) -> reqwest::RequestBuilder {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap()
        .post(server.base_url().join("/api/graphql/stream").unwrap())
        .bearer_auth(token)
        .header("accept", "text/event-stream")
        .json(&json!({"query": READ, "variables": {"input":input}}))
}

async fn mode(server: &test_server::TestServer, token: &str) -> Value {
    let response: Value = server.graphql(&json!({
        "query": "query($task:String!) { taskLogMode(task:$task) }","variables": {"task":TASK}
    }),Some(token)).await;
    response["data"]["taskLogMode"].clone()
}

fn events(request: reqwest::RequestBuilder) -> futures::stream::BoxStream<'static, Value> {
    async_stream::stream! {
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["content-type"], "text/event-stream");
        assert_eq!(response.headers()["cache-control"], "no-store, no-transform");

        let bytes = response.bytes_stream().map_err(std::io::Error::other);
        let mut lines = tokio_util::io::StreamReader::new(bytes).lines();
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.is_empty() || line.starts_with(':') { continue; }
            if line == "event: complete" { return; }
            assert_eq!(line, "event: next");
            let data = lines.next_line().await.unwrap().unwrap();
            assert_eq!(lines.next_line().await.unwrap().as_deref(), Some(""));
            yield serde_json::from_str(data.strip_prefix("data: ").unwrap()).unwrap();
        }
        panic!("missing complete event");
    }
    .boxed()
}

async fn read(request: reqwest::RequestBuilder) -> Vec<Value> {
    events(request).collect().await
}

fn error_code(frame: &Value) -> &Value {
    &frame["errors"][0]["extensions"]["code"]
}

#[test]
fn resume_keeps_history_fixed_and_tracks_the_live_head() {
    use super::TaskLogRead::{Follow, History};
    let saved = task_logs::Cursor {
        floor: 0,
        head: 42,
        next: 45,
        skipped: 0,
    };
    assert!(matches!(
        super::resume_at(saved, Follow, 44),
        Err(super::Failure::Unavailable)
    ));
    let live = super::resume_at(saved, Follow, 50).unwrap();
    assert_eq!((live.next, live.head), (45, 50));
    let history = task_logs::Cursor { next: 39, ..saved };
    assert!(matches!(
        super::resume_at(history, History, 41),
        Err(super::Failure::Unavailable)
    ));
    assert_eq!(super::resume_at(history, History, 50).unwrap().head, 42);
}

#[sqlx::test(
    migrations = "../../supabase/migrations",
    fixtures(path = "../../../../fixtures", scripts("data_planes", "alice"))
)]
async fn stream_authorization(pool: sqlx::PgPool) {
    let server = test_server::TestServer::start(
        pool.clone(),
        test_server::snapshot(pool.clone(), true).await,
    )
    .await;
    let token = server.make_access_token(ALICE, None);
    let input = json!({"task":TASK});
    sqlx::query("INSERT INTO tenants (tenant) VALUES ('aliceCo/')")
        .execute(&pool)
        .await
        .unwrap();

    // The initial synthetic snapshot is empty, so authorization must
    // refresh via a real 307, prior to the first SSE frame.
    let initial = server.app.snapshot.token();
    let response = post(&server, &token, input.clone()).send().await.unwrap();
    assert_eq!(response.status(), 307);
    assert!(
        response.headers()["location"]
            .to_str()
            .unwrap()
            .starts_with("/api/graphql/stream?started=")
    );
    tokio::time::timeout(Duration::from_secs(3), initial.expired())
        .await
        .unwrap();

    // The global switch is off. Even a hand-written subscription cannot
    // connect to the (deliberately unreachable) plane.
    assert_eq!(mode(&server, &token).await, "DIRECT");
    let denied = read(post(&server, &token, input.clone())).await;
    assert_eq!(error_code(&denied[0]), "FORBIDDEN");

    for restricted in [
        server.make_restricted_access_token(ALICE, None, Some(vec![]), None),
        server.make_restricted_access_token(ALICE, None, None, Some(vec!["aliceCo/out/".into()])),
        server.make_access_token(uuid::Uuid::from_bytes([0x22; 16]), None),
    ] {
        assert!(mode(&server, &restricted).await.is_null());
        let denied = read(post(&server, &restricted, input.clone())).await;
        let extensions = &denied[0]["errors"][0]["extensions"];
        assert_eq!(extensions["code"], "FORBIDDEN");
        assert!(
            extensions["requiredBundleOptions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v == "Viewer")
        );
    }

    let ordinary = reqwest::Client::new()
        .post(server.base_url().join("/api/graphql").unwrap())
        .bearer_auth(&token)
        .json(&json!({"query":READ,"variables":{"input":input}}))
        .send()
        .await
        .unwrap();
    assert_eq!(ordinary.status(), 400);
    for query in [
        "{ taskLogMode(task: \"acmeCo/c\") }",
        "mutation { foo }",
        "subscription { ping }",
        "subscription A { taskLogs { stoppedBy } } subscription B { taskLogs { cursor } }",
        "subscription { taskLogs { stoppedBy } taskLogs { cursor } }",
        "subscription { taskLogs { rows { one:fields } } }",
        "subscription { taskLogs { rows { fields fields } } }",
        "subscription { taskLogs { rows { ...F } } } fragment F on TaskLogRecord { fields }",
    ] {
        let wrong = post(&server, &token, input.clone())
            .json(&json!({ "query": query }))
            .send()
            .await
            .unwrap();
        assert_eq!(wrong.status(), 400, "{query}");
    }
    let invalid = read(post(
        &server,
        &token,
        json!({"task": TASK,"filter":{"levels":["sensitive-test-value"]}}),
    ))
    .await;
    assert_eq!(error_code(&invalid[0]), "INVALID_INPUT");
    assert!(!invalid[0].to_string().contains("sensitive-test-value"));
}

#[sqlx::test(migrations = "../../supabase/migrations")]
async fn stream_allows_a_full_snapshot_refresh(pool: sqlx::PgPool) {
    // Fetch follows redirects immediately. When a task is published just
    // after a snapshot, the second request can spend the entire refresh
    // interval in Envelope::authorization_outcome before getting another 307.
    let (pending, replace) = tokens::manual();
    let mut initial = crate::Snapshot::empty();
    initial.taken = tokens::now();
    let revoked = initial.revoke.clone();
    _ = replace(Ok(initial));
    let server = test_server::TestServer::start(pool, pending.ready_owned().await).await;
    let token = server.make_access_token(ALICE, None);
    let started = tokens::now();
    let mut response = std::pin::pin!(
        post(&server, &token, json!({"task": TASK}))
            .query(&[
                ("started", started),
                (
                    "retryAfter",
                    started + crate::Snapshot::MIN_REFRESH_INTERVAL
                ),
            ])
            .timeout(Duration::from_secs(60))
            .send()
    );
    tokio::select! {
        _ = revoked.cancelled() => (),
        _ = &mut response => panic!("expected the server to wait for a fresh snapshot"),
    }
    tokio::time::pause();
    let interval = crate::Snapshot::MIN_REFRESH_INTERVAL.to_std().unwrap();
    assert!(tokio::time::timeout(interval, &mut response).await.is_err());
    tokio::time::resume();
    _ = replace(Ok(crate::Snapshot::empty()));
    let response = response.await.unwrap();
    assert_eq!(response.status(), 307);
    assert!(
        !response.headers()["location"]
            .to_str()
            .unwrap()
            .contains("retryAfter=")
    );
}

#[sqlx::test(
    migrations = "../../supabase/migrations",
    fixtures(path = "../../../../fixtures", scripts("data_planes", "alice"))
)]
async fn http_history_follow_and_revocation(pool: sqlx::PgPool) {
    let plane = e2e_support::DataPlane::start(e2e_support::DataPlaneArgs { broker_count: 1 })
        .await
        .unwrap();
    plane.create_json_lines(JOURNAL, None).await.unwrap();
    let records = r#"{"ts":"2026-12-01T00:00:00Z","level":"error","fields":{"details":["caf\u00e9"],"id":9007199254740993}}
{"ts":"2026-12-01T00:00:00Z","level":"info","message":"no"}
{"ts":"2026-12-01T00:00:00Z","level":"warn","message":"café"}
{"message":"missing timestamp and level"}
"#;
    let head = plane.append(JOURNAL, 0, records).await.unwrap();
    let mut data = crate::snapshot::try_fetch(&pool, &mut Default::default())
        .await
        .unwrap();
    let dp = data
        .data_planes
        .iter_mut()
        .find(|dp| dp.broker_address == "broker.dp.one")
        .unwrap();
    *dp = serde_json::from_value(json!({
        "control_id":dp.control_id, "data_plane_name":dp.data_plane_name, "data_plane_fqdn":dp.data_plane_fqdn,
        "ops_logs_name":dp.ops_logs_name, "ops_stats_name":dp.ops_stats_name,
        "closed":false, "broker_address":plane.gazette.brokers[0].endpoint, "reactor_address":"unused",
        "hmac_keys":[plane.gazette.auth_keys]
    })).unwrap();
    let collaborator = uuid::Uuid::from_bytes([0x22; 16]);
    data.user_grants.push(crate::snapshot::UserGrantRow {
        user_id: collaborator,
        object_role: models::Prefix::new("aliceCo/in/"),
        legacy_tier: models::authz::LegacyTier::Read,
        bundles: vec![],
    });
    let snapshot = crate::Snapshot::new(tokens::now() + chrono::TimeDelta::hours(1), data);
    let server = test_server::TestServer::start_with(
        pool.clone(),
        tokens::fixed(Ok(snapshot)).ready_owned().await,
        test_server::Options {
            filtered_task_logs: true,
            ..Default::default()
        },
    )
    .await;
    let token = server.make_access_token(ALICE, None);
    let other = server.make_access_token(collaborator, None);
    assert_eq!(mode(&server, &token).await, "DIRECT");
    sqlx::query("INSERT INTO tenants (tenant) VALUES ('aliceCo/')")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(mode(&server, &token).await, "FILTERED");
    assert_eq!(mode(&server, &other).await, "FILTERED");

    let mut input = json!({"task":TASK,"limit":1,"filter":{"text":"CAFÉ"}});
    let page = read(post(&server, &token, input.clone())).await;
    assert_eq!(page.len(), 3, "{page:?}");
    let batch = |i: usize| &page[i]["data"]["taskLogs"];
    assert_eq!(batch(0)["rows"], json!([]));
    assert!(batch(0)["cursor"].is_string() && batch(0)["stoppedBy"].is_null());
    let live = batch(0)["followCursor"].clone();
    assert!(live.is_string());
    assert_eq!(batch(1)["rows"][0]["level"], "WARN");
    assert!(batch(1)["cursor"].is_string() && batch(1)["followCursor"].is_null());
    assert_eq!(batch(2)["stoppedBy"], "LIMIT");
    assert_eq!(batch(2)["skippedRecords"], "1");
    input["cursor"] = batch(2)["cursor"].clone();
    let next = read(post(&server, &token, input.clone())).await;
    let row = &next[1]["data"]["taskLogs"]["rows"][0];
    assert_eq!(row["position"], "0");
    assert_eq!(row["matchPath"], "/fields/details/0");
    assert_eq!(row["fields"]["details"][0], "café");
    assert_eq!(row["fields"]["id"], 9_007_199_254_740_993_u64);
    assert!(next[0]["data"]["taskLogs"]["followCursor"].is_null());
    let end = &next.last().unwrap()["data"]["taskLogs"];
    assert_eq!(end["stoppedBy"], "EXHAUSTED");
    assert_eq!(end["skippedRecords"], "1");
    assert!(end["cursor"].is_null());

    let mut changed = input.clone();
    changed["filter"]["text"] = json!("different");
    for (who, bad) in [
        (&other, input.clone()),
        (&token, changed),
        (
            &token,
            json!({"task":TASK,"filter":{"text":"CAFÉ"},"cursor":live}),
        ),
    ] {
        let denied = read(post(&server, who, bad)).await;
        assert_eq!(error_code(&denied[0]), "INVALID_CURSOR");
    }
    let follow = json!({"task":TASK,"read":"FOLLOW","filter":{"text":"CAFÉ"},"cursor":live});
    // An append between the two reads must survive the handoff to follow.
    let append = r#"{"ts":"2026-12-01T00:00:01Z","level":"warn","message":"café"}
"#;
    plane.append(JOURNAL, head, append).await.unwrap();
    let connect = || events(post(&server, &token, follow.clone()));
    let mut active = connect();
    assert!(active.next().await.unwrap()["data"]["taskLogs"]["cursor"].is_string());
    let result = active.next().await.unwrap();
    assert_eq!(
        result["data"]["taskLogs"]["rows"][0]["position"],
        head.to_string()
    );
    assert_eq!(error_code(&connect().next().await.unwrap()), "RATE_LIMITED");
    drop(active);
    let active = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let mut stream = connect();
            if stream.next().await.unwrap()["data"]["taskLogs"]["cursor"].is_string() {
                break stream;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    sqlx::query("UPDATE tenants SET sensitive=TRUE WHERE tenant='aliceCo/'")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(mode(&server, &other).await, "DIRECT");
    let denied = read(post(&server, &other, input)).await;
    assert_eq!(error_code(&denied[0]), "FORBIDDEN");
    let rest = tokio::time::timeout(Duration::from_secs(9), active.collect::<Vec<_>>())
        .await
        .unwrap();
    assert_eq!(error_code(rest.last().unwrap()), "FORBIDDEN");
    plane.graceful_stop().await.unwrap();
}
