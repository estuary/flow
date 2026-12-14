use super::DekafTestEnv;
use super::raw_kafka::TestKafkaClient;

const PERIOD_FIXTURE: &str = include_str!("fixtures/task_name_auth.flow.yaml");

/// Regression test: task names containing periods must authenticate successfully.
#[tokio::test]
async fn test_auth_task_name_with_period() -> anyhow::Result<()> {
    super::init_tracing();

    let env = DekafTestEnv::setup("auth_period", PERIOD_FIXTURE).await?;
    let materialization = env.materialization_name().unwrap();

    assert!(
        materialization.contains('.'),
        "expected period in task name: {}",
        materialization
    );

    let token = env.dekaf_token()?;
    let info = env.connection_info().await?;
    let mut client = TestKafkaClient::connect(&info.broker, materialization, &token).await?;

    let metadata = client.metadata(&[]).await?;
    let mut topic_names: Vec<_> = metadata
        .topics
        .iter()
        .filter_map(|t| t.name.as_ref().map(|n| n.as_str()))
        .collect();
    topic_names.sort();
    insta::assert_debug_snapshot!(topic_names, @r###"
    [
        "test_topic",
    ]
    "###);

    Ok(())
}

const BASIC_FIXTURE: &str = include_str!("fixtures/basic.flow.yaml");

/// Every rejected login must fail identically, so that a client can't use the
/// error to learn which task names exist. This covers a wrong password, a name
/// that matches no task, and a task that isn't a materialization.
#[tokio::test]
async fn test_auth_failures_are_indistinguishable() -> anyhow::Result<()> {
    super::init_tracing();

    let env = DekafTestEnv::setup("auth_uniform", BASIC_FIXTURE).await?;
    let materialization = env.materialization_name().unwrap();
    let capture = env.capture_name().unwrap();
    let unknown = format!("{}/no-such-task", env.namespace);
    let info = env.connection_info().await?;

    let cases = [
        ("wrong password", materialization, "not-the-token"),
        ("unknown task", unknown.as_str(), "not-the-token"),
        ("not a materialization", capture, "not-the-token"),
    ];

    let http = reqwest::Client::new();
    let mut outcomes = Vec::new();

    for (case, username, password) in cases {
        let sasl = match TestKafkaClient::connect(&info.broker, username, password).await {
            Ok(_) => "authenticated".to_string(),
            // The broker's port depends on the local stack, so redact it.
            Err(err) => format!("{err:#}").replace(&info.broker, "[DEKAF_BROKER]"),
        };
        let registry = http
            .get(format!("{}/subjects", info.registry))
            .basic_auth(username, Some(password))
            .send()
            .await?;
        let registry = format!("{} {}", registry.status(), registry.text().await?);

        outcomes.push((case, sasl, registry));
    }

    insta::assert_debug_snapshot!(outcomes);

    Ok(())
}

const TWO_TASKS_FIXTURE: &str = include_str!("fixtures/two_tasks.flow.yaml");

/// Two collections with identical schemas get different schema IDs,
/// and each task can fetch only its own.
#[tokio::test]
async fn test_schema_ids_are_issued_per_collection() -> anyhow::Result<()> {
    super::init_tracing();

    let env = DekafTestEnv::setup("schema_ids", TWO_TASKS_FIXTURE).await?;
    let info = env.connection_info().await?;
    let http = reqwest::Client::new();

    // Dekaf can't serve a collection's schemas before its first document.
    env.inject_documents("data_a", vec![serde_json::json!({"id": "1", "value": "a"})])
        .await?;
    env.inject_documents("data_b", vec![serde_json::json!({"id": "1", "value": "b"})])
        .await?;

    let task_a = format!("{}/dekaf_a", env.namespace);
    let task_b = format!("{}/dekaf_b", env.namespace);
    let login_a = (task_a.as_str(), "test-token-a");
    let login_b = (task_b.as_str(), "test-token-b");

    let (key_id_a, key_a) = latest_schema(&http, &info.registry, login_a, "topic_a-key").await?;
    let (value_id_a, value_a) =
        latest_schema(&http, &info.registry, login_a, "topic_a-value").await?;
    let (key_id_b, key_b) = latest_schema(&http, &info.registry, login_b, "topic_b-key").await?;
    let (value_id_b, value_b) =
        latest_schema(&http, &info.registry, login_b, "topic_b-value").await?;

    assert_eq!(key_a, key_b, "identical collections have identical schemas");
    assert_eq!(
        value_a, value_b,
        "identical collections have identical schemas"
    );
    assert_ne!(key_id_a, key_id_b, "each collection has its own key ID");
    assert_ne!(
        value_id_a, value_id_b,
        "each collection has its own value ID"
    );

    for (login, id, schema) in [
        (login_a, key_id_a, &key_a),
        (login_a, value_id_a, &value_a),
        (login_b, key_id_b, &key_b),
        (login_b, value_id_b, &value_b),
    ] {
        let (status, body) =
            registry_get(&http, &info.registry, login, &format!("/schemas/ids/{id}")).await?;
        assert!(status.is_success(), "fetching schema {id}: {status} {body}");

        let body: SchemaBody = serde_json::from_str(&body)?;
        let fetched: serde_json::Value = serde_json::from_str(&body.schema)?;
        assert_eq!(&fetched, schema, "schema {id} is the one it was issued for");
    }

    let (status, body) = registry_get(
        &http,
        &info.registry,
        login_a,
        &format!("/schemas/ids/{key_id_b}"),
    )
    .await?;
    assert_eq!(status, reqwest::StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains("could not find schema"), "{body}");

    Ok(())
}

#[derive(serde::Deserialize)]
struct SchemaBody {
    // Missing from `/schemas/ids/{id}` responses.
    #[serde(default)]
    id: u32,
    schema: String,
}

async fn registry_get(
    http: &reqwest::Client,
    registry: &str,
    (task, token): (&str, &str),
    path: &str,
) -> anyhow::Result<(reqwest::StatusCode, String)> {
    let response = http
        .get(format!("{registry}{path}"))
        .basic_auth(task, Some(token))
        .send()
        .await?;

    Ok((response.status(), response.text().await?))
}

/// Retries, because Dekaf takes a few seconds to notice a new document.
async fn latest_schema(
    http: &reqwest::Client,
    registry: &str,
    login: (&str, &str),
    subject: &str,
) -> anyhow::Result<(u32, serde_json::Value)> {
    let path = format!("/subjects/{subject}/versions/latest");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);

    loop {
        let (status, body) = registry_get(http, registry, login, &path).await?;

        if status.is_success() {
            let body: SchemaBody = serde_json::from_str(&body)?;
            return Ok((body.id, serde_json::from_str(&body.schema)?));
        }
        anyhow::ensure!(
            std::time::Instant::now() < deadline,
            "{subject} is still unresolved: {status} {body}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
}
