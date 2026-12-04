//! Local CLI behavior for sandboxed and ordinary tasks in the same catalog.

use serde_json::json;
use std::path::Path;

const PLATFORM: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../connector-vmm-tests/fixtures/platform"
);
const REPO: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
/// An access token, unsigned, which expires in 2100.
const TOKEN: &str = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJleHAiOjQxMDI0NDQ4MDB9.c2lnbmF0dXJl";
const NOTICE: &str = "Local connectors run without VMM isolation or task egress filtering.";

/// Invalid VMM settings catch any dependency on reactor configuration.
fn flowctl(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> (bool, String, String) {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_flowctl"))
        .args(args)
        .env("XDG_CONFIG_HOME", dir.join("config"))
        .env("FLOWCTL_PROFILE", dir.file_name().unwrap())
        .env("CONNECTOR_VMM_STATE_DIR", "relative/state")
        .env("CONNECTOR_VMM_DISK_MIB", "invalid")
        .env("CONNECTOR_VMM_MEMORY_OVERHEAD_MIB", "invalid")
        .env_remove("FLOW_AUTH_TOKEN")
        // A local stack's environment sets these, and they would take
        // precedence over the profile's endpoints, which tests set.
        .env_remove("FLOW_AGENT_URL")
        .env_remove("FLOW_DASHBOARD_URL")
        .env_remove("FLOW_CONFIG_ENCRYPTION_URL")
        .envs(env.iter().copied())
        .stdin(std::process::Stdio::null())
        .output()
        .expect("flowctl runs");
    let text = |bytes: Vec<u8>| String::from_utf8(bytes).unwrap();
    (
        output.status.success(),
        text(output.stdout),
        text(output.stderr),
    )
}

/// A VMM capture whose config, and an ordinary SQLite derivation whose
/// lambda, `generate` would write.
fn generate_catalog(dir: &Path) -> String {
    let path = dir.join("generate.flow.yaml");
    std::fs::write(
        &path,
        format!(
            r#"import: ["{REPO}/examples/derive-patterns/inputs.flow.yaml"]
captures:
  acmeCo/vmm-source:
    endpoint: {{ python: {{ files: [pyproject.toml, vmm-source/__init__.py], config: source.config.yaml }} }}
    vmm: true
    egress: {{}}
    bindings: []
    shards: {{ flags: {{ enable-runtime-v2: "true" }} }}
collections:
  patterns/generated:
    schema: {{ type: object, properties: {{ Key: {{ type: string }} }}, required: [Key] }}
    key: [/Key]
    derive:
      using: {{ sqlite: {{}} }}
      transforms:
        - {{ name: fromInts, source: patterns/ints, shuffle: any, lambda: generated.sql }}
"#
        ),
    )
    .unwrap();
    path.to_string_lossy().into_owned()
}

/// A local connector, run as `/bin/sh <script> <marker>`. It touches its
/// marker as it starts, then answers its Spec, and one Discover or Validate
/// of a derivation with a single transform. Its Spec declares an `api_key`
/// which is `secret: true`.
fn local_connector(dir: &Path) -> String {
    let path = dir.join("connector.sh");
    std::fs::write(
        &path,
        r#"touch "$1"
read -r spec
echo '{"spec":{"protocol":3032023,"configSchema":{"type":"object","properties":{"api_key":{"type":"string","secret":true}}},"resourceConfigSchema":{}}}'
read -r request
case "$request" in
  *'"discover"'*) echo '{"discovered":{}}' ;;
  *) echo '{"validated":{"transforms":[{}]}}' ;;
esac
"#,
    )
    .unwrap();
    path.to_string_lossy().into_owned()
}

/// A VMM SQLite derivation, which joins the derive-patterns inputs with
/// `lambdas`, and permits a CIDR.
fn vmm_join(lambdas: [&str; 2]) -> serde_json::Value {
    json!({
        "schema": {
            "type": "object",
            "reduce": {"strategy": "merge"},
            "properties": {
                "Key": {"type": "string"},
                "LHS": {"type": "integer", "reduce": {"strategy": "sum"}},
                "RHS": {"type": "array", "items": {"type": "string"}, "reduce": {"strategy": "append"}},
            },
            "required": ["Key"],
        },
        "key": ["/Key"],
        "derive": {
            "using": {"sqlite": {}},
            "vmm": true,
            "egress": {"cidrs": ["10.20.0.0/16"]},
            "shards": {"flags": {"enable-runtime-v2": "true"}},
            "transforms": [
                {"name": "fromInts", "source": "patterns/ints", "shuffle": {"key": ["/Key"]}, "lambda": lambdas[0]},
                {"name": "fromStrings", "source": "patterns/strings", "shuffle": {"key": ["/Key"]}, "lambda": lambdas[1]},
            ],
        },
    })
}

/// Serve the control-plane APIs which publication calls, and configure the
/// profile of `dir` to use them. Publication goes as far as staging its specs,
/// which are returned, and fails at its next call. Every secret decrypts.
async fn control_plane(dir: &Path) -> std::sync::Arc<std::sync::Mutex<Option<serde_json::Value>>> {
    let staged = std::sync::Arc::new(std::sync::Mutex::new(None::<serde_json::Value>));
    let graphql = {
        let staged = staged.clone();
        move |axum::Json(request): axum::Json<serde_json::Value>| {
            let staged = staged.clone();
            async move {
                let page = json!({"hasNextPage": false, "endCursor": null});
                let data = match request["operationName"].as_str().unwrap_or_default() {
                    "ResolveReadablePrefixes" => {
                        json!({"prefixes": {"pageInfo": page, "edges": []}})
                    }
                    "ResolveStorageMappings" => {
                        json!({"storageMappings": {"pageInfo": page, "edges": []}})
                    }
                    "CreateDraftMutation" => json!({"createDraft": {
                        "id": "1111111111111111",
                        "createdAt": "2026-01-01T00:00:00Z",
                    }}),
                    "StageDraftSpecsMutation" => {
                        *staged.lock().unwrap() = Some(request["variables"]["specs"].clone());
                        json!({"stageDraftSpecs": []})
                    }
                    other => {
                        let message = format!("the test ends publication at {other}");
                        return axum::Json(json!({"errors": [{"message": message}]}));
                    }
                };
                axum::Json(json!({"data": data}))
            }
        }
    };
    let decrypt = || async {
        axum::Json(json!({"value": "a-token", "secretId": "2222222222222222", "retryMillis": 0}))
    };
    let app = axum::Router::new()
        .route("/api/graphql", axum::routing::post(graphql))
        .route("/secret/decrypt", axum::routing::post(decrypt));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let profile = dir.file_name().unwrap().to_str().unwrap();
    let config = dir.join("config/flowctl");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::write(
        config.join(format!("{profile}.json")),
        json!({"agent_url": url, "config_encryption_url": url}).to_string(),
    )
    .unwrap();

    staged
}

async fn publish(dir: &Path, source: &Path) -> (bool, String, String) {
    let (dir, source) = (dir.to_owned(), source.to_string_lossy().into_owned());
    tokio::task::spawn_blocking(move || {
        flowctl(
            &dir,
            &[
                "catalog",
                "publish",
                "--auto-approve",
                "--source",
                source.as_str(),
            ],
            &[("FLOW_AUTH_TOKEN", TOKEN)],
        )
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn publication_validates_derivations_locally_and_uploads_them_as_written() {
    let dir = tempfile::tempdir().unwrap();
    let connector = local_connector(dir.path());
    let staged = control_plane(dir.path()).await;

    let schema =
        json!({"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"]});
    let local = |marker: &str| {
        let marker = dir.path().join(marker);
        json!({"local": {"command": ["/bin/sh", connector, marker.to_str().unwrap()], "config": {}}})
    };
    let derive = |marker: &str| {
        json!({
            "using": local(marker),
            "transforms": [{"name": "fromSource", "source": "acmeCo/source", "shuffle": "any"}],
        })
    };
    let vmm = |marker: &str, egress: serde_json::Value| {
        let mut derive = derive(marker);
        derive["vmm"] = json!(true);
        derive["egress"] = egress;
        derive["shards"] = json!({"flags": {"enable-runtime-v2": "true"}});
        derive
    };
    let catalog = json!({
        "captures": {"acmeCo/capture": {"endpoint": local("capture"), "bindings": []}},
        "collections": {
            "acmeCo/source": {"schema": schema, "key": ["/id"]},
            "acmeCo/ordinary": {"schema": schema, "key": ["/id"], "derive": derive("ordinary")},
            "acmeCo/vmm/empty-egress": {"schema": schema, "key": ["/id"], "derive": vmm("empty-egress", json!({}))},
            "acmeCo/vmm/ranged": {"schema": schema, "key": ["/id"], "derive": vmm(
                "ranged",
                json!({"hosts": ["api.acmeco.example"], "cidrs": ["10.20.0.0/16"]}),
            )},
        },
        "materializations": {"acmeCo/materialize": {"endpoint": local("materialization"), "bindings": []}},
    });
    let source = dir.path().join("flow.yaml");
    std::fs::write(&source, catalog.to_string()).unwrap();

    let (ok, _, stderr) = publish(dir.path(), &source).await;
    assert!(
        !ok && stderr.contains("the test ends publication at"),
        "{stderr}"
    );
    for (marker, ran) in [
        ("ordinary", true),
        ("empty-egress", true),
        ("ranged", true),
        ("capture", false),
        ("materialization", false),
    ] {
        assert_eq!(dir.path().join(marker).exists(), ran, "{marker}:\n{stderr}");
    }
    assert_eq!(stderr.matches(NOTICE).count(), 1, "{stderr}");

    let staged = staged
        .lock()
        .unwrap()
        .take()
        .expect("publication staged its specs");
    let derivations: Vec<String> = staged
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|spec| {
            let derive = spec["model"].get("derive")?.clone();
            let models::Derivation { vmm, egress, .. } = serde_json::from_value(derive).unwrap();
            let name = spec["catalogName"].as_str().unwrap();
            Some(format!("{name}: vmm {vmm}, egress {egress:?}"))
        })
        .collect();
    insta::assert_snapshot!(derivations.join("\n"), @r#"
    acmeCo/ordinary: vmm false, egress None
    acmeCo/vmm/empty-egress: vmm true, egress Some(Egress { hosts: [], cidrs: [] })
    acmeCo/vmm/ranged: vmm true, egress Some(Egress { hosts: ["api.acmeco.example"], cidrs: ["10.20.0.0/16"] })
    "#);
}

#[test]
fn a_selected_vmm_task_runs_ordinarily() {
    let dir = tempfile::tempdir().unwrap();
    let connector = local_connector(dir.path());
    let marker = dir.path().join("capture");
    let catalog = json!({
        "import": [format!("{REPO}/examples/derive-patterns/inputs.flow.yaml")],
        "captures": {"acmeCo/vmm/capture": {
            "endpoint": {"local": {"command": ["/bin/sh", connector, marker.to_str().unwrap()], "config": {}}},
            "vmm": true,
            "egress": {},
            "bindings": [],
            "shards": {"flags": {"enable-runtime-v2": "true"}},
        }},
        "collections": {"acmeCo/vmm/joined": vmm_join(["ints.sql", "strings.sql"])},
    });
    let source = dir.path().join("flow.yaml");
    std::fs::write(&source, catalog.to_string()).unwrap();
    let source = source.to_string_lossy().into_owned();
    let fixture = format!("{REPO}/tests/preview/ints-strings-fixture.ndjson");

    let (ok, _, stderr) = flowctl(
        dir.path(),
        &[
            "generate",
            "--source",
            source.as_str(),
            "--task",
            "acmeCo/vmm/joined",
        ],
        &[],
    );
    assert!(ok, "{stderr}");
    assert_eq!(stderr.matches(NOTICE).count(), 1, "{stderr}");
    for (lambda, sql) in [
        ("ints.sql", "select $Key, $Int as LHS;"),
        ("strings.sql", "select $Key, json_array($String) as RHS;"),
    ] {
        let lambda = dir.path().join(lambda);
        assert!(lambda.exists(), "generate wrote {}", lambda.display());
        std::fs::write(lambda, sql).unwrap();
    }

    let (ok, stdout, stderr) = flowctl(
        dir.path(),
        &[
            "preview",
            "--source",
            source.as_str(),
            "--task",
            "acmeCo/vmm/joined",
            "--fixture",
            fixture.as_str(),
        ],
        &[],
    );
    assert!(ok, "{stderr}");
    assert!(
        !stdout.is_empty()
            && stdout
                .lines()
                .all(|line| line.contains("acmeCo/vmm/joined")),
        "{stdout}"
    );
    assert_eq!(stderr.matches(NOTICE).count(), 1, "{stderr}");

    let (ok, _, stderr) = flowctl(
        dir.path(),
        &["raw", "discover", "--source", source.as_str()],
        &[],
    );
    assert!(ok && marker.exists(), "{stderr}");

    let written: serde_yaml::Value =
        serde_yaml::from_str(&std::fs::read_to_string(&source).unwrap()).unwrap();
    let execution = |model: &serde_yaml::Value| {
        let egress: Option<models::Egress> =
            serde_yaml::from_value(model["egress"].clone()).unwrap();
        format!("vmm {:?}, egress {egress:?}", model["vmm"].as_bool())
    };
    insta::assert_snapshot!(format!(
        "capture: {}\nderivation: {}",
        execution(&written["captures"]["acmeCo/vmm/capture"]),
        execution(&written["collections"]["acmeCo/vmm/joined"]["derive"]),
    ), @r#"
    capture: vmm Some(true), egress Some(Egress { hosts: [], cidrs: [] })
    derivation: vmm Some(true), egress Some(Egress { hosts: [], cidrs: ["10.20.0.0/16"] })
    "#);
}

#[test]
fn an_ordinary_task_beside_vmm_tasks_previews_and_generates() {
    let dir = tempfile::tempdir().unwrap();
    let mixed = dir.path().join("mixed.flow.yaml");
    std::fs::write(
        &mixed,
        format!(
            "import:\n  - \"{REPO}/examples/derive-patterns/join-outer.flow.yaml\"\n  - \"{PLATFORM}/capture/flow.yaml\"\n"
        ),
    )
    .unwrap();
    let (mixed, fixture) = (
        mixed.to_string_lossy().into_owned(),
        format!("{REPO}/tests/preview/ints-strings-fixture.ndjson"),
    );
    let (ok, stdout, stderr) = flowctl(
        dir.path(),
        &[
            "preview",
            "--source",
            mixed.as_str(),
            "--task",
            "patterns/outer-join-sql",
            "--fixture",
            fixture.as_str(),
        ],
        &[],
    );
    assert!(ok && !stderr.contains(NOTICE), "{stderr}");
    assert!(
        !stdout.is_empty()
            && stdout
                .lines()
                .all(|line| line.contains("patterns/outer-join-sql")),
        "{stdout}"
    );

    let nested = dir.path().join("nested");
    std::fs::create_dir(&nested).unwrap();
    generate_catalog(&nested);
    let root = dir.path().join("flow.yaml");
    std::fs::write(&root, "import: [nested/generate.flow.yaml]\n").unwrap();
    let root = root.to_string_lossy().into_owned();
    let (ok, _, stderr) = flowctl(
        dir.path(),
        &[
            "generate",
            "--source",
            root.as_str(),
            "--task",
            "patterns/generated",
        ],
        &[],
    );
    assert!(ok && !stderr.contains(NOTICE), "{stderr}");
    assert!(nested.join("generated.sql").exists());
    assert!(!dir.path().join("generated.sql").exists());
    for at in [dir.path(), nested.as_path()] {
        assert!(
            !at.join("source.config.yaml").exists(),
            "the VMM task's config is not stubbed"
        );
    }
}

#[test]
fn whole_catalog_commands_run_vmm_derivations_ordinarily() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = json!({
        "import": [format!("{REPO}/examples/derive-patterns/inputs.flow.yaml")],
        "collections": {"acmeCo/vmm/joined": vmm_join([
            "select $Key, $Int as LHS;",
            "select $Key, json_array($String) as RHS;",
        ])},
        "tests": {"acmeCo/vmm/test": {"steps": [
            {"ingest": {"collection": "patterns/ints", "documents": [{"Key": "key", "Int": 5}]}},
            {"verify": {"collection": "acmeCo/vmm/joined", "documents": [{"Key": "key", "LHS": 5}]}},
        ]}},
    });
    let source = dir.path().join("build.flow.yaml");
    std::fs::write(&source, catalog.to_string()).unwrap();
    let source = source.to_string_lossy().into_owned();
    let db = dir.path().join("build.db").to_string_lossy().into_owned();

    let (ok, _, stderr) = flowctl(
        dir.path(),
        &[
            "raw",
            "build",
            "--db-path",
            db.as_str(),
            "--build-id",
            "11:22:33:44:55:66:77:88",
            "--source",
            source.as_str(),
        ],
        &[],
    );
    assert!(ok, "{stderr}");
    let (mut errors, mut built) = (tables::Errors::new(), tables::BuiltCollections::new());
    let mut loaded: [&mut dyn tables::SqlTableObj; 2] = [&mut errors, &mut built];
    tables::load_tables(&rusqlite::Connection::open(&db).unwrap(), &mut loaded).unwrap();
    let errors: Vec<String> = errors
        .iter()
        .map(|row| format!("{:#}", row.error))
        .collect();
    assert!(errors.is_empty(), "{errors:?}");
    let execution = built
        .iter()
        .find(|row| row.collection.as_str() == "acmeCo/vmm/joined")
        .and_then(|row| row.spec.as_ref()?.derivation.as_ref()?.execution.clone());
    assert_eq!(
        execution.as_deref(),
        Some(&proto_flow::flow::ConnectorExecution {
            vmm: true,
            egress: Some(proto_flow::flow::connector_execution::Egress {
                hosts: Vec::new(),
                cidrs: vec!["10.20.0.0/16".to_string()],
            }),
        })
    );

    let (ok, stdout, stderr) = flowctl(
        dir.path(),
        &["raw", "test", "--source", source.as_str()],
        &[],
    );
    assert!(ok && stdout.contains("1 passed"), "{stdout}\n{stderr}");
    assert_eq!(stderr.matches(NOTICE).count(), 1, "{stderr}");

    let (ok, _, stderr) = flowctl(
        dir.path(),
        &[
            "raw",
            "combine",
            "--source",
            source.as_str(),
            "--collection",
            "patterns/ints",
        ],
        &[],
    );
    assert!(ok, "{stderr}");
}

/// Publication checks configs for plaintext secrets before it uploads
/// anything. A derivation's connector runs, and reports the schema its
/// config is checked against. Capture and materialization connectors don't
/// run, so a Python capture or materialization is checked against its
/// declared schema.
#[tokio::test]
async fn publication_finds_plaintext_secrets_before_upload() {
    let dir = tempfile::tempdir().unwrap();
    let connector = local_connector(dir.path());
    let marker = dir.path().join("derivation");
    let staged = control_plane(dir.path()).await;
    std::fs::create_dir(dir.path().join("secret")).unwrap();
    std::fs::write(dir.path().join("secret/__init__.py"), "").unwrap();
    std::fs::write(
        dir.path().join("pyproject.toml"),
        "[project]\nname = \"acme\"\n",
    )
    .unwrap();
    let python = "{ files: [pyproject.toml, secret/__init__.py], config: { api_key: hunter2 }, \
        spec: { configSchema: { type: object, properties: { api_key: { type: string, secret: true } } } } }";
    let v2 = r#"flags: { enable-runtime-v2: "true" }"#;
    let schema = "{ type: object, properties: { id: { type: string } }, required: [id] }";
    let source = dir.path().join("flow.yaml");
    std::fs::write(
        &source,
        format!(
            "collections:
  acmeCo/source: {{ schema: {schema}, key: [/id] }}
  acmeCo/derive/secret:
    schema: {schema}
    key: [/id]
    derive:
      using: {{ local: {{ command: [/bin/sh, {connector:?}, {marker:?}], config: {{ api_key: hunter2 }} }} }}
      secrets: {{ acmeCo/derive/token: /token }}
      shards: {{ {v2} }}
      transforms: [{{ name: fromSource, source: acmeCo/source, shuffle: any }}]
captures:
  acmeCo/capture/secret: {{ endpoint: {{ python: {python} }}, bindings: [], shards: {{ {v2} }} }}
  acmeCo/disabled/secret: {{ endpoint: {{ python: {python} }}, bindings: [], shards: {{ disable: true, {v2} }} }}
materializations:
  acmeCo/materialize/secret: {{ endpoint: {{ python: {python} }}, bindings: [], shards: {{ {v2} }} }}
"
        ),
    )
    .unwrap();

    let (ok, _, stderr) = publish(dir.path(), &source).await;
    assert!(!ok && marker.exists(), "{stderr}");
    assert!(staged.lock().unwrap().is_none(), "nothing is uploaded");
    for task in [
        "derivation acmeCo/derive/secret",
        "capture acmeCo/capture/secret",
        "capture acmeCo/disabled/secret",
        "materialization acmeCo/materialize/secret",
    ] {
        assert!(
            stderr.contains(&format!(
                "{task} endpoint configuration location /api_key is annotated `secret: true`"
            )),
            "{task}:\n{stderr}"
        );
    }
}
