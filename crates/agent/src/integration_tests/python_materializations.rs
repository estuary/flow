//! Control-plane parity of python materializations, which have no connector
//! tag and run as the materialize-python image connector.

use super::config_updates::upsert_config_update;
use crate::integration_tests::harness::{TestHarness, draft_catalog};
use models::{CatalogType, MaterializationEndpoint, status::ShardRef};
use serde_json::json;

const MATERIALIZATION: &str = "pythons/materialize-acme";
const CAPTURE: &str = "pythons/source-acme";

fn python_files() -> serde_json::Value {
    json!({
        "pyproject.toml": "[project]\nname = \"materialize-acme\"\n",
        "materialize-acme/__init__.py": "class Materialization: pass\n",
    })
}

/// Declared `spec` of the materialization, which has no `resourceConfigSchema`
/// and takes the connector's default.
fn python_spec() -> serde_json::Value {
    json!({
        "configSchema": {
            "type": "object",
            "properties": {"endpoint": {"type": "string"}},
        },
    })
}

/// Resource config schema which the materialize-python connector answers for
/// a declared `spec` having none (`resolve_spec` of crates/materialize-python).
fn default_resource_schema() -> serde_json::Value {
    json!({
        "type": "object",
        "properties": {
            "table": {
                "type": "string",
                "title": "Table",
                "description": "Name of the endpoint resource of this binding.",
                "x-collection-name": true,
            },
            "schema": {
                "type": "string",
                "title": "Alternative Schema",
                "description": "Schema or namespace of the endpoint resource (optional).",
                "x-schema-name": true,
            },
            "delta_updates": {
                "type": "boolean",
                "default": false,
                "title": "Delta Updates",
                "description": "Should updates of this resource be delta updates, which are never loaded?",
                "x-delta-updates": true,
            },
        },
        "required": ["table"],
    })
}

/// Spec response of the materialize-python connector, which answers from the
/// declared `spec` or else its defaults.
fn connector_spec(spec: &serde_json::Value) -> proto_flow::materialize::response::Spec {
    let resource_schema = spec
        .get("resourceConfigSchema")
        .cloned()
        .unwrap_or_else(default_resource_schema);

    proto_flow::materialize::response::Spec {
        protocol: 3032023,
        config_schema_json: spec["configSchema"].to_string().into(),
        resource_config_schema_json: resource_schema.to_string().into(),
        ..Default::default()
    }
}

fn python_materialization(
    files: serde_json::Value,
    config: serde_json::Value,
    spec: serde_json::Value,
) -> serde_json::Value {
    json!({
        "endpoint": {
            "python": {
                "files": files,
                "config": config,
                "spec": spec,
            }
        },
        "bindings": [],
        // A python materialization requires the V2 runtime.
        "shards": {"flags": {"enable-runtime-v2": "true"}},
    })
}

fn widgets_collection() -> serde_json::Value {
    json!({
        "schema": {
            "type": "object",
            "properties": {"id": {"type": "string"}},
            "required": ["id"],
        },
        "key": ["/id"],
    })
}

fn python_endpoint(state: &crate::controllers::ControllerState) -> models::MaterializePython {
    let materialization = state
        .live_spec
        .as_ref()
        .unwrap()
        .as_materialization()
        .unwrap();
    let MaterializationEndpoint::Python(python) = &materialization.endpoint else {
        panic!(
            "expected python endpoint, got: {:?}",
            materialization.endpoint
        );
    };
    python.clone()
}

/// Resource of a binding, less the `_meta` which validation adds.
fn resource_without_meta(binding: &models::MaterializationBinding) -> serde_json::Value {
    let mut resource = binding.resource.to_value();
    resource.as_object_mut().unwrap().remove("_meta");
    resource
}

#[tokio::test]
async fn test_python_materialization_activation() {
    let mut harness = TestHarness::init("test_python_materialization_activation").await;
    let user_id = harness.setup_tenant("pythons").await;

    harness
        .connectors
        .mock_materialize_spec(MATERIALIZATION, connector_spec(&python_spec()));

    let mut materialization = python_materialization(
        python_files(),
        json!({"endpoint": "https://acme.example"}),
        python_spec(),
    );
    materialization["bindings"] = json!([{
        "source": "pythons/widgets",
        "resource": {"table": "widgets"},
    }]);

    let result = harness
        .user_publication(
            user_id,
            "initial publication",
            draft_catalog(json!({
                "collections": { "pythons/widgets": widgets_collection() },
                "materializations": { MATERIALIZATION: materialization },
            })),
        )
        .await;
    assert!(
        result.status.is_success(),
        "publication failed: {:?}",
        result.errors
    );

    harness.run_pending_controllers(None).await;
    // A python materialization runs as an image connector, and has shards
    // to activate and health-check.
    harness.control_plane().assert_activated(
        "initial publication",
        MATERIALIZATION,
        CatalogType::Materialization,
    );
    let state = harness.get_controller_state(MATERIALIZATION).await;
    let status = state.current_status.unwrap_materialization();
    assert!(
        status.activation.shard_status.is_some(),
        "expected a shard health check, got: {:?}",
        status.activation
    );

    // The Validate dialed the materialize-python image, with the
    // materialization's code pushed down into its configuration.
    let request = harness
        .connectors
        .last_materialize_validate_request(MATERIALIZATION)
        .unwrap();
    assert_eq!(
        proto_flow::flow::materialization_spec::ConnectorType::Image as i32,
        request.connector_type
    );
    let connector: models::ConnectorConfig = serde_json::from_slice(&request.config_json).unwrap();
    assert_eq!(
        format!("{}:stable", validation::MATERIALIZE_PYTHON_IMAGE),
        connector.image
    );
    let config = connector.config.to_value();
    assert_eq!(json!("https://acme.example"), config["endpoint"]);
    assert_eq!(python_files(), config[python_connector::SENTINEL]["files"]);
    assert_eq!(python_spec(), config[python_connector::SENTINEL]["spec"]);

    // The built spec carries the connector's Spec, with its default resource schema.
    let Some(proto_flow::AnyBuiltSpec::Materialization(built)) = &state.built_spec else {
        panic!(
            "expected a built materialization, got: {:?}",
            state.built_spec
        );
    };
    let built_spec = built.connector_spec.as_ref().unwrap();
    assert_eq!(
        default_resource_schema(),
        serde_json::from_slice::<serde_json::Value>(&built_spec.resource_config_schema_json)
            .unwrap()
    );

    // The live endpoint is the model's, without the sentinel.
    let python = python_endpoint(&state);
    assert_eq!(
        json!({"endpoint": "https://acme.example"}),
        python.config.to_value()
    );
    assert_eq!(python_files(), serde_json::to_value(&python.files).unwrap());
    assert_eq!(python_spec(), serde_json::to_value(&python.spec).unwrap());
}

#[tokio::test]
async fn test_python_materialization_source_capture() {
    let mut harness = TestHarness::init("test_python_materialization_source_capture").await;
    let user_id = harness.setup_tenant("pythons").await;

    const NAMED: &str = "pythons/materialize-named";
    let named_spec = json!({
        "configSchema": {"type": "object"},
        "resourceConfigSchema": {
            "type": "object",
            "properties": {"name": {"type": "string", "x-collection-name": true}},
            "required": ["name"],
        },
    });
    harness
        .connectors
        .mock_materialize_spec(MATERIALIZATION, connector_spec(&python_spec()));
    harness
        .connectors
        .mock_materialize_spec(NAMED, connector_spec(&named_spec));

    // The default resource schema has every annotation which `source` writes.
    let mut materialization = python_materialization(python_files(), json!({}), python_spec());
    materialization["source"] = json!({
        "capture": CAPTURE,
        "targetNaming": "withSchema",
        "deltaUpdates": true,
    });
    let mut named = python_materialization(
        json!({
            "pyproject.toml": "[project]\nname = \"materialize-named\"\n",
            "materialize-named/__init__.py": "class Materialization: pass\n",
        }),
        json!({}),
        named_spec,
    );
    named["source"] = json!({"capture": CAPTURE, "targetNaming": "noSchema"});

    let capture = |bindings: serde_json::Value| {
        json!({
            "endpoint": {
                "python": {
                    "files": {
                        "pyproject.toml": "[project]\nname = \"source-acme\"\n",
                        "source-acme/__init__.py": "class Connector: pass\n",
                    },
                },
            },
            "bindings": bindings,
        })
    };

    let result = harness
        .user_publication(
            user_id,
            "initial publication",
            draft_catalog(json!({
                "captures": { CAPTURE: capture(json!([])) },
                "materializations": {
                    MATERIALIZATION: materialization,
                    NAMED: named,
                },
            })),
        )
        .await;
    assert!(
        result.status.is_success(),
        "publication failed: {:?}",
        result.errors
    );
    harness.run_pending_controllers(None).await;

    // The source capture gains a binding, which each materialization's
    // controller adds with a resource of its Spec's annotations.
    let result = harness
        .user_publication(
            user_id,
            "add capture binding",
            draft_catalog(json!({
                "collections": { "pythons/widgets": widgets_collection() },
                "captures": {
                    CAPTURE: capture(json!([{
                        "resource": {"id": "widgets"},
                        "target": "pythons/widgets",
                    }])),
                },
            })),
        )
        .await;
    assert!(
        result.status.is_success(),
        "publication failed: {:?}",
        result.errors
    );
    harness.run_pending_controllers(None).await;

    for (name, expect_resource) in [
        (
            MATERIALIZATION,
            json!({"table": "widgets", "schema": "pythons", "delta_updates": true}),
        ),
        (NAMED, json!({"name": "widgets"})),
    ] {
        let state = harness.get_controller_state(name).await;
        assert!(
            state.error.is_none(),
            "{name}: unexpected error: {:?}",
            state.error
        );
        let model = state
            .live_spec
            .as_ref()
            .unwrap()
            .as_materialization()
            .unwrap();
        assert_eq!(1, model.bindings.len(), "{name}: {:?}", model.bindings);
        assert_eq!(
            "pythons/widgets",
            model.bindings[0].source.collection().as_str()
        );
        assert_eq!(expect_resource, resource_without_meta(&model.bindings[0]));

        let status = state.current_status.unwrap_materialization();
        let source_capture = status.source_capture.as_ref().unwrap();
        assert!(source_capture.up_to_date, "{name}: {source_capture:?}");
        assert!(source_capture.add_bindings.is_empty());
    }
}

#[tokio::test]
async fn test_python_materialization_config_updates() {
    let mut harness = TestHarness::init("test_python_materialization_config_updates").await;
    let user_id = harness.setup_tenant("pythons").await;

    harness
        .connectors
        .mock_materialize_spec(MATERIALIZATION, connector_spec(&python_spec()));

    let result = harness
        .user_publication(
            user_id,
            "initial publication",
            draft_catalog(json!({
                "materializations": {
                    MATERIALIZATION: python_materialization(
                        python_files(),
                        json!({"credentials": {"refresh_token": "initial"}}),
                        python_spec(),
                    ),
                }
            })),
        )
        .await;
    assert!(
        result.status.is_success(),
        "publication failed: {:?}",
        result.errors
    );
    let states = harness.run_pending_controllers(None).await;
    let state = states
        .iter()
        .find(|s| s.catalog_name == MATERIALIZATION)
        .unwrap();
    let shard = ShardRef {
        name: MATERIALIZATION.to_string(),
        build: state.last_build_id,
        key_begin: "00000000".to_string(),
        r_clock_begin: "00000000".to_string(),
    };

    // An update of /task/update-config maps onto `endpoint.python.config`
    // and the `secrets` stanza.
    upsert_config_update(
        &mut harness,
        &shard,
        json!({"credentials": {"refresh_token": "rotated"}}),
        Some(json!({"pythons/credentials": "/credentials"})),
    )
    .await;
    let state = harness.run_pending_controller(MATERIALIZATION).await;
    assert!(state.error.is_none(), "unexpected error: {:?}", state.error);

    let python = python_endpoint(&state);
    assert_eq!(
        json!({"credentials": {"refresh_token": "rotated"}}),
        python.config.to_value()
    );
    assert_eq!(python_files(), serde_json::to_value(&python.files).unwrap());
    assert_eq!(python_spec(), serde_json::to_value(&python.spec).unwrap());
    let materialization = state
        .live_spec
        .as_ref()
        .unwrap()
        .as_materialization()
        .unwrap();
    assert_eq!(
        json!({"pythons/credentials": "/credentials"}),
        serde_json::to_value(&materialization.secrets).unwrap()
    );

    // An update which has the `_python` sentinel fails validation, and its
    // files don't apply. A connector isn't given the sentinel to echo.
    let shard = ShardRef {
        build: state.last_build_id,
        ..shard
    };
    upsert_config_update(
        &mut harness,
        &shard,
        json!({
            "credentials": {"refresh_token": "echoed"},
            "_python": {"files": {"injected.py": ""}},
        }),
        Some(json!({"pythons/credentials": "/credentials"})),
    )
    .await;
    let state = harness.run_pending_controller(MATERIALIZATION).await;
    let errors: Vec<&str> = state
        .current_status
        .unwrap_materialization()
        .publications
        .history
        .iter()
        .flat_map(|publication| publication.errors.iter())
        .map(|error| error.detail.as_str())
        .collect();
    assert!(
        errors
            .iter()
            .any(|detail| detail.contains("cannot have the property `_python`")),
        "unexpected errors: {errors:?}"
    );
    let python = python_endpoint(&state);
    assert_eq!(
        json!({"credentials": {"refresh_token": "rotated"}}),
        python.config.to_value()
    );
    assert_eq!(python_files(), serde_json::to_value(&python.files).unwrap());
}
