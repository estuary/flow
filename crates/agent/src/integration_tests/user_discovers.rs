use super::{spec_fixture, wrap_connector_schema};
use crate::{
    ControlPlane,
    integration_tests::harness::{TestHarness, UserDiscoverResult, draft_catalog, set_of},
};
use proto_flow::capture::response::{Discovered, discovered::Binding};

const GRAPHQL_CAPTURE: &str = "acmeCo/capture";
const GRAPHQL_LOOKUP: &str = "query($id: Id!) { discover(id:$id) { status errors { detail } } }";

async fn submit_graphql_discover(
    harness: &mut TestHarness,
    user: uuid::Uuid,
    draft: models::Id,
) -> models::Id {
    // Use the harness's publication plane regardless of persistent fixture ordering.
    let submitted: serde_json::Value = harness
        .execute_graphql_query(
            user,
            "mutation($draft: Id!, $name: Name!, $plane: String!) { createDiscover(draftId:$draft, captureName:$name, dataPlane:$plane) { id status } }",
            &serde_json::json!({"draft": draft, "name": GRAPHQL_CAPTURE, "plane": "ops/dp/public/test"}),
        )
        .await
        .unwrap();
    serde_json::from_value(submitted["createDiscover"]["id"].clone()).unwrap()
}

fn graphql_discovered(names: &[&str]) -> Discovered {
    Discovered {
        bindings: names
            .iter()
            .map(|name| Binding {
                recommended_name: (*name).to_owned(),
                document_schema_json: document_schema(1),
                resource_config_json: serde_json::json!({"id": name}).to_string().into(),
                key: vec!["/id".to_owned()],
                ..Default::default()
            })
            .collect(),
        linked_collections: Vec::new(),
    }
}

/// Discover a new capture through GraphQL and publish it with one binding,
/// returning the publication's id.
async fn publish_graphql_capture(harness: &mut TestHarness, user: uuid::Uuid) -> models::Id {
    let draft = harness
        .create_draft(
            user,
            "initial capture fixture",
            draft_catalog(serde_json::json!({
                "captures": { GRAPHQL_CAPTURE: {
                    "endpoint": {"connector": {"image": "source/test:test", "config": {}}},
                    "bindings": []
                }}
            })),
        )
        .await;
    let id = submit_graphql_discover(harness, user, draft).await;
    harness.connectors.mock_discover(
        GRAPHQL_CAPTURE,
        Ok((spec_fixture(), graphql_discovered(&["widgets"]))),
    );
    let discovered = harness.run_queued_discover(id).await;
    assert!(
        discovered.job_status.is_success(),
        "{:?}",
        discovered.errors
    );
    let published = harness
        .create_user_publication(user, draft, "publish capture fixture")
        .await;
    assert!(published.status.is_success(), "{published:?}");
    published.pub_id.unwrap()
}

#[tokio::test]
async fn test_graphql_rediscover_connector_failure_and_retry() {
    let mut harness =
        TestHarness::init("test_graphql_rediscover_connector_failure_and_retry").await;
    let user = harness.setup_tenant("acmeCo").await;
    let pub_id = publish_graphql_capture(&mut harness, user).await;
    let draft = harness
        .create_draft(user, "rediscover live capture", Default::default())
        .await;

    // A failed discover of the live capture doesn't add it to the draft.
    let failed_id = submit_graphql_discover(&mut harness, user, draft).await;
    harness
        .connectors
        .mock_discover(GRAPHQL_CAPTURE, Err("connector unavailable".to_owned()));
    let failed = harness.run_queued_discover(failed_id).await;
    assert_eq!(failed.draft.spec_count(), 0);
    let failed_lookup: serde_json::Value = harness
        .execute_graphql_query(user, GRAPHQL_LOOKUP, &serde_json::json!({"id": failed_id}))
        .await
        .unwrap();
    insta::assert_json_snapshot!("graphql_discover_connector_failure", failed_lookup);

    // A retry merges new bindings into the live capture, expects its last
    // publication, and replaces the draft errors that the failure recorded.
    let retry_id = submit_graphql_discover(&mut harness, user, draft).await;
    harness.connectors.mock_discover(
        GRAPHQL_CAPTURE,
        Ok((spec_fixture(), graphql_discovered(&["widgets", "gadgets"]))),
    );
    let merged = harness.run_queued_discover(retry_id).await;
    assert!(merged.job_status.is_success(), "{:?}", merged.errors);
    // Only the new collection is drafted: `widgets` is unchanged from live.
    assert_eq!(
        merged
            .draft
            .collections
            .iter()
            .map(|row| row.collection.as_str())
            .collect::<Vec<_>>(),
        vec!["acmeCo/gadgets"],
    );
    assert_eq!(
        merged.draft.captures[0]
            .model
            .as_ref()
            .unwrap()
            .bindings
            .len(),
        2
    );
    assert_eq!(merged.draft.captures[0].expect_pub_id, Some(pub_id));
    let earlier: serde_json::Value = harness
        .execute_graphql_query(user, GRAPHQL_LOOKUP, &serde_json::json!({"id": failed_id}))
        .await
        .unwrap();
    insta::assert_json_snapshot!("graphql_discover_error_cleared_by_retry", earlier);
}

#[tokio::test]
async fn test_graphql_discover_invalid_draft_is_atomic() {
    let mut harness = TestHarness::init("test_graphql_discover_invalid_draft_is_atomic").await;
    let user = harness.setup_tenant("acmeCo").await;
    publish_graphql_capture(&mut harness, user).await;
    let draft = harness
        .create_draft(
            user,
            "rediscover with malformed collection",
            Default::default(),
        )
        .await;
    let id = submit_graphql_discover(&mut harness, user, draft).await;
    sqlx::query("INSERT INTO draft_specs (draft_id, catalog_name, spec_type, spec) VALUES ($1, 'acmeCo/malformed', 'collection', '{}'::json)")
        .bind(draft).execute(&harness.pool).await.unwrap();
    harness.connectors.mock_discover(
        GRAPHQL_CAPTURE,
        Ok((spec_fixture(), graphql_discovered(&["widgets", "gadgets"]))),
    );
    let failed = harness.run_queued_discover(id).await;
    assert_eq!(
        failed.job_status,
        crate::discovers::JobStatus::DiscoverFailed
    );
    assert_eq!(failed.errors[0].0, "flow://collection/acmeCo/malformed");
    // The reloaded draft holds only the malformed entry, which doesn't parse:
    // the discover committed neither the capture nor its collections.
    assert_eq!(failed.draft.spec_count(), 0);
}

#[tokio::test]
async fn test_discover_without_connector_tag() {
    let mut harness = TestHarness::init("test_discover_without_connector_tag").await;
    let user = harness.setup_tenant("acmeCo").await;

    // A discover having no connector tag dials the endpoint of the drafted capture.
    let draft = harness
        .create_draft(
            user,
            "drafted endpoint",
            draft_catalog(serde_json::json!({
                "captures": { GRAPHQL_CAPTURE: {
                    "endpoint": {"connector": {"image": "source/test:test", "config": {"from": "draft"}}},
                    "bindings": []
                }}
            })),
        )
        .await;
    let id = harness
        .queue_draft_discover(
            GRAPHQL_CAPTURE,
            draft,
            Ok((spec_fixture(), graphql_discovered(&["widgets"]))),
        )
        .await;
    let result = harness.run_queued_discover(id).await;
    assert!(result.job_status.is_success(), "{:?}", result.errors);
    let request = harness
        .connectors
        .last_discover_request(GRAPHQL_CAPTURE)
        .unwrap();
    assert_eq!(
        br#"{"image":"source/test:test","config":{"from":"draft"}}"#,
        request.config_json.as_ref()
    );

    let published = harness
        .create_user_publication(user, draft, "publish drafted capture")
        .await;
    assert!(published.status.is_success(), "{published:?}");

    // Once live, it's discovered from an empty draft with the live endpoint.
    let draft = harness
        .create_draft(user, "live endpoint", Default::default())
        .await;
    let id = harness
        .queue_draft_discover(
            GRAPHQL_CAPTURE,
            draft,
            Ok((spec_fixture(), graphql_discovered(&["widgets", "gadgets"]))),
        )
        .await;
    let result = harness.run_queued_discover(id).await;
    assert!(result.job_status.is_success(), "{:?}", result.errors);
    let request = harness
        .connectors
        .last_discover_request(GRAPHQL_CAPTURE)
        .unwrap();
    assert_eq!(
        br#"{"image":"source/test:test","config":{"from":"draft"}}"#,
        request.config_json.as_ref()
    );
}

#[tokio::test]
async fn test_discover_rejects_non_discovered_responses() {
    let mut harness = TestHarness::init("test_discover_rejects_non_discovered_responses").await;
    let user_id = harness.setup_tenant("squirrels").await;

    let draft_id = harness
        .create_draft(user_id, "squirrels/capture", Default::default())
        .await;
    let discover_id = harness
        .queue_user_discover(
            "source/test",
            ":test",
            "squirrels/capture",
            draft_id,
            r#"{}"#,
            Ok((spec_fixture(), Default::default())),
        )
        .await;

    // A capture response which is not Discovered. Responses of the wrong
    // protocol are rejected upstream by `proto_grpc::connector::unary`.
    harness.connectors.mock_raw_discover(
        "squirrels/capture",
        Ok((
            proto_flow::connector::response::Started {
                spec: Some(proto_flow::connector::response::started::Spec::Capture(
                    Box::new(spec_fixture()),
                )),
                ..Default::default()
            },
            proto_flow::connector::response::Kind::Capture(proto_flow::capture::Response {
                kind: Some(proto_flow::capture::response::Kind::Validated(
                    Default::default(),
                )),
                ..Default::default()
            }),
        )),
    );

    let result = harness.run_queued_discover(discover_id).await;
    assert!(
        matches!(
            result.job_status,
            crate::discovers::JobStatus::DiscoverFailed
        ),
        "unexpected status: {:?}",
        result.job_status
    );
    assert_eq!(1, result.errors.len());
    assert!(
        result.errors[0]
            .1
            .contains("connector did not return capture Discovered"),
        "unexpected error: {:?}",
        result.errors
    );
}

#[tokio::test]
async fn test_user_discovers() {
    let mut harness = TestHarness::init("test_user_discovers").await;

    let user_id = harness.setup_tenant("squirrels").await;

    let initial_resp = Discovered {
        bindings: vec![
            Binding {
                recommended_name: String::from("acorns"),
                document_schema_json: document_schema(1),
                resource_config_json: r#"{"id": "acorns"}"#.into(),
                key: vec!["/id".to_string()],
                disable: false,
                resource_path: Vec::new(),
                is_fallback_key: false,
                collection_index: 0,
            },
            Binding {
                recommended_name: String::from("walnuts"),
                document_schema_json: document_schema(1),
                resource_config_json: r#"{"id": "walnuts"}"#.into(),
                key: vec!["/id".to_string()],
                disable: false,
                resource_path: Vec::new(),
                is_fallback_key: false,
                collection_index: 0,
            },
            Binding {
                recommended_name: String::from("crab apples"),
                document_schema_json: document_schema(1),
                resource_config_json: r#"{"id": "crab apples"}"#.into(),
                key: vec!["/id".to_string()],
                disable: true,
                resource_path: Vec::new(),
                is_fallback_key: false,
                collection_index: 0,
            },
        ],
        linked_collections: Vec::new(),
    };
    // Start with an empty draft
    let draft_id = harness
        .create_draft(user_id, "initial", Default::default())
        .await;

    let endpoint_config = r#"{"tail": "shake"}"#;
    let result = harness
        .user_discover(
            "source/test",
            ":test",
            "squirrels/capture-1",
            draft_id,
            endpoint_config,
            Ok((spec_fixture(), initial_resp)),
        )
        .await;
    assert!(
        result.job_status.is_success(),
        "expected success, got: {:?}",
        result.job_status
    );
    assert!(result.errors.is_empty());
    assert_eq!(
        3,
        result.draft.collections.len(),
        "expected 3 collections in draft: {:?}",
        result.draft
    );

    insta::assert_debug_snapshot!("initial-discover", result.draft);

    let pub_result = harness
        .create_user_publication(user_id, draft_id, "initial publication")
        .await;

    pub_result.errors.iter().for_each(|e| {
        println!("Error: {:?}", e);
    });
    assert!(pub_result.status.is_success());

    let published_specs = pub_result
        .live_specs
        .into_iter()
        .map(|ls| (ls.catalog_name, ls.spec_type, ls.spec))
        .collect::<Vec<_>>();
    // Expect to see only the two enabled collections. The `crab apples` should have been pruned.
    insta::assert_debug_snapshot!("initial-publication", published_specs);

    // Now discover again, and have it return some different collections so we
    // can test the merge behavior. Start with some changes already in the
    // draft, so we can assert that the merge handles those properly.
    let draft_id = harness
        .create_draft(
            user_id,
            "second discover",
            draft_catalog(serde_json::json!({
                "captures": {
                    "squirrels/capture-1": {
                        "endpoint": {
                            "connector": {
                                "image": "drafted/different/image:tag",
                                "config": { "drafted": {"config": "should be overwritten by discovers endpoint config" }}
                            }
                        },
                        "bindings": [
                            {
                                // This binding is enabled in the draft, and so
                                // should still be enabled in the merged result,
                                // even though the discover response now
                                // indicates disabled.
                                "resource": {
                                    "id": "walnuts",
                                    "expect": "this config should be retained after merge"
                                },
                                "target": "squirrels/walnuts",
                            },
                            {
                                "resource": {
                                    "id": "drafted",
                                    // This behavior may be unexpected since
                                    // we're passing `update_only` on the
                                    // discover, but it is consistent with the
                                    // previous behavior, which is to always
                                    // remove bindings that are not discovered.
                                    // That's because we assume that bindings
                                    // omitted from Discovered _cannot_ be
                                    // captured.
                                    "expect": "binding removed because it is not in discover response"
                                },
                                "target": "squirrels/drafted-collection"
                            }
                        ]
                    }
                },
                "collections": {
                    "squirrels/acorns": {
                        "schema": wrap_connector_schema(serde_json::json!({
                            "type": "object",
                            "properties": {
                                "id": { "type": "string" },
                                "drafted": { "type": "string" }
                            },
                            "required": ["id", "drafted"]
                        })),
                        "projections": {
                            "iiiiiideeeee": "/id"
                        },
                        "key": ["/drafted"]
                    },
                    "squirrels/walnuts": {
                        "writeSchema": wrap_connector_schema(serde_json::json!({
                            "type": "object",
                            "properties": {
                                "id": { "type": "string" },
                                "drafted": { "type": "string" }
                            },
                            "required": ["id", "drafted"]
                        })),
                        "readSchema": {
                            "type": "object",
                            "properties": {
                                "id": { "type": "string" },
                                "drafted": { "type": "string" }
                            },
                            "required": ["id", "drafted"]
                        },
                        // This key should be overwritten by the discover
                        "key": ["/drafted"]
                    },
                    "squirrels/extra": {
                        "schema": wrap_connector_schema(serde_json::json!({
                            "type": "object",
                            "properties": {
                                "id": { "type": "string" },
                            },
                            "required": ["id"]
                        })),
                        "key": ["/id"]
                    }
                }
            })),
        )
        .await;

    let next_discover = Discovered {
        bindings: vec![
            Binding {
                recommended_name: String::from("acorns"),
                document_schema_json: document_schema(2),
                resource_config_json: r#"{"id": "acorns"}"#.into(),
                key: vec!["/id".to_string()],
                disable: false,
                resource_path: Vec::new(),
                is_fallback_key: false,
                collection_index: 0,
            },
            Binding {
                recommended_name: String::from("walnuts"),
                document_schema_json: document_schema(2),
                resource_config_json: r#"{"id": "walnuts"}"#.into(),
                key: vec!["/id".to_string()],
                disable: true,
                resource_path: Vec::new(),
                is_fallback_key: false,
                collection_index: 0,
            },
            Binding {
                recommended_name: String::from("hickory nuts!"),
                document_schema_json: document_schema(2),
                resource_config_json: r#"{"id": "hickory-nuts"}"#.into(),
                key: vec!["/id".to_string()],
                disable: false,
                resource_path: Vec::new(),
                is_fallback_key: false,
                collection_index: 0,
            },
        ],
        linked_collections: Vec::new(),
    };
    let endpoint_config = r##"{ "newConfig": "forDiscover" }"##;
    let result = harness
        .user_discover(
            "source/test",
            ":test",
            "squirrels/capture-1",
            draft_id,
            endpoint_config,
            Ok((spec_fixture(), next_discover.clone())),
        )
        .await;
    assert!(result.job_status.is_success());
    // Expect that the extra collection is still present in the draft, and that
    // the walnuts binding is the only one enabled. Acorns should be disabled
    // because it was removed in the drafted capture spec, and `update_only` was
    // true.
    insta::assert_debug_snapshot!("second-discover", result.draft);

    let pub_result = harness
        .create_user_publication(user_id, draft_id, "initial publication")
        .await;
    assert!(
        pub_result.status.is_success(),
        "pub failed with errors: {:?}",
        pub_result.errors
    );
    // Ensure that the extra collections got pruned during publish.
    let published_specs = pub_result
        .live_specs
        .into_iter()
        .map(|ls| (ls.catalog_name, ls.spec_type))
        .collect::<Vec<_>>();
    // Expect to see only the two enabled collections. The `crab apples` should have been pruned.
    insta::assert_debug_snapshot!(published_specs, @r###"
    [
        (
            "squirrels/acorns",
            Some(
                "collection",
            ),
        ),
        (
            "squirrels/capture-1",
            Some(
                "capture",
            ),
        ),
        (
            "squirrels/walnuts",
            Some(
                "collection",
            ),
        ),
    ]
    "###);

    // Discover returns an identical response, and so nothing should be updated.
    let names = set_of(&[
        "squirrels/capture-1",
        "squirrels/acorns",
        "squirrels/walnuts",
    ]);
    let tables::LiveCatalog {
        captures: starting_captures,
        collections: starting_collections,
        ..
    } = harness
        .control_plane()
        .get_live_specs(names.clone())
        .await
        .unwrap();

    let draft_id = harness
        .create_draft(user_id, "identical discover", Default::default())
        .await;
    let result = harness
        .user_discover(
            "source/test",
            ":test",
            "squirrels/capture-1",
            draft_id,
            endpoint_config,
            Ok((spec_fixture(), next_discover)),
        )
        .await;
    assert!(result.job_status.is_success());
    // The capture is drafted, unchanged. Live collections are unchanged and
    // aren't drafted. The collection of the disabled `hickory nuts!` binding
    // was pruned by publication, so it's drafted anew.
    assert_eq!(2, result.draft.spec_count());
    let UserDiscoverResult {
        draft:
            tables::DraftCatalog {
                captures: discovered_captures,
                collections: discovered_collections,
                ..
            },
        ..
    } = result;

    let expected_capture = starting_captures.into_iter().next().unwrap().model;
    let actual_capture = discovered_captures.into_iter().next().unwrap();
    assert_eq!(Some(expected_capture), actual_capture.model);

    for live_collection in starting_collections {
        assert!(
            discovered_collections
                .get_by_key(&live_collection.collection)
                .is_none(),
            "unchanged live collection {} was drafted",
            live_collection.collection
        );
    }
    assert_eq!(
        discovered_collections
            .iter()
            .map(|row| row.collection.as_str())
            .collect::<Vec<_>>(),
        vec!["squirrels/hickory_nuts"],
    );
}

fn document_schema(version: usize) -> bytes::Bytes {
    serde_json::to_string(&serde_json::json!({
        "type": "object",
        "properties": {
            "id": {"type": "string"},
            "nuttiness": { "type": "number", "maximum": version },
        },
        "required": ["id"]
    }))
    .unwrap()
    .into()
}

#[tokio::test]
async fn test_discover_not_authorized_capture() {
    let mut harness = TestHarness::init("test_discover_not_authorized_capture").await;

    let user_id = harness.setup_tenant("squirrels").await;

    // A live capture exists at one of the unauthorized names, and not at the
    // other. The SpecEdit precheck is a pure function of the grant graph and
    // the requested name, so both cases must produce identical outcomes:
    // a discover's failure may never disclose whether a spec exists in
    // another tenant's catalog.
    sqlx::query(
        r#"
        with p1 as (
            insert into live_specs (id, catalog_name, spec_type, controller_task_id, spec, built_spec) values
            ('1111000011110000'::flowid, 'chipmunks/capture-existing', 'capture', '2222000022220000'::flowid, '{
                "bindings": [ ],
                "endpoint": { "connector": { "config": {}, "image": "source/test:test" } }
            }', '{}')
        )
        insert into internal.tasks (task_id, task_type) values ('2222000022220000'::flowid, 2)
        on conflict do nothing;
        "#,
    )
    .execute(&harness.pool)
    .await
    .unwrap();

    for (case, capture_name) in [
        ("missing live spec", "chipmunks/capture-missing"),
        ("existing live spec", "chipmunks/capture-existing"),
    ] {
        let draft_id = harness
            .create_draft(user_id, case, Default::default())
            .await;
        let discover_id = harness
            .queue_user_discover(
                "source/test",
                ":test",
                capture_name,
                draft_id,
                r#"{"filtered": 1}"#,
                Ok((
                    spec_fixture(),
                    Discovered {
                        bindings: Vec::new(),
                        linked_collections: Vec::new(),
                    },
                )),
            )
            .await;
        let result = harness.run_queued_discover(discover_id).await;

        assert!(
            matches!(
                result.job_status,
                crate::discovers::JobStatus::NotAuthorized
            ),
            "{case}: expected NotAuthorized, got: {:?}",
            result.job_status
        );
        // A single, grant-based draft error: it speaks only to the user's
        // grants, never to whether a spec exists at the name.
        let expect_errors = vec![(
            format!("flow://capture/{capture_name}"),
            format!(
                "user is not authorized to edit specs under '{capture_name}'; if this access was granted recently, please retry in a moment"
            ),
        )];
        assert_eq!(expect_errors, result.errors, "{case}");
        assert_eq!(0, result.draft.spec_count(), "{case}");

        // A NotAuthorized outcome requests an early background Snapshot
        // refresh, so a grant committed after the Snapshot was taken is
        // visible to a manual retry. Each poll pins a freshly taken Snapshot,
        // so cancellation is attributable to this case alone.
        let snapshot = harness.snapshot_watch.token();
        assert!(
            snapshot.result().unwrap().revoke.is_cancelled(),
            "{case}: expected the NotAuthorized outcome to cancel the Snapshot's revoke token"
        );
    }
}

#[tokio::test]
async fn test_discover_capture_requires_spec_edit() {
    let mut harness = TestHarness::init("test_discover_capture_requires_spec_edit").await;

    // Provision the tenant (and its data-plane read grant), then a separate
    // user whose only authorization is a direct grant to `squirrels/`.
    let _admin_user = harness.setup_tenant("squirrels").await;
    let limited_user = uuid::Uuid::new_v4();
    sqlx::query(r#"insert into auth.users (id, email) values ($1, 'limited@squirrels.test')"#)
        .bind(limited_user)
        .execute(&harness.pool)
        .await
        .unwrap();

    // Only grants conveying SpecEdit may discover: legacy `read` (Viewer) and
    // `write` (Writer) hold CatalogRead but not SpecEdit, while `admin` does.
    for (legacy_tier, expect_authorized) in [
        (models::authz::LegacyTier::Read, false),
        (models::authz::LegacyTier::Write, false),
        (models::authz::LegacyTier::Admin, true),
    ] {
        harness
            .add_user_grant(limited_user, "squirrels/", legacy_tier)
            .await;
        let draft_id = harness
            .create_draft(limited_user, format!("{legacy_tier:?}"), Default::default())
            .await;
        let discover_id = harness
            .queue_user_discover(
                "source/test",
                ":test",
                "squirrels/capture-1",
                draft_id,
                r#"{}"#,
                Ok((
                    spec_fixture(),
                    Discovered {
                        bindings: Vec::new(),
                        linked_collections: Vec::new(),
                    },
                )),
            )
            .await;
        let result = harness.run_queued_discover(discover_id).await;

        if expect_authorized {
            assert!(
                result.job_status.is_success(),
                "{legacy_tier:?}: expected success, got: {:?}",
                result.job_status
            );
        } else {
            assert!(
                matches!(
                    result.job_status,
                    crate::discovers::JobStatus::NotAuthorized
                ),
                "{legacy_tier:?}: expected NotAuthorized, got: {:?}",
                result.job_status
            );
        }
    }
}

#[tokio::test]
async fn test_discover_not_authorized_wins_over_missing_plane() {
    let mut harness =
        TestHarness::init("test_discover_not_authorized_wins_over_missing_plane").await;

    let user_id = harness.setup_tenant("squirrels").await;

    // The user is unauthorized to the capture AND names a nonexistent data
    // plane: the SpecEdit precheck runs first, so NotAuthorized wins.
    let draft_id = harness
        .create_draft(user_id, "ordering", Default::default())
        .await;
    let discover_id = harness
        .queue_user_discover_in_plane(
            "source/test",
            ":test",
            "chipmunks/capture",
            "ops/dp/public/missing",
            draft_id,
            r#"{}"#,
            Ok((
                spec_fixture(),
                Discovered {
                    bindings: Vec::new(),
                    linked_collections: Vec::new(),
                },
            )),
        )
        .await;
    let result = harness.run_queued_discover(discover_id).await;

    assert!(
        matches!(
            result.job_status,
            crate::discovers::JobStatus::NotAuthorized
        ),
        "expected NotAuthorized, got: {:?}",
        result.job_status
    );
}

#[tokio::test]
async fn test_discover_no_data_plane() {
    let mut harness = TestHarness::init("test_discover_no_data_plane").await;
    let user_id = harness.setup_tenant("squirrels").await;

    // A plane outside the tenant's `ops/dp/public/` read grant: it exists but
    // is not readable.
    harness
        .add_data_plane("ops/dp/private/other", "ops-dp-private-other.dp.test", true)
        .await;
    // A readable plane with no HMAC keys at all is carried by the Snapshot,
    // but cannot sign anything a discover would need. It is treated the same
    // as a missing plane.
    harness
        .add_data_plane(
            "ops/dp/public/keyless",
            "ops-dp-public-keyless.dp.test",
            false,
        )
        .await;

    for (case, data_plane_name) in [
        ("unauthorized plane", "ops/dp/private/other"),
        // The name falls under the tenant's read grant, but no such plane exists.
        ("missing plane", "ops/dp/public/missing"),
        ("keyless plane", "ops/dp/public/keyless"),
    ] {
        let draft_id = harness
            .create_draft(user_id, case, Default::default())
            .await;
        let discover_id = harness
            .queue_user_discover_in_plane(
                "source/test",
                ":test",
                "squirrels/capture-1",
                data_plane_name,
                draft_id,
                r#"{}"#,
                Ok((
                    spec_fixture(),
                    Discovered {
                        bindings: Vec::new(),
                        linked_collections: Vec::new(),
                    },
                )),
            )
            .await;
        let result = harness.run_queued_discover(discover_id).await;

        assert!(
            matches!(result.job_status, crate::discovers::JobStatus::NoDataPlane),
            "{case}: expected NoDataPlane, got: {:?}",
            result.job_status
        );

        // A NoDataPlane outcome requests an early background Snapshot refresh
        // (see the rationale in `crate::discovers`). Each poll pins a freshly
        // taken Snapshot, so cancellation is attributable to this case alone.
        let snapshot = harness.snapshot_watch.token();
        assert!(
            snapshot.result().unwrap().revoke.is_cancelled(),
            "{case}: expected the NoDataPlane outcome to cancel the Snapshot's revoke token"
        );
    }
}

#[tokio::test]
async fn test_discover_merge_filters_unauthorized_collection() {
    let mut harness =
        TestHarness::init("test_discover_merge_filters_unauthorized_collection").await;

    let user_id = harness.setup_tenant("squirrels").await;

    // The user holds SpecEdit to the drafted capture, but an existing binding
    // targets a collection outside their grants.
    let draft_id = harness
        .create_draft(
            user_id,
            "merge filter",
            draft_catalog(serde_json::json!({
                "captures": {
                    "squirrels/capture-1": {
                        "endpoint": {
                            "connector": { "image": "source/test:test", "config": {} }
                        },
                        "bindings": [
                            { "resource": { "id": "acorns" }, "target": "chipmunks/stolen" }
                        ]
                    }
                }
            })),
        )
        .await;

    let discovered = Discovered {
        bindings: vec![Binding {
            recommended_name: "acorns".to_string(),
            document_schema_json: document_schema(1),
            resource_config_json: r#"{"id": "acorns"}"#.into(),
            key: vec!["/id".to_string()],
            disable: false,
            resource_path: Vec::new(),
            is_fallback_key: false,
            collection_index: 0,
        }],
        linked_collections: Vec::new(),
    };

    // The capture isn't authorized to write its target, which fails the discover.
    let result = harness
        .user_discover(
            "source/test",
            ":test",
            "squirrels/capture-1",
            draft_id,
            r#"{}"#,
            Ok((spec_fixture(), discovered.clone())),
        )
        .await;
    assert!(matches!(
        result.job_status,
        crate::discovers::JobStatus::DiscoverFailed
    ));
    assert_eq!(
        "capture is not write-authorized to the target collections of its bindings: chipmunks/stolen",
        result.errors[0].1
    );

    // Once the capture is authorized, the discover merge retains the binding.
    // Its target is silently filtered from the merge-phase fetch, so the
    // collection is drafted fresh rather than merged with any live spec the
    // user can't read.
    harness
        .add_role_grant("squirrels/", "chipmunks/", models::authz::LegacyTier::Write)
        .await;
    harness.refresh_snapshot().await;

    let result = harness
        .user_discover(
            "source/test",
            ":test",
            "squirrels/capture-1",
            draft_id,
            r#"{}"#,
            Ok((spec_fixture(), discovered)),
        )
        .await;

    assert!(
        result.job_status.is_success(),
        "expected success, got: {:?}",
        result.job_status
    );
    assert!(result.errors.is_empty());
    // The filtered target is drafted as a new collection.
    assert!(
        result
            .draft
            .collections
            .get_by_key(&models::Collection::new("chipmunks/stolen"))
            .is_some(),
        "expected chipmunks/stolen to be drafted fresh: {:?}",
        result.draft
    );
}

#[tokio::test]
async fn test_discover_task_completes_after_draft_deleted() {
    let mut harness = TestHarness::init("test_discover_task_completes_after_draft_deleted").await;
    let user_id = harness.setup_tenant("squirrels").await;

    let draft_id = harness
        .create_draft(user_id, "deleted", Default::default())
        .await;
    let discover_id = harness
        .queue_user_discover(
            "source/test",
            ":test",
            "squirrels/capture",
            draft_id,
            r#"{}"#,
            Ok((spec_fixture(), Default::default())),
        )
        .await;

    // Deleting the draft cascades to its `discovers` row, but not to its task.
    delete_draft(&harness, draft_id).await;
    let mut expect_tasks = task_ids(&harness).await;
    assert!(expect_tasks.contains(&discover_id));
    expect_tasks.retain(|id| *id != discover_id);

    assert_eq!(
        Some(discover_id),
        harness
            .run_automation_task(automations::task_types::DISCOVERS)
            .await
    );
    assert_eq!(expect_tasks, task_ids(&harness).await);
}

#[tokio::test]
async fn test_discover_task_fails_on_database_error() {
    let mut harness = TestHarness::init("test_discover_task_fails_on_database_error").await;
    let user_id = harness.setup_tenant("squirrels").await;

    let draft_id = harness
        .create_draft(user_id, "failed", Default::default())
        .await;
    let discover_id = harness
        .queue_user_discover(
            "source/test",
            ":test",
            "squirrels/capture",
            draft_id,
            r#"{}"#,
            Ok((spec_fixture(), Default::default())),
        )
        .await;

    // Hold an exclusive lock on `discovers`, and poll through a pool with a
    // short lock timeout, so that the discover lookup fails with a database
    // error rather than returning no row.
    let mut locker = harness.pool.begin().await.unwrap();
    sqlx::query("lock table discovers in access exclusive mode")
        .execute(&mut *locker)
        .await
        .unwrap();
    let timeout_pool = sqlx::PgPool::connect_lazy_with(
        (*harness.pool.connect_options())
            .clone()
            .options([("lock_timeout", "100ms")]),
    );

    let executor = crate::DiscoverExecutor {
        handler: harness.discover_handler.clone(),
        snapshot_watch: harness.snapshot_watch.clone(),
    };
    let err = automations::executors::ObjSafe::poll(
        &executor,
        &timeout_pool,
        discover_id,
        None,
        None,
        None,
    )
    .await
    .expect_err("expected the discover lookup to fail");
    assert!(
        format!("{err:#}").contains("lock timeout"),
        "unexpected error: {err:#}"
    );
    locker.rollback().await.unwrap();
}

async fn delete_draft(harness: &TestHarness, draft_id: models::Id) {
    sqlx::query!(
        "delete from drafts where id = $1 returning 1 as \"must_exist: bool\"",
        draft_id as models::Id,
    )
    .fetch_one(&harness.pool)
    .await
    .expect("failed to delete draft");
}

async fn task_ids(harness: &TestHarness) -> Vec<models::Id> {
    sqlx::query_scalar!(
        r#"select task_id as "task_id: models::Id" from internal.tasks order by task_id"#
    )
    .fetch_all(&harness.pool)
    .await
    .expect("failed to query tasks")
}

#[tokio::test]
async fn test_discover_carries_drafted_execution() {
    let mut harness = TestHarness::init("test_discover_carries_drafted_execution").await;
    let user_id = harness.setup_tenant("acmeCo").await;

    let draft = draft_catalog(serde_json::json!({
        "captures": {
            "acmeCo/vmm": {
                "endpoint": {"connector": {"image": "source/test:test", "config": {}}},
                "vmm": true,
                "egress": {"hosts": ["api.acmeco.example"]},
                "bindings": []
            },
            "acmeCo/ordinary": {
                "endpoint": {"connector": {"image": "source/test:test", "config": {}}},
                "bindings": []
            }
        }
    }));
    let draft_id = harness.create_draft(user_id, "two captures", draft).await;
    let discovered = Discovered {
        bindings: vec![Binding {
            recommended_name: String::from("burrows"),
            document_schema_json: document_schema(1),
            resource_config_json: r#"{"id": "burrows"}"#.into(),
            key: vec!["/id".to_string()],
            disable: false,
            resource_path: Vec::new(),
            is_fallback_key: false,
            collection_index: 0,
        }],
        linked_collections: Vec::new(),
    };

    let mut executions = Vec::new();
    for capture in ["acmeCo/vmm", "acmeCo/ordinary"] {
        let result = harness
            .user_discover(
                "source/test",
                ":test",
                capture,
                draft_id,
                r#"{"tail": "shake"}"#,
                Ok((spec_fixture(), discovered.clone())),
            )
            .await;
        assert!(result.job_status.is_success(), "{:?}", result.job_status);

        let model = result
            .draft
            .captures
            .get_by_key(&models::Capture::new(capture))
            .and_then(|row| row.model.as_ref())
            .expect("discovered capture is drafted");
        let start = harness
            .connectors
            .last_discover_start(capture)
            .expect("a Discover request was made");

        executions.push((
            capture,
            model.vmm,
            model.egress.clone(),
            start.execution.map(|execution| *execution),
        ));
    }

    assert_eq!(
        executions,
        vec![
            (
                "acmeCo/vmm",
                true,
                Some(models::Egress {
                    hosts: vec!["api.acmeco.example".to_string()],
                    cidrs: Vec::new(),
                }),
                Some(proto_flow::flow::ConnectorExecution {
                    vmm: true,
                    egress: Some(proto_flow::flow::connector_execution::Egress {
                        hosts: vec!["api.acmeco.example".to_string()],
                        cidrs: Vec::new(),
                    }),
                })
            ),
            ("acmeCo/ordinary", false, None, None),
        ]
    );
}
