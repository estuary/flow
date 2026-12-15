mod common;

const MODEL_YAML: &str = include_str!("transitions.yaml");

// Hostnames of live tasks. Their length isn't significant.
const LIVE_HOSTNAMES: &str = r#"
driver:
  liveCaptures:
    the/capture: { hostname: aaaaaaaaaaaaaaaaaaaaaaaa }
  liveCollections:
    the/derivation: { hostname: bbbbbbbbbbbbbbbbbbbbbbbb }
  liveMaterializations:
    the/materialization: { hostname: ccccccccccccccc }
"#;

// New tasks are assigned hostnames, including those without network ports.
#[test]
fn test_new_tasks_are_assigned_hostnames() {
    let hostnames = run(r#"
driver:
  liveCaptures: null
  liveCollections: null
  liveMaterializations: null
  liveTests: null

test://example/catalog.yaml:
  collections:
    the/collection: { expectPubId: "00:00:00:00:00:00:00:00", projections: { FX: null, FY: null } }
    the/derivation: { expectPubId: "00:00:00:00:00:00:00:00" }
  captures:
    the/capture: { expectPubId: "00:00:00:00:00:00:00:00" }
  materializations:
    the/materialization:
      expectPubId: "00:00:00:00:00:00:00:00"
      bindings: [{ source: the/collection, resource: { schema: table, name: path } }]
  tests:
    the/test: { expectPubId: "00:00:00:00:00:00:00:00" }
"#);
    insta::assert_debug_snapshot!(hostnames);
}

#[test]
fn test_live_tasks_without_hostnames_are_assigned_them() {
    insta::assert_debug_snapshot!(run("{}"));
}

#[test]
fn test_live_hostnames_are_preserved() {
    let update = run(LIVE_HOSTNAMES);

    let reset = run(&format!(
        "{LIVE_HOSTNAMES}{}",
        r#"
test://example/catalog.yaml:
  collections:
    the/derivation: { reset: true }
  captures:
    the/capture: { reset: true }
  materializations:
    the/materialization: { reset: true }
"#
    ));

    // A disabled task isn't validated by its connector and has no ports,
    // but must have its same hostname if it's later re-enabled.
    let disable = run(&format!(
        "{LIVE_HOSTNAMES}{}",
        r#"
test://example/catalog.yaml:
  collections:
    the/derivation: { derive: { shards: { disable: true } } }
  captures:
    the/capture: { shards: { disable: true } }
  materializations:
    the/materialization: { shards: { disable: true } }
"#
    ));

    insta::assert_debug_snapshot!(update);
    assert_eq!(update, reset);
    assert_eq!(update, disable);
}

/// Build the patched fixture, and return the hostname of each built task.
fn run(patch: &str) -> Vec<(String, String)> {
    let outcome = common::run(MODEL_YAML, patch);
    assert!(outcome.errors.is_empty(), "{:?}", outcome.errors);

    let captures = outcome.built_captures.iter().map(|r| {
        let spec = r.spec.as_ref().unwrap();
        (r.capture.to_string(), spec.shard_template.as_ref())
    });
    let derivations = outcome.built_collections.iter().filter_map(|r| {
        let spec = r.spec.as_ref().unwrap().derivation.as_ref()?;
        Some((r.collection.to_string(), spec.shard_template.as_ref()))
    });
    let materializations = outcome.built_materializations.iter().map(|r| {
        let spec = r.spec.as_ref().unwrap();
        (r.materialization.to_string(), spec.shard_template.as_ref())
    });

    captures
        .chain(derivations)
        .chain(materializations)
        .map(|(task, template)| {
            let labels = template.unwrap().labels.as_ref().unwrap();
            let hostname = labels::expect_one(labels, labels::HOSTNAME).unwrap();
            (task, hostname.to_string())
        })
        .collect()
}
