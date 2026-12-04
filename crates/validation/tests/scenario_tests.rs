mod common;

const MODEL_YAML: &str = include_str!("model.yaml");

#[test]
fn test_golden_all_visits() {
    let outcome = common::run(MODEL_YAML, "{}");
    insta::assert_debug_snapshot!(outcome);
}

#[test]
fn test_projection_not_created_for_empty_properties() {
    let fixture = r##"
test://example/catalog.yaml:
  collections:
    testing/schema_with_empty_properties:
      schema:
        type: object
        properties:
          id: { type: string }
          "": { type: string }
          a:
            type: object
            properties:
              "": { type: string }
        required: [id]
      key: [/id]

driver:
  dataPlanes:
    "1d:1d:1d:1d:1d:1d:1d:1d": {}
"##;

    let outcome = common::run(fixture, "{}");
    // Expect not to see any projections for the empty properties
    insta::assert_debug_snapshot!(outcome);
}

#[test]
fn connector_validation_is_skipped_when_shards_are_disabled() {
    let outcome = common::run(include_str!("validation_skipped_when_disabled.yaml"), "{}");
    // Expect placeholder validation occurred and built task shards are disabled.
    insta::assert_debug_snapshot!(outcome);
}

#[test]
fn test_collection_schema_contains_flow_document() {
    let fixture = r##"
test://example/catalog.yaml:
  collections:
    testing/collection-with-flow-document:
      key: [/id]
      schema:
        type: object
        properties:
          id: {type: string}
          flow_document: {type: object}
        required: [id]

driver:
  dataPlanes:
    "1d:1d:1d:1d:1d:1d:1d:1d": {}
"##;

    // Expect an implicit projection isn't created for `/flow_document`,
    // while its default projection to the document root is present.
    let outcome = common::run(fixture, "{}");
    insta::assert_debug_snapshot!(outcome);
}

#[test]
fn disabled_bindings_are_ignored() {
    let outcome = common::run(include_str!("disabled_bindings_are_ignored.yaml"), "{}");
    insta::assert_debug_snapshot!(outcome);
}

#[test]
fn test_database_round_trip() {
    let mut outcome = common::run(MODEL_YAML, "{}");

    // Collapse `errors_draft` into `errors`, as they use the same DB table.
    outcome.errors.extend(outcome.errors_draft.drain(..));

    // Round-trip source and built tables through the database, verifying equality.
    let db = rusqlite::Connection::open(":memory:").unwrap();
    tables::persist_tables(&db, &outcome.as_tables()).unwrap();

    let mut reloaded = common::Outcome::default();
    tables::load_tables(&db, reloaded.as_tables_mut().as_mut_slice()).unwrap();

    reloaded.errors_draft.clear(); // Loaded twice.

    let original = format!("{outcome:#?}");
    let recovered = format!("{reloaded:#?}");

    if original != recovered {
        std::fs::write("ORIGINAL", original).unwrap();
        std::fs::write("RECOVERED", recovered).unwrap();
        panic!(
            "database round trip: original & restored tables are different! Wrote ORIGINAL & RECOVERED for debugging"
        );
    }
}

#[test]
fn test_invalid_collection_names_prefixes_and_duplicates() {
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/catalog.yaml:
  collections:
    testing/good: &spec
      schema: test://example/int-string.schema
      key: [/int]

    "": *spec
    testing/bad name: *spec
    testing/bad!name: *spec

    # We require a sequence of non-empty tokens, separated by exactly one '/'.
    testing/bad//name: *spec
    testing/bad/name/: *spec
    /testing/bad/name: *spec

    # Invalid prefix of testing/int-string & others.
    testing: *spec

    # Illegal duplicates under naming collation.
    testing/int-sTRinG: *spec
    testing/Int-Halve: *spec

driver:
  storageMappings: null
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_invalid_partition_names_and_duplicates() {
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/int-string:
  collections:
    testing/int-string:
      projections:
        good: &spec
          location: /bit
          partition: true

        "": *spec
        inv alid: *spec
        inv!alid: *spec
        inv/alid: *spec

        # Illegal duplicates under collation.
        INT: /int
        bIt: /bit

        # Attempt to re-map a canonical projection.
        str: /int
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_invalid_transform_names_and_duplicates() {
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/int-reverse:
  collections:
    testing/int-reverse:
      derive:
        transforms:
          - name: reverseIntString
            source: &source
              name: testing/int-string
            shuffle: any
          - name: ""
            source: *source
            shuffle: any
          - name: inv alid
            source: *source
            shuffle: any
          - name: inv!alid
            source: *source
            shuffle: any
          - name: inv/alid
            source: *source
            shuffle: any
          # Illegal duplicate under collation.
          - name: reVeRsEIntString
            source: *source
            shuffle: any
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_invalid_capture_names_and_duplicates() {
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/catalog.yaml:
  import:
    - test://example/captures
test://example/captures:
  captures:
    good: &spec
      endpoint:
        connector: &config
          image: an/image
          config:
            some: thing
      bindings: []

    #"": *spec
    bad name: *spec
    bad!name: *spec

    # We require a sequence of non-empty tokens, separated by exactly one '/'.
    bad//name: *spec
    bad/name/: *spec
    /bad/name: *spec

    # Invalid prefix of testing/some-source.
    testing: *spec

    # Illegal duplicates under naming collation.
    testing/some-source: *spec
    testing/SoMe-source: *spec

driver:
  storageMappings: null
  captures:
    good: &connector
      connectorType: IMAGE
      config: *config
      bindings: []
    testing: *connector
    testing/SoMe-source: *connector
    testing/some-source: *connector
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_invalid_materialization_names_and_duplicates() {
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/catalog.yaml:
  import:
    - test://example/materializations
test://example/materializations:
  materializations:
    good: &spec
      endpoint:
        connector: &config
          image: an/image
          config:
            some: thing
      bindings: []

    #"": *spec
    bad name: *spec
    bad!name: *spec

    # We require a sequence of non-empty tokens, separated by exactly one '/'.
    bad//name: *spec
    bad/name/: *spec
    /bad/name: *spec

    # Invalid prefix of testing/some-source.
    testing: *spec

    # Illegal duplicates under naming collation.
    testing/some-target: *spec
    testing/SoMe-target: *spec
driver:
  storageMappings: null
  materializations:
    good: &connector
      connectorType: IMAGE
      config: *config
      bindings: []
    testing: *connector
    testing/SoMe-target: *connector
    testing/some-target: *connector
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_invalid_test_names_and_duplicates() {
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/catalog.yaml:
  tests:
    testing/good: &spec
      - verify:
          collection: testing/int-string
          documents: []

    "": *spec
    testing/bad name: *spec
    testing/bad!name: *spec

    # We require a sequence of non-empty tokens, separated by exactly one '/'.
    testing/bad//name: *spec
    testing/bad/name/: *spec
    /testing/bad/name: *spec

    # Invalid prefix of testing/test & others.
    testing: *spec

    # Illegal duplicate under naming collation.
    testing/TeSt: *spec

driver:
  storageMappings: null
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_cross_entity_name_prefixes_and_duplicates() {
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/catalog.yaml:

  collections:
    testing/b/1: &collection_spec
      schema: test://example/int-string.schema
      key: [/int]

    testing/b/3/suffix: *collection_spec
    testing/b/2: *collection_spec

  materializations:
    testing/b/2: &materialization_spec
      endpoint:
        connector:
          image: an/image
          config: { a: config }
      bindings: []

    testing/b/1/suffix: *materialization_spec
    testing/b/3: *materialization_spec
    testing/b/4: *materialization_spec

  captures:
    testing/b/3: &capture_spec
      endpoint:
        connector:
          image: an/image
          config: { a: config }
      bindings: []

    testing/b/1: *capture_spec
    testing/b/2/suffix: *capture_spec
    testing/b/5/suffix: *capture_spec

  tests:
    testing/b/5: &test_spec
      - verify:
          collection: testing/int-string
          documents: []

    testing/b/4/suffix: *test_spec

driver:
  storageMappings: null

  captures:
    testing/b/1: &connector
      connectorType: IMAGE
      config:
        image: an/image
        config: { a: config }
      bindings: []
    testing/b/2/suffix: *connector
    testing/b/3: *connector
    testing/b/5/suffix: *connector

  materializations:
    testing/b/1/suffix: *connector
    testing/b/2: *connector
    testing/b/3: *connector
    testing/b/4: *connector

"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_transform_source_not_found() {
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/int-halve:
  collections:
    testing/int-halve:
      derive:
        transforms:
          - name: halveIntString
            source: testinG/Int-String
            shuffle:
              key: [/foo, /bar]
          - name: halveSelf
            source: wildly/off/name
            shuffle: any
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_capture_target_not_found() {
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/int-string-captures:
  captures:
    testing/s3-source:
      bindings:
        - target: testiNg/int-strinK
          resource:
            _meta:
              path: [a, stream]
            stream: a-stream
        - target: wildly/off/name
          resource: { stream: v2-stream }
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_capture_missing_resource_path() {
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/int-string-captures:
  captures:
    testing/s3-source:
      bindings:
        - target: testing/int-string
          resource: {}

        - target: testing/int-string.v2
          resource: {}

driver:
  captures:
    testing/s3-source:
      bindings:
        - resourcePath: []
        - resourcePath: [target, one]
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_capture_duplicates() {
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/int-string-captures:
  captures:
    testing/s3-source:
      bindings:
        - target: testing/int-string
          resource: {}

          # Duplicated resource path (disallowed).
        - target: testing/int-string.v2
          resource: {}

          # Duplicated disabled resource path (disallowed).
        - target: testing/int-string.v2
          resource: {_meta: {path: [target, one]}}
          disable: true

          # Duplicated collection (okay).
        - target: testing/int-string
          resource: {}

driver:
  captures:
    testing/s3-source:
      bindings:
        - resourcePath: [target, one]
        - resourcePath: [target, one]
        - resourcePath: [target, two]
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_materialization_missing_resource_paths() {
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/db-views:
  materializations:
    testing/db-views:
      bindings:
        - source: testing/int-string
          resource: {}
        - source: testing/int-string.v2
          resource: {}

driver:
  materializations:
    testing/db-views:
      bindings:
        - constraints: {int: { type: 4, reason: "optional" }}
          resourcePath: [target, one]
        - constraints: {int: { type: 4, reason: "optional" }}
          resourcePath: []
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_materialization_resource_annotations() {
    // The connector's resource schema has `x-collection-name` but neither
    // `x-schema-name` nor `x-delta-updates`, so `targetNaming`,
    // `source.deltaUpdates`, and `source.targetNaming: withSchema` all fail.
    let missing_annotations = common::run_errors(
        MODEL_YAML,
        r#"
test://example/db-views:
  materializations:
    testing/db-views:
      targetNaming: { strategy: singleSchema, schema: the_schema }
      source:
        capture: testing/s3-source
        deltaUpdates: true
        targetNaming: withSchema

driver:
  materializations:
    testing/db-views:
      resourceConfigSchema:
        type: object
        properties:
          table: { type: string, x-collection-name: true }
"#,
    );
    // A resource schema without `x-collection-name` can't be used at all.
    let missing_collection_name = common::run_errors(
        MODEL_YAML,
        r#"
test://example/db-views:
  materializations:
    testing/db-views:
      source: testing/s3-source

driver:
  materializations:
    testing/db-views:
      resourceConfigSchema:
        type: object
        properties:
          table: { type: string }
"#,
    );
    // A disabled materialization doesn't run its connector,
    // and has no Spec to check against.
    let disabled = common::run_errors(
        MODEL_YAML,
        r#"
test://example/db-views:
  materializations:
    testing/db-views:
      targetNaming: { strategy: singleSchema, schema: the_schema }
      source:
        capture: testing/s3-source
        deltaUpdates: true
      shards:
        disable: true

driver:
  materializations:
    testing/db-views:
      resourceConfigSchema:
        type: object
        properties:
          table: { type: string }
"#,
    );
    insta::assert_debug_snapshot!((missing_annotations, missing_collection_name, disabled));
}

#[test]
fn test_materialization_duplicates() {
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/db-views:
  materializations:
    testing/db-views:
      bindings:
        - source: testing/int-string
          resource: {}

        # Duplicated resource path (disallowed).
        - source: testing/int-string.v2
          resource: {}

        # Duplicated disabled resource path (disallowed).
        - source: testing/int-string.v2
          resource: {_meta: {path: [target, one]}}
          disable: true

        # Duplicated collection (okay).
        - source: testing/int-string
          resource: {}

driver:
  materializations:
    testing/db-views:
      bindings:
        - constraints: {int: { type: 4, reason: "optional" }}
          resourcePath: [target, one]
        - constraints: {int: { type: 4, reason: "optional" }}
          resourcePath: [target, one]
        - constraints: {int: { type: 4, reason: "optional" }}
          resourcePath: [target, two]
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_materialization_constraints_on_excluded_fields() {
    let outcome = common::run(
        include_str!("materialization_constraints_on_excluded_fields.yaml"),
        "{}",
    );
    // Expect no "naughty_" fields were selected.
    insta::assert_debug_snapshot!(outcome);
}

/// Tests a scenario where a collection spec contains an incomplete
/// `flow://write-schema` definition. This has been observed with users using
/// flowctl, and resulted in a super confusing error message. This now asserts
/// that an inlined write schema definition should always get overwritten by the
/// actual write schema, assuming it's actually referenced.
#[test]
fn test_collection_inlined_write_schema_overwrite() {
    let outcome = common::run(
        r##"
        test://example/catalog.yaml:
          collections:
            testing/with/writeSchema/ref:
              writeSchema:
                type: object
                properties:
                  id: { type: string }
                required: [id]
              readSchema:
                $defs:
                  'flow://write-schema':
                    type: object
                    properties:
                      id:
                        const: "this def should be overwritten prior to validation"
                allOf:
                  - $ref: flow://write-schema
                  - $ref: flow://inferred-schema
              key: [ /id ]
        driver:
          dataPlanes:
            "1d:1d:1d:1d:1d:1d:1d:1d": {}
        "##,
        "{}",
    );

    // If we failed to overwrite the write schema def, then validation would
    // fail because the inlined def does not contain the `$id` property.
    assert!(
        outcome.errors.is_empty(),
        "expected no errors, got: {:?}",
        outcome.errors
    );
    assert!(
        outcome.errors_draft.is_empty(),
        "expected no draft errors, got: {:?}",
        outcome.errors_draft
    );
}

#[test]
fn test_schema_fragment_not_found() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-string:
  collections:
    testing/int-string:
      schema: test://example/int-string.schema#/not/found

    testing/int-string-rw:
      writeSchema: test://example/int-string.schema#/also/not/found
      readSchema:
        type: object
        properties:
          missing:
            $ref: test://example/int-string-len.schema#DoesNotExist
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_keyed_location_pointer_is_malformed() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-string:
  collections:
    testing/int-string:
      key: [int]
      projections:
        Int: int
        DoubleSlash: /double//slash
        InvalidEscape: /an/esc~ape
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_keyed_location_wrong_type() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-string.schema:
  properties:
    int: { type: [number, object] }
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_keyed_location_read_write_types_differ() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"

test://example/int-string:
  collections:
    testing/int-string:
      schema: null

      readSchema:
        type: object
        properties:
          int: { type: integer }
          bit: { type: boolean }
          str: { type: string }
        required: [int, bit]

      writeSchema:
        type: object
        properties:
          int: { type: string }
          bit: { type: string }
        required: [int, bit]

test://example/int-string-tests: null # Extra errors we don't care about.
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_unknown_locations() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-string:
  collections:
    testing/int-string:
      key: [/int, /unknown/key]
      projections:
        Unknown: /unknown/projection

test://example/int-halve:
  collections:
    testing/int-halve:
      derive:
        transforms:
          - name: halveIntString
            source: testing/int-string-rw
            shuffle:
              key: [/len, /int, /unknown/shuffle]
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_shuffle_key_length_mismatch() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-halve:
  collections:
    testing/int-halve:
      derive:
        transforms:
          - name: halveIntString
            source: testing/int-string-rw
            shuffle:
              key: [/len]
          - name: halveSelf
            source: testing/int-halve
            shuffle:
              key: [/len, /int]
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_shuffle_key_types_mismatch() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-halve:
  collections:
    testing/int-halve:
      derive:
        transforms:
          - name: halveIntString
            source: testing/int-string-rw
            shuffle:
              key: [/int, /str]
          - name: halveSelf
            source: testing/int-halve
            shuffle:
              key: [/str, /int]
        shuffleKeyTypes: [integer, boolean]
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_shuffle_needs_explicit_types() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-halve:
  collections:
    testing/int-halve:
      derive:
        transforms:
          - name: halveIntString
            source: testing/int-string-rw
            shuffle:
              lambda: {the: lambda}
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_collection_key_empty() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-string:
  collections:
    testing/int-string:
      key: []
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_collection_limits() {
    let long_name = format!(
        "testing/{}",
        "n".repeat(validation::MAX_CATALOG_NAME_LEN - "testing/".len() + 1)
    );
    let long_key = vec!["/int"; validation::MAX_KEY_COMPONENTS + 1].join(", ");
    let long_ptr = format!("/{}", "p".repeat(validation::MAX_KEY_PTR_LEN));
    let long_description = "d".repeat(validation::MAX_SCHEMA_LEN);

    let errors = common::run_errors(
        &MODEL_YAML,
        &format!(
            r#"
test://example/int-string:
  collections:
    testing/int-string:
      key: [{long_key}]
    testing/int-string-rw:
      key: [/int, {long_ptr}]
    {long_name}:
      schema: test://example/int-string.schema
      key: [/int]
    testing/long-schema:
      writeSchema:
        description: {long_description}
        type: object
        properties: {{ int: {{ type: integer }} }}
        required: [int]
      readSchema: test://example/int-string.schema
      key: [/int]
"#
        ),
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_shuffle_key_empty() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-reverse:
  collections:
    testing/int-reverse:
      derive:
        transforms:
          - name: reverseIntString
            source: testing/int-string
            shuffle: {key: []}
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_partition_selections() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-halve:
  collections:
    testing/int-halve:
      derive:
        transforms:
          - name: halveIntString
            source:
              name: testing/int-string-rw
              partitions:
                include:
                  bit: [true, 42, ""]
                  Int: [15, true]
                  Unknown: ["whoops"]
                exclude:
                  bit: [false, "a string"]
                  Int: [false, "", 16]
                  AlsoUnknown: ["whoops"]
            shuffle:
              key: [/len, /str]
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_partition_not_defined_in_write_schema() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-string:
  collections:
    testing/int-string-rw:
      projections:
        Len:
          location: /len
          partition: true
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_key_not_defined_in_write_schema() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-string:
  collections:
    testing/int-string-rw:
      # /len is present in the read but not write schema.
      key: [/int, /len, /missing-in-read-and-write-schemas]
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_shape_inspections() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-string-len.schema:
  properties:
    int:
      reduce: { strategy: set }
    str:
      reduce: { strategy: sum }
"#,
    );
    insta::assert_debug_snapshot!(errors);

    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-string-len.schema:
  redact: { strategy: block }
  properties:
    int:
      redact: { strategy: block }
    str:
      redact: { strategy: sha256 }
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_schema_reference_verification() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-string-len.schema:
  $ref: test://example/int-string.schema#/whoops
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_materialization_source_not_found() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/db-views:
  materializations:
    testing/db-views:
      bindings:
        - source: testiNg/int-strinK
          resource:
            _meta:
              path: [the, table]
            table: the_table
        - source: wildly/off/name
          resource: { table: other_table }
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_materialization_field_errors() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/webhook-deliveries:
  materializations:
    testing/webhook/deliveries:
      bindings:
        # Included only to maintain proper ordering of driver fixture.
        - source: testing/int-string
          resource: { fixture: one }

        - source: testing/int-halve
          resource: { fixture: two }
          fields:
            require:
              biT: {} # Unknown.
              Len: {} # OK.
            exclude:
              - BiTT # Unknown.
              - WildlyOffName # Also unknown.
            recommended: false

test://example/db-views:
  materializations:
    testing/db-views:
      bindings:
        - source: testing/int-string
          resource: { table: the_table }
          fields:
            require:
              str: {} # Both required and excluded.
            exclude:
              - str
            recommended: true
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_capture_driver_returns_error() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
driver:
  captures:
    testing/s3-source:
      error: "A driver error!"
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_derive_driver_returns_error() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
driver:
  derivations:
    testing/int-halve:
      error: "A driver error!"
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_materialization_driver_returns_error() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
driver:
  materializations:
    testing/webhook/deliveries:
      bindings: []
      error: "A driver error!"
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_materialization_driver_unknown_constraint() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
driver:
  materializations:
    testing/webhook/deliveries:
      bindings:
        - constraints:
            flow_document: { type: 1, reason: "location required" }
            int: { reason: "other whoops" }
          resourcePath: [tar!get, one]
          typeOverride: 98
        - constraints:
            Root: { type: 1, reason: "location required" }
            str: { reason: "whoops" }
          resourcePath: [tar!get, two]
          typeOverride: 99
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_materialization_driver_conflicts() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"

test://example/db-views:
  materializations:
    testing/db-views:
      bindings:
        - source: testing/int-string
          resource: { table: the_table }
          fields:
            require:
              str: {}
            exclude:
              - bit
              - Int
            recommended: true

driver:
  materializations:
    testing/db-views:
      bindings:
        - constraints:
            # Note 6 (field unsatisfiable) has no effect in this test
            # because there isn't a live specification mock.
            # We have separate coverage of this within (newer) field selection tests.
            flow_document: { type: 2, reason: "location required" }
            Int: { type: 2, reason: "location required" }
            int: { type: 5, reason: "field forbidden" }
            str: { type: 5, reason: "field forbidden" }
            bit: { type: 1, reason: "field required" }
            Unknown: { type: 1, reason: "whoops" }
          resourcePath: [tar!get]
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_invalid_group_by_field() {
    // Create a new test with a non-scalar group_by
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/webhook-deliveries:
  materializations:
    testing/webhook/deliveries:
      bindings:
        - source: testing/int-string
          resource: { fixture: one }
          fields:
            recommended: true
            groupBy:
              - flow_document
        - source: testing/int-halve
          resource: { fixture: two }
          fields:
            recommended: false
            groupBy:
              - Unknown
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_test_step_unknown_collection() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-string-tests:
  tests:
    testing/test:
      - ingest:
          collection: testinG/Int-strin
          documents: []
      - verify:
          collection: wildly/Off/Name
          documents: []
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_test_step_ingest_schema_error() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-string-tests:
  tests:
    testing/test:
      - ingest:
          collection: testing/int-string
          documents:
            - {int: 42, str_whoops: "string A", bit: true}
            - {int: 52, str_whoops: "string B", bit: true}
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_test_step_verify_key_order() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-string-tests:
  tests:
    testing/test:
      - verify:
          collection: testing/int-string
          documents: [{int: 52}, {int: 62}, {int: 42}]
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_test_step_verify_selector() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-string-tests:
  tests:
    testing/test:
      - verify:
          collection:
            name: testing/int-string
            partitions:
              include:
                bit: [true, 42, ""]
                Int: [15, true]
                Unknown: ["whoops"]
              exclude:
                bit: [false, "a string"]
                Int: [false, "", 16]
                AlsoUnknown: ["whoops"]
          documents: []
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_materialization_selector() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/db-views:
  materializations:
    testing/db-views:
      bindings:
        - source:
            name: testing/int-string
            partitions:
              include:
                bit: [true, 42, ""]
                Int: [15, true]
                Unknown: ["whoops"]
              exclude:
                bit: [false, "a string"]
                Int: [false, "", 16]
                AlsoUnknown: ["whoops"]
          resource: { table: the_table }
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_invalid_and_duplicate_storage_mappings() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
driver:
  storageMappings:
    testing/:
      # Exact match of a mapping.
      stores: &stores [{provider: S3, bucket: alternate-data-bucket}]
    recoverY/:
      # Prefix of another mapping.
      stores: *stores
    Not-Matched/foobar/:
      # Another mapping is a prefix of this.
      stores: *stores

    "": {stores: *stores}
    "bad space": {stores: *stores}
    "bad!punctuation/": {stores: *stores}
    missingSlash: {stores: *stores}
    double//slash/: {stores: *stores}
    "/leading/Slash/": {stores: *stores}
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_storage_mappings_not_found() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
driver:
  storageMappings:
    testing/: null
    TestinG/:
      stores: [{provider: S3, bucket: data-bucket}]
      recoveryStores: [{provider: GCS, bucket: recovery-bucket, prefix: some/ }]
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_storage_mappings_without_prefix() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
driver:
  storageMappings:
    "":
      # This is allowed, and matches for all journals and tasks.
      stores: [{provider: S3, bucket: a-bucket}]
      recoveryStores: [{provider: S3, bucket: a-bucket}]
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_collection_schema_string() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/catalog.yaml:
  import:
    - test://example/string-schema

test://example/string-schema:
  collections:
    testing/string-schema:
      schema: {type: string}
      key: ['']
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_non_canonical_schema_ref() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-halve:
  collections:
    testing/int-halve:
      # Switch from directly naming the (non-canonical) schema
      # to instead $ref'ing it from an inline schema.
      # This is disallowed; we only support $ref's of canonical URIs
      # (as it's not possible to bundle non-canonical $ref's).
      schema:
        $ref: test://example/int-string-len.schema
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_derivation_not_before_after_ordering() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-halve:
  collections:
    testing/int-halve:
      derive:
        transforms:
          - name: halveIntString
            shuffle: { key: [/len, /str] }
            source:
              name: testing/int-string-rw
              notBefore: 2020-03-06T03:02:01Z
              notAfter:  2019-03-06T03:02:01Z
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_materialization_not_before_after_ordering() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/webhook-deliveries:
  materializations:
    testing/webhook/deliveries:
      bindings:
        - source:
            name: testing/int-string
            notBefore: 2017-03-03T03:02:01Z
            notAfter:  2016-03-03T03:02:01Z
          resource: { fixture: one }
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_test_not_before_after() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-string-tests:
  tests:
    testing/test:
      - verify:
          collection:
            name: testing/int-string
            notBefore: 2017-03-03T03:02:01Z
            notAfter: 2019-03-06T09:30:02Z
          documents: []
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_custom_files_errors() {
    // `testing/int-reverse` and `testing/from-array-key` don't use the V2
    // runtime, which `files` require, even if they're only a manifest and
    // entry. Without a legacy `module`, `testing/int-reverse` can't have
    // `dependencies`, and its `config` isn't an object.
    // `testing/int-halve` lists neither its manifest nor its entry, which is
    // how a project bootstraps, and its `config` has reserved properties.
    // None of their directories, the final components of their names, is a
    // Python identifier.
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-reverse:
  collections:
    testing/int-reverse:
      derive:
        using:
          typescript: null
          python:
            files:
              pyproject.toml: ""
              int-reverse/__init__.py: "class Derivation: pass\n"
              lib//double.py: "x = 1"
              ../escape.py: "x = 1"
              .venv/lib.py: "x = 1"
              flow_generated/sneaky.py: "x = 1"
            dependencies: { httpx: ">=0.27" }
            config: 42
            # `spec` also requires the V2 runtime, and its schemas must compile.
            spec:
              configSchema: { type: object, properties: { a: { type: string, pattern: '(' } } }

test://example/int-halve:
  collections:
    testing/int-halve:
      derive:
        using:
          typescript: null
          python:
            files: {}
            config: { _python: {}, sops: {} }
        shards:
          flags:
            enable-runtime-v2: "true"

test://example/from-array-key:
  collections:
    testing/from-array-key:
      derive:
        using:
          sqlite: null
          python:
            files:
              pyproject.toml: ""
              from-array-key/__init__.py: "class Derivation: pass\n"
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_custom_legacy_modules_are_built_as_authored() {
    // A legacy `module` is built as the `{module}` configuration, and its model
    // is unchanged. Of the files which the V1 runtime's `dev` image generates,
    // only those under `flow_generated/` are kept. A legacy `module`
    // may not be mixed with `files`, `config`, or `spec`. Its `dependencies`
    // are built as authored.
    let outcome = common::run(
        &MODEL_YAML,
        r#"
test://example/int-reverse:
  collections:
    testing/int-reverse:
      derive:
        using:
          typescript: null
          python:
            module: "class Derivation: pass\n"
            dependencies: { httpx: ">=0.27" }

test://example/int-halve:
  collections:
    testing/int-halve:
      derive:
        using:
          typescript: null
          python:
            module: "class Derivation: pass\n"
            files: { pyproject.toml: "" }
            config: { a: 1 }
            spec: { configSchema: { type: object } }
            dependencies: { httpx: ">=0.27" }
        shards:
          flags:
            enable-runtime-v2: "true"

driver:
  derivations:
    testing/int-reverse:
      config:
        image: ghcr.io/estuary/derive-python:dev
        config:
          module: "class Derivation: pass\n"
          dependencies: { httpx: ">=0.27" }
      generatedFiles:
        test://example/flow_generated/python/testing/int_reverse/__init__.py: types
        test://example/pyproject.toml: master-era manifest
        test://example/pyrightconfig.json: editor configuration
"#,
    );
    let legacy = outcome
        .built_collections
        .iter()
        .find(|row| row.collection.as_str() == "testing/int-reverse")
        .unwrap();

    insta::assert_debug_snapshot!((
        &outcome.errors,
        &legacy.model_fixes,
        &legacy
            .model
            .as_ref()
            .unwrap()
            .derive
            .as_ref()
            .unwrap()
            .using,
        legacy
            .validated
            .as_ref()
            .unwrap()
            .generated_files
            .keys()
            .collect::<Vec<_>>(),
    ));
}

#[test]
fn test_invalid_advertised_network_ports() {
    // Ports which an image advertises are held to the same rule as those which
    // a custom connector declares. They're also checked to fit in a u16.
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
driver:
  captures:
    testing/s3-source:
      networkPorts:
        - { number: 0 }
        - { number: 49092, public: true }
        - { number: 65536 }
        - { number: 567, public: true }
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_python_capture_builds() {
    // The built configuration carries the model's files, config, and spec.
    // An absent `resourceConfigSchema` is the connector's to default.
    // The built spec has the network ports which the model declares.
    // The driver's image advertises port 9999, which isn't built.
    // Generated files outside `flow_generated/` are dropped, as is
    // a starter of a listed file which exists.
    let outcome = common::run(
        &MODEL_YAML,
        r#"
test://example/int-string-captures:
  captures:
    testing/source_acme:
      endpoint:
        python:
          files:
            pyproject.toml: "[project]\n"
            source_acme/__init__.py: "class Connector: pass\n"
          config:
            greeting: Hello
          spec:
            configSchema:
              type: object
              properties:
                greeting: { type: string, default: Howdy }
            networkPorts:
              "8080": { protocol: h2, public: true }
              "9000": {}
      bindings:
        - target: testing/int-string
          resource: { name: greetings }

driver:
  captures:
    testing/source_acme:
      connectorType: IMAGE
      config:
        image: ghcr.io/estuary/capture-python:stable
        config:
          greeting: Hello
          _python:
            files:
              pyproject.toml: "[project]\n"
              source_acme/__init__.py: "class Connector: pass\n"
            spec:
              configSchema:
                $id: test://example/int-string-captures?ptr=/captures/testing~1source_acme/endpoint/python/spec/configSchema
                type: object
                properties:
                  greeting: { type: string, default: Howdy }
              networkPorts:
                "8080": { protocol: h2, public: true }
                "9000": {}
      bindings:
        - resourcePath: [greetings]
      networkPorts:
        - { number: 9999, public: true }
      generatedFiles:
        test://example/flow_generated/python/testing/source_acme/__init__.py: "generated"
        test://example/source_acme/__init__.py: "overwritten"
        test://example/.git/hooks/pre-commit: "planted"
"#,
    );
    assert!(outcome.errors.is_empty(), "{:?}", outcome.errors);

    let built = outcome
        .built_captures
        .iter()
        .find(|row| row.capture.as_str() == "testing/source_acme")
        .unwrap();
    let spec = built.spec.as_ref().unwrap();
    let config: serde_json::Value = serde_json::from_slice(&spec.config_json).unwrap();
    let generated: Vec<&String> = built
        .validated
        .as_ref()
        .unwrap()
        .generated_files
        .keys()
        .collect();

    insta::assert_json_snapshot!((config, generated, &spec.network_ports));
}

#[test]
fn test_python_capture_errors() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-string-captures:
  captures:
    testing/source_acme:
      endpoint:
        python:
          files:
            pyproject.toml: "[project]\n"
            # A listed lock is the user's own, and is allowed.
            uv.lock: "version = 1\n"
            .venv/lib.py: "x = 1"
            flow_generated/python/sneaky.py: "x = 1"
            flow_generated: "x = 1"
            ../escape.py: "x = 1"
          config:
            _python: { capture: sneaky }
            sops: { mac: whoops }
          spec:
            configSchema: { type: object, properties: { a: { type: string, pattern: '(' } } }
            resourceConfigSchema: { type: not-a-type }
            # Port 0 and the port of flow-connector-init are invalid.
            networkPorts: { "0": {}, "49092": {}, "8080": {} }
      bindings: []
    # Python captures run only on the V2 runtime. A Python task's directory,
    # the final component of its name, must be a Python identifier.
    testing/source-other:
      endpoint:
        python:
          config: [not, an, object]
      bindings: []
      shards:
        flags: { enable-runtime-v2: "false" }
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_python_materialization_builds() {
    // The built configuration carries the model's files, config, and spec.
    // An absent `configSchema` is the connector's to default.
    // The built spec has the network ports which the model declares.
    // The driver's image advertises port 9999, which isn't built.
    // Generated files outside `flow_generated/` are dropped, as is
    // a starter of a listed file which exists.
    let outcome = common::run(
        &MODEL_YAML,
        r#"
test://example/db-views:
  materializations:
    testing/materialize_acme:
      endpoint:
        python:
          files:
            pyproject.toml: "[project]\n"
            materialize_acme/__init__.py: "class Materialization: pass\n"
          config:
            greeting: Hello
          spec:
            resourceConfigSchema:
              type: object
              properties:
                table: { type: string, x-collection-name: true }
            networkPorts:
              "8443": { public: true }
      bindings:
        - source: testing/int-string
          resource: { table: greetings }
      shards:
        flags: { enable-runtime-v2: "true" }

driver:
  materializations:
    testing/materialize_acme:
      connectorType: IMAGE
      config:
        image: ghcr.io/estuary/materialize-python:stable
        config:
          greeting: Hello
          _python:
            files:
              pyproject.toml: "[project]\n"
              materialize_acme/__init__.py: "class Materialization: pass\n"
            spec:
              resourceConfigSchema:
                $id: test://example/db-views?ptr=/materializations/testing~1materialize_acme/endpoint/python/spec/resourceConfigSchema
                type: object
                properties:
                  table: { type: string, x-collection-name: true }
              networkPorts:
                "8443": { public: true }
      bindings:
        - constraints:
            flow_document: { type: 2, reason: "location required" }
            int: { type: 3, reason: "recommended" }
          resourcePath: [greetings]
      networkPorts:
        - { number: 9999, public: true }
      generatedFiles:
        test://example/flow_generated/python/testing/materialize_acme/__init__.py: "generated"
        test://example/materialize_acme/__init__.py: "overwritten"
        test://example/.git/hooks/pre-commit: "planted"
"#,
    );
    assert!(outcome.errors.is_empty(), "{:?}", outcome.errors);

    let built = outcome
        .built_materializations
        .iter()
        .find(|row| row.materialization.as_str() == "testing/materialize_acme")
        .unwrap();
    let spec = built.spec.as_ref().unwrap();
    let config: serde_json::Value = serde_json::from_slice(&spec.config_json).unwrap();
    let generated: Vec<&String> = built
        .validated
        .as_ref()
        .unwrap()
        .generated_files
        .keys()
        .collect();

    insta::assert_json_snapshot!((config, generated, &spec.network_ports));
}

#[test]
fn test_python_materialization_errors() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/db-views:
  materializations:
    testing/materialize_acme:
      endpoint:
        python:
          files:
            pyproject.toml: "[project]\n"
            # A listed lock is the user's own, and is allowed.
            uv.lock: "version = 1\n"
            .venv/lib.py: "x = 1"
            flow_generated/python/sneaky.py: "x = 1"
            flow_generated: "x = 1"
            ../escape.py: "x = 1"
          config:
            _python: { materialization: sneaky }
            sops: { mac: whoops }
          spec:
            configSchema: { type: object, properties: { a: { type: string, pattern: '(' } } }
            resourceConfigSchema: { type: not-a-type }
      bindings: []
      shards:
        flags: { enable-runtime-v2: "true" }
    # Python materializations run only on the V2 runtime.
    testing/materialize-other:
      endpoint:
        python:
          config: [not, an, object]
      bindings: []
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_invalid_generated_file_url() {
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
driver:
  derivations:
    testing/from-array-key:
      generatedFiles:
        "this is not a URL! ": generated content
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_generated_file_outside_project() {
    // The derivation's project root is `test://example`.
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
driver:
  derivations:
    testing/from-array-key:
      generatedFiles:
        test://example/flow_generated/ok.sql: generated content
        test://example-other/outside.sql: generated content
        test://elsewhere/outside.sql: generated content
        test://example/x%2F..%2F..%2Fescape.sql: generated content
        test://example/x%2e%2e/%2E%2E/escape.sql: generated content
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_collection_inferred_schema_is_unchanged() {
    let outcome = common::run(include_str!("schema_inference.yaml"), "{}");
    insta::assert_debug_snapshot!(outcome);
}

#[test]
fn test_collection_inferred_schema_is_updated() {
    let outcome = common::run(
        include_str!("schema_inference.yaml"),
        r#"
test://example/catalog.yaml:
  collections:
    testing/foobar:
      readSchema:
        $defs: null
    "#,
    );
    insta::assert_debug_snapshot!(outcome);
}

#[test]
fn test_collection_inferred_schema_wrong_generation() {
    let outcome = common::run(
        include_str!("schema_inference.yaml"),
        r#"
driver:
  liveCollections:
    testing/foobar: null
"#,
    );
    insta::assert_debug_snapshot!(outcome);
}

#[test]
fn test_collection_inferred_schema_not_available() {
    let outcome = common::run(
        include_str!("schema_inference.yaml"),
        r#"
driver:
  liveInferredSchemas: null
"#,
    );
    insta::assert_debug_snapshot!(outcome);
}

#[test]
fn test_collection_inferred_schema_generation_id_fallback() {
    let outcome = common::run(
        include_str!("schema_inference.yaml"),
        r#"
test://example/catalog.yaml:
  collections:
    testing/foobar:
      readSchema:
        $defs: null

driver:
  liveInferredSchemas:
    testing/foobar:
      x-collection-generation-id: null
"#,
    );
    insta::assert_debug_snapshot!(outcome);
}

#[test]
fn test_collection_inferred_schema_impossible_type() {
    // An impossible type of the write schema raises an error.
    let outcome = common::run_errors(
        include_str!("schema_inference.yaml"),
        r#"
test://example/catalog.yaml:
  collections:
    testing/foobar:
      writeSchema:
        properties:
          changingType: false
        required: [key, changingType]
"#,
    );
    insta::assert_debug_snapshot!(outcome, @r###"
    [
        Error {
            scope: test://example/catalog.yaml#/collections/testing~1foobar/writeSchema,
            error: '/changingType' must exist, but is constrained to always be invalid,
        },
    ]
    "###);

    // We allow an impossible type (changingType) of a read schema
    // using schema inference.
    let outcome = common::run_errors(
        include_str!("schema_inference.yaml"),
        r#"
test://example/catalog.yaml:
  collections:
    testing/foobar:
      readSchema:
        allOf:
          - $ref: flow://write-schema # Was: flow://relaxed-write-schema
          - $ref: flow://inferred-schema
"#,
    );
    insta::assert_debug_snapshot!(outcome, @"[]");
}

#[test]
fn test_key_with_write_default_allowed_despite_inferred_addl_props_false() {
    // When a collection key includes a field (/_meta/store) that is defined
    // in the write schema with a default value, but hasn't yet been observed
    // in the inferred schema (which has additionalProperties: false on _meta),
    // validation allows it because the default annotation survives intersection.
    let outcome = common::run(
        r##"
driver:
  dataPlanes:
    "1d:1d:1d:1d:1d:1d:1d:1d": {}

  liveInferredSchemas:
    testing/multi-store:
      type: object
      properties:
        id:
          type: string
        _meta:
          type: object
          properties:
            uuid:
              type: string
          additionalProperties: false
          required: [uuid]
      required: [id, _meta]
      additionalProperties: false
      x-collection-generation-id: 0000000000000001

  liveCollections:
    testing/multi-store:
      key: [/id]
      lastPubId: "10:10:10:10:10:10:10:10"
      controlId: "11:11:11:11:11:11:11:02"
      dataPlaneId: "1d:1d:1d:1d:1d:1d:1d:1d"

test://example/catalog.yaml:
  collections:
    testing/multi-store:
      key: ["/_meta/store", "/id"]

      writeSchema:
        type: object
        properties:
          id:
            type: string
          _meta:
            type: object
            properties:
              store:
                type: string
                default: ""
        required: [id]
        x-infer-schema: true

      readSchema:
        $defs:
          flow://inferred-schema:
            $id: flow://inferred-schema
            type: object
            properties:
              id:
                type: string
              _meta:
                type: object
                properties:
                  uuid:
                    type: string
                additionalProperties: false
                required: [uuid]
            required: [id, _meta]
            additionalProperties: false
            x-collection-generation-id: 0000000000000001
        allOf:
          - $ref: flow://relaxed-write-schema
          - $ref: flow://inferred-schema
"##,
        "{}",
    );
    insta::assert_debug_snapshot!(outcome.errors);
}

#[test]
fn test_key_with_write_default_via_ref_chain_allowed_despite_inferred_addl_props_false() {
    // Same scenario as above but using the exact schema structure from the
    // source-shopify-native connector with $ref chains. The default annotation
    // survives intersection, so validation allows the key field.
    let outcome = common::run(
        r##"
driver:
  dataPlanes:
    "1d:1d:1d:1d:1d:1d:1d:1d": {}

  liveInferredSchemas:
    testing/multi-store:
      type: object
      properties:
        id:
          type: string
        _meta:
          type: object
          properties:
            uuid:
              type: string
          additionalProperties: false
          required: [uuid]
      required: [id, _meta]
      additionalProperties: false
      x-collection-generation-id: 0000000000000001

  liveCollections:
    testing/multi-store:
      key: [/id]
      lastPubId: "10:10:10:10:10:10:10:10"
      controlId: "11:11:11:11:11:11:11:02"
      dataPlaneId: "1d:1d:1d:1d:1d:1d:1d:1d"

test://example/catalog.yaml:
  collections:
    testing/multi-store:
      key: ["/_meta/store", "/id"]

      writeSchema:
        $defs:
          "flow://connector-schema":
            $id: "flow://connector-schema"
            $defs:
              Meta:
                properties:
                  op:
                    default: u
                    description: "Operation type (c: Create, u: Update, d: Delete)"
                    enum: [c, u, d]
                    title: Op
                    type: string
                  row_id:
                    default: -1
                    description: "Row ID of the Document, counting up from zero, or -1 if not known"
                    title: Row Id
                    type: integer
                  store:
                    default: ""
                    description: The Shopify store this document belongs to
                    title: Store
                    type: string
                title: Meta
                type: object
            additionalProperties: true
            properties:
              _meta:
                $ref: "#/$defs/Meta"
                description: Document metadata
              id:
                title: Id
                type: string
            required: [id]
            title: ShopifyGraphQLResource
            type: object
            x-infer-schema: true
        $ref: "flow://connector-schema"

      readSchema:
        $defs:
          flow://inferred-schema:
            $id: flow://inferred-schema
            type: object
            properties:
              id:
                type: string
              _meta:
                type: object
                properties:
                  uuid:
                    type: string
                additionalProperties: false
                required: [uuid]
            required: [id, _meta]
            additionalProperties: false
            x-collection-generation-id: 0000000000000001
        allOf:
          - $ref: flow://relaxed-write-schema
          - $ref: flow://inferred-schema
"##,
        "{}",
    );
    insta::assert_debug_snapshot!(outcome.errors);
}

#[test]
fn test_redacted_key_with_connector_and_relaxed_write_schema() {
    let outcome = common::run(
        include_str!("schema_inference.yaml"),
        r##"
driver:
  liveInferredSchemas:
    testing/foobar:
      properties:
        key:
          type: string
          minimum: null
          maximum: null
      required: [key]

test://example/catalog.yaml:
  collections:
    testing/foobar:
      writeSchema:
        $defs:
          "flow://connector-schema":
            $id: "flow://connector-schema"
            type: object
            properties:
              key:
                type: string
            required: [key]
            additionalProperties: true
            x-infer-schema: true
        allOf:
          - $ref: "flow://connector-schema"
        properties:
          key:
            type: string
            minimum: null
            maximum: null
            redact: { strategy: sha256 }
"##,
    );

    insta::assert_debug_snapshot!(outcome.errors, @"[]");
}

#[test]
fn test_collection_inferred_schema_add_blocking() {
    // A redact annotation on a required write schema property raises an error.
    let outcome = common::run_errors(
        include_str!("schema_inference.yaml"),
        r#"
test://example/catalog.yaml:
  collections:
    testing/foobar:
      writeSchema:
        properties:
          changingType:
            redact: { strategy: block }
        required: [key, changingType]
"#,
    );
    insta::assert_debug_snapshot!(outcome, @r###"
    [
        Error {
            scope: test://example/catalog.yaml#/collections/testing~1foobar/writeSchema,
            error: `block` redact strategy cannot be applied at '/changingType' because it must exist,
        },
    ]
    "###);

    // We allow a redact annotation on a required read schema property,
    // where schema inference is in use.
    let outcome = common::run_errors(
        include_str!("schema_inference.yaml"),
        r#"
test://example/catalog.yaml:
  collections:
    testing/foobar:
      writeSchema:
        properties:
          changingType:
            redact: { strategy: block }
"#,
    );
    insta::assert_debug_snapshot!(outcome, @"[]");
}

#[test]
fn test_capture_too_many_bindings() {
    let bindings_count = validation::MAX_BINDINGS + 1;

    // Generate patch with too many bindings
    let mut patch = r##"
test://example/int-string-captures:
  captures:
    testing/s3-source:
      bindings:
"##
    .to_string();

    // Add many bindings
    for i in 0..bindings_count {
        patch.push_str(&format!(
            r##"        - target: testing/int-string
          resource:
            stream: "binding{}"
"##,
            i
        ));
    }

    let errors = common::run_errors(MODEL_YAML, &patch);
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_capture_indirect_specs_raises_binding_ceiling() {
    // One binding past the unflagged ceiling, which the `indirect-specs` flag lifts
    // to MAX_BINDINGS_INDIRECT_SPECS. Asserting here rather than at the flagged
    // ceiling keeps the fixture small; the flag either gates the check or it
    // doesn't, and the raised constant is checked by the runtime format guards.
    let bindings_count = validation::MAX_BINDINGS + 1;

    let mut patch = r##"
test://example/int-string-captures:
  captures:
    testing/s3-source:
      shards:
        flags: { indirect-specs: "true" }
      bindings:
"##
    .to_string();

    for i in 0..bindings_count {
        patch.push_str(&format!(
            r##"        - target: testing/int-string
          resource:
            stream: "binding{}"
"##,
            i
        ));
    }

    // The mock connector must respond with a matching binding count.
    patch.push_str(
        r##"
driver:
  captures:
    testing/s3-source:
      bindings:
"##,
    );
    for i in 0..bindings_count {
        patch.push_str(&format!("        - resourcePath: [binding{}]\n", i));
    }

    let errors = common::run_errors(MODEL_YAML, &patch);
    insta::assert_debug_snapshot!(errors, @"[]");
}

#[test]
fn test_derivation_too_many_transforms() {
    let transforms_count = validation::MAX_BINDINGS + 1;

    // Generate patch with too many transforms
    let mut patch = r##"
test://example/int-reverse:
  collections:
    testing/int-reverse:
      derive:
        transforms:
"##
    .to_string();

    // Add many transforms
    for i in 0..transforms_count {
        patch.push_str(&format!(
            r##"          - name: transform{}
            source: testing/int-string
            shuffle: any
"##,
            i
        ));
    }

    let errors = common::run_errors(MODEL_YAML, &patch);
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_uuid_ptr_has_redact_block() {
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/int-string.schema:
  properties:
    _meta:
      type: object
      properties:
        uuid:
          type: string
          redact: { strategy: block }
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_meta_has_redact() {
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/int-string.schema:
  properties:
    _meta:
      type: object
      redact: { strategy: sha256 }
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_read_schema_redact_not_in_write_schema() {
    // A redact annotation in the read schema with no corresponding annotation
    // in the write schema is non-functional: redaction runs at capture time
    // against the write schema, so stored data is not protected.
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/catalog.yaml:
  collections:
    testing/redact-read-only:
      key: [/id]
      writeSchema:
        type: object
        properties:
          id: { type: string }
          email: { type: string }
        required: [id]
      readSchema:
        type: object
        properties:
          id: { type: string }
          email:
            type: string
            redact: { strategy: sha256 }
        required: [id]
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_redact_inside_managed_defs_connector_schema() {
    // A redact annotation placed inside a `$defs` entry whose `$id` is
    // `flow://connector-schema` is silently overwritten on the next discover.
    // The `$defs` key here is intentionally a user-chosen name (not the
    // canonical URI), so this test also covers the discriminator: the check
    // matches on `$id`, not the `$defs` key.
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/catalog.yaml:
  collections:
    testing/redact-in-defs:
      key: [/id]
      writeSchema:
        $defs:
          connector:
            $id: "flow://connector-schema"
            type: object
            properties:
              id: { type: string }
              email:
                type: string
                redact: { strategy: sha256 }
            required: [id]
        $ref: "flow://connector-schema"
      readSchema:
        $defs:
          flow://inferred-schema:
            $id: flow://inferred-schema
            type: object
            properties:
              id: { type: string }
              _meta:
                type: object
                properties:
                  uuid: { type: string }
                required: [uuid]
            required: [id, _meta]
            x-collection-generation-id: 0000000000000001
        allOf:
          - $ref: flow://relaxed-write-schema
          - $ref: flow://inferred-schema
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_redact_at_top_level_passes() {
    // A redact annotation at the top level of writeSchema (outside $defs),
    // also present in readSchema, is the supported placement and produces
    // no errors.
    let errors = common::run_errors(
        MODEL_YAML,
        r#"
test://example/catalog.yaml:
  collections:
    testing/redact-supported:
      key: [/id]
      writeSchema:
        type: object
        properties:
          id: { type: string }
          email:
            type: string
            redact: { strategy: sha256 }
        required: [id]
      readSchema:
        type: object
        properties:
          id: { type: string }
          email:
            type: string
            redact: { strategy: sha256 }
        required: [id]
"#,
    );
    insta::assert_debug_snapshot!(errors, @"[]");
}

#[test]
fn test_redact_inside_inferred_schema_def_is_allowed() {
    // Regression: a collection that pairs schema inference with redaction. The
    // live inferred schema faithfully carries the write schema's `redact`
    // annotation, and validation inlines it into `$defs/flow://inferred-schema`
    // before the managed-defs scan runs. That system-generated `redact` must
    // not be flagged as a misplacement, which previously trapped such
    // collections in a failed-publish loop the moment their inferred schema
    // next updated.
    let errors = common::run_errors(
        include_str!("schema_inference.yaml"),
        r#"
driver:
  liveInferredSchemas:
    testing/foobar:
      properties:
        timestamp:
          redact: { strategy: sha256 }

test://example/catalog.yaml:
  collections:
    testing/foobar:
      writeSchema:
        properties:
          timestamp:
            redact: { strategy: sha256 }
"#,
    );
    insta::assert_debug_snapshot!(errors, @"[]");
}

#[test]
fn test_derivation_environment_is_rejected() {
    // `environment` is removed. It still parses, so that a model having one
    // fails validation rather than parsing.
    let errors = common::run_errors(
        &MODEL_YAML,
        r#"
test://example/int-reverse:
  collections:
    testing/int-reverse:
      derive:
        using:
          typescript:
            environment: { KEY: value }
"#,
    );
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_materialization_too_many_bindings() {
    let bindings_count = validation::MAX_BINDINGS + 1;

    // Generate patch with too many bindings
    let mut patch = r##"
test://example/db-views:
  materializations:
    testing/db-views:
      bindings:
"##
    .to_string();

    // Add many bindings
    for i in 0..bindings_count {
        patch.push_str(&format!(
            r##"        - source: testing/int-string
          resource:
            table: "table{}"
"##,
            i
        ));
    }

    let errors = common::run_errors(MODEL_YAML, &patch);
    insta::assert_debug_snapshot!(errors);
}

#[test]
fn test_disabled_tasks_skip_binding_ceiling() {
    let bindings_count = validation::MAX_BINDINGS + 1;

    let mut capture_bindings = String::new();
    let mut transforms = String::new();
    let mut materialization_bindings = String::new();

    for i in 0..bindings_count {
        capture_bindings.push_str(&format!(
            r##"        - target: testing/int-string
          resource:
            stream: "binding{i}"
"##
        ));
        transforms.push_str(&format!(
            r##"          - name: transform{i}
            source: testing/int-string
            shuffle: any
"##
        ));
        materialization_bindings.push_str(&format!(
            r##"        - source: testing/int-string
          resource:
            table: "table{i}"
"##
        ));
    }

    let patch = format!(
        r##"
test://example/int-string-captures:
  captures:
    testing/s3-source:
      shards: {{ disable: true }}
      bindings:
{capture_bindings}
test://example/int-reverse:
  collections:
    testing/int-reverse:
      derive:
        shards: {{ disable: true }}
        transforms:
{transforms}
test://example/db-views:
  materializations:
    testing/db-views:
      shards: {{ disable: true }}
      bindings:
{materialization_bindings}
"##
    );

    let errors = common::run_errors(MODEL_YAML, &patch);
    insta::assert_debug_snapshot!(errors, @"[]");
}
