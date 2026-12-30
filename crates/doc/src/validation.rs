use super::{Annotation, SerPolicy};
use std::pin::Pin;

// Specialize json types for doc::Annotation.
pub type Schema = json::schema::Schema<Annotation>;
pub type SchemaIndexBuilder<'sm> = json::schema::index::Builder<'sm, Annotation>;
pub type SchemaIndex<'sm> = json::schema::index::Index<'sm, Annotation>;
pub type RawValidator<'sm> = json::Validator<'sm, Annotation>;
pub type Outcome<'sm> = json::validator::Outcome<'sm, Annotation>;
pub type ScopedOutcome<'sm> = json::validator::ScopedOutcome<'sm, Annotation>;

// Build an already-bundled Schema.
pub fn build_bundle(bundle: &[u8]) -> Result<Schema, json::schema::build::Errors<Annotation>> {
    let id = url::Url::parse("schema://bundle").unwrap();

    let mut bundle: serde_json::Value = match serde_json::from_slice(bundle) {
        Ok(bundle) => bundle,
        Err(err) => {
            return Err(json::schema::build::Errors(vec![
                json::schema::build::ScopedError {
                    scope: id,
                    inner: json::schema::build::Error::Json(err),
                },
            ]));
        }
    };

    // Take a valid URI $id from the bundle root and use it as the `id`.
    // We do this to avoid indexing the placeholder schema, which otherwise
    // makes for confusing errors during validation.
    let id = bundle
        .as_object_mut()
        .and_then(|obj| obj.remove(json::schema::keywords::ID))
        .and_then(|v| {
            if let serde_json::Value::String(id) = v {
                Some(id)
            } else {
                None
            }
        })
        .and_then(|id| url::Url::parse(&id).ok())
        .unwrap_or(id);

    json::schema::build(&id, &bundle)
}

// Validator wraps a json::Validator and manages ownership of the schemas under validation.
pub struct Validator {
    // Careful, order matters! Fields are dropped in declaration order.
    inner: json::Validator<'static, Annotation>,
    index: Pin<Box<SchemaIndex<'static>>>,
    schema_static: &'static Schema,
    schema: Pin<Box<Schema>>,
}

impl std::fmt::Debug for Validator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Validator")
            .field("schema", &self.schema().curi().to_string())
            .finish()
    }
}

impl Validator {
    pub fn new(schema: Schema) -> Result<Self, json::schema::index::Error> {
        let schema: Pin<Box<Schema>> = Box::pin(schema);

        // Safety: we manually keep an owned schema alongside the associated
        // index and validator, and ensure it's dropped last.
        let schema_static = unsafe { std::mem::transmute::<&'_ Schema, &'static Schema>(&schema) };

        let mut index = SchemaIndexBuilder::new();
        index.add(schema_static)?;
        index.verify_references()?;

        // Safety: we manually keep the owned index alongside the associated validator,
        // and drop it before the validator.
        let index = Box::pin(index.into_index());
        let index_static =
            unsafe { std::mem::transmute::<&'_ SchemaIndex, &'static SchemaIndex>(&index) };

        Ok(Self {
            inner: json::validator::Validator::new(index_static),
            index,
            schema_static,
            schema,
        })
    }

    /// Fetch the SchemaIndex of this Validator.
    pub fn schema_index(&self) -> &SchemaIndex<'static> {
        &self.index
    }

    /// Fetch the Schema indexed by this Validator.
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Efficient bool-only validation: returns true if the document is valid.
    /// Uses a no-op filter to avoid collecting outcomes or allocating.
    #[inline]
    pub fn is_valid<N: json::AsNode>(&mut self, doc: &N) -> bool {
        self.check_delete(doc).is_some()
    }

    /// Validate the given document, collecting annotations as indicated by the filter.
    /// If the document is invalid, a FailedValidation is returned with details
    /// and a redacted version of the document.
    #[inline]
    pub fn validate<'n, 'v, N, F>(
        &'v mut self,
        doc: &'n N,
        filter: F,
    ) -> Result<Vec<ScopedOutcome<'v>>, FailedValidation>
    where
        N: json::AsNode,
        F: for<'o> Fn(Outcome<'o>) -> Option<Outcome<'o>>,
    {
        let (valid, outcomes) = self.inner.validate(self.schema_static, doc, filter);

        if valid {
            // Transmute 'static outcomes back to ones which cannot outlive 'v.
            let outcomes = unsafe {
                std::mem::transmute::<Vec<ScopedOutcome<'static>>, Vec<ScopedOutcome<'v>>>(outcomes)
            };
            Ok(outcomes)
        } else {
            Err(self.build_failed_validation(doc))
        }
    }

    /// Return None for an invalid document. A lone document is deleted if
    /// any applicable root reduction requests deletion.
    #[inline]
    pub fn check_delete<N: json::AsNode>(&mut self, doc: &N) -> Option<bool> {
        self.inner.check_delete(self.schema_static, doc)
    }

    #[cold]
    #[inline(never)]
    fn build_failed_validation<N: json::AsNode>(&mut self, doc: &N) -> FailedValidation {
        // Validate again, collecting non-annotation error outcomes.
        let (_valid, outcomes) = self.inner.validate(self.schema_static, doc, error_filter);
        let basic_output = json::validator::build_typed_output(doc, &outcomes);

        // Validate once more: this time, collect redact annotations.
        let (_valid, outcomes) = self.inner.validate(self.schema_static, doc, redact_filter);

        // Re-allocate and redact the document as per collected annotations.
        // The salt is empty so that hashes are reproducible, and don't match
        // hashes which a task writes using its own salt.
        let alloc = crate::Allocator::new();
        let mut redacted = crate::HeapNode::from_node(doc, &alloc);

        let values = match crate::redact::redact(&mut redacted, &outcomes, &alloc, &[]) {
            Ok(crate::redact::Outcome::Remove { .. }) | Err(_) => Values::Absent,
            Ok(_) => Values::Apart(document_values(&basic_output, doc, &redacted)),
        };
        FailedValidation {
            basic_output,
            values,
        }
    }
}

/// Describes why a document is invalid.
///
/// As built, it tells where validation failed and the JSON type found there.
/// It holds the document's values apart, and doesn't display or serialize them.
/// A caller which wants to show them must merge them.
#[derive(Clone, Eq, PartialEq)]
pub struct FailedValidation {
    pub basic_output: serde_json::Value,
    values: Values,
}

/// Where the values of an invalid document are.
#[derive(Clone, Eq, PartialEq)]
enum Values {
    /// Held apart from `basic_output`, and not shown.
    Apart(DocumentValues),
    /// Shown: `basic_output` has each `instanceValue` which redaction kept.
    Merged { document: serde_json::Value },
    /// There are none. They couldn't be redacted, redaction removed the entire
    /// document, or they were taken.
    Absent,
}

/// Redacted values of an invalid document. Its serialization merges into that
/// of the document's [`FailedValidation`].
#[derive(Clone, Eq, PartialEq, serde::Serialize)]
pub struct DocumentValues {
    /// Objects which merge by position into the errors of `basic_output`.
    /// Each has an `instanceValue`, or is empty if redaction removed it.
    #[serde(rename = "basic_output")]
    pub instance_values: Vec<serde_json::Value>,
    pub document: serde_json::Value,
}

impl FailedValidation {
    /// Build from the error `outcomes` of validating `doc`, which has no `redact`
    /// annotations to apply.
    pub(crate) fn from_unredacted<N: json::AsNode>(
        doc: &N,
        outcomes: &[ScopedOutcome<'_>],
    ) -> Self {
        let alloc = crate::Allocator::new();
        let node = crate::HeapNode::from_node(doc, &alloc);
        let basic_output = json::validator::build_typed_output(doc, outcomes);
        let values = document_values(&basic_output, doc, &node);

        Self {
            basic_output,
            values: Values::Apart(values),
        }
    }

    /// If values are held apart, merge them so that they're shown.
    pub fn merge_values(&mut self) {
        let Some(DocumentValues {
            instance_values,
            document,
        }) = self.take_values()
        else {
            return;
        };
        json::merge(&mut self.basic_output, instance_values.into());
        self.values = Values::Merged { document };
    }

    /// If values are held apart, take them. They can then no longer be merged.
    pub fn take_values(&mut self) -> Option<DocumentValues> {
        match std::mem::replace(&mut self.values, Values::Absent) {
            Values::Apart(values) => Some(values),
            other => {
                self.values = other;
                None
            }
        }
    }

    /// The invalid document, if its values are merged.
    pub fn document(&self) -> Option<&serde_json::Value> {
        match &self.values {
            Values::Merged { document } => Some(document),
            Values::Apart(_) | Values::Absent => None,
        }
    }
}

/// Collect the values of an invalid document.
fn document_values<N: json::AsNode>(
    basic_output: &serde_json::Value,
    original: &N,
    redacted: &crate::HeapNode<'_>,
) -> DocumentValues {
    let instance_values = basic_output
        .as_array()
        .into_iter()
        .flatten()
        .map(|error| {
            error["instanceLocation"]
                .as_str()
                .and_then(|location| redacted_value(original, redacted, location))
                .map(|node| {
                    serde_json::json!({
                        "instanceValue": json::validator::instance_value(node),
                    })
                })
                .unwrap_or_else(|| serde_json::json!({}))
        })
        .collect();

    DocumentValues {
        instance_values,
        document: serde_json::json!(SerPolicy::debug().on(redacted)),
    }
}

/// Fetch the redacted value at a `location` of the `original` document. There is
/// none if redaction removed the value. There's also none if redaction removed
/// any item of an array that holds it, because later items have then moved.
fn redacted_value<'n, 'alloc, N: json::AsNode>(
    original: &N,
    redacted: &'n crate::HeapNode<'alloc>,
    location: &str,
) -> Option<&'n crate::HeapNode<'alloc>> {
    fn array_len<N: json::AsNode>(node: &N) -> Option<usize> {
        match node.as_node() {
            json::Node::Array(items) => Some(items.len()),
            _ => None,
        }
    }
    let json::Pointer(tokens) = json::Pointer::from(location);

    for depth in 0..tokens.len() {
        let parent = json::Pointer(tokens[..depth].to_vec());
        let original_len = array_len(parent.query(original)?);

        if original_len.is_some() && original_len != array_len(parent.query(redacted)?) {
            return None;
        }
    }
    json::Pointer(tokens).query(redacted)
}

impl serde::Serialize for FailedValidation {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;

        let document = self.document();
        let len = 1 + document.is_some() as usize;
        let mut s = serializer.serialize_struct("FailedValidation", len)?;
        s.serialize_field("basic_output", &self.basic_output)?;

        if let Some(document) = document {
            s.serialize_field("document", document)?;
        }
        s.end()
    }
}

impl std::fmt::Debug for FailedValidation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut f = f.debug_struct("FailedValidation");
        f.field("basic_output", &self.basic_output);

        if let Some(document) = self.document() {
            f.field("document", document);
        }
        f.finish()
    }
}

impl std::fmt::Display for FailedValidation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        serde_json::to_string_pretty(self).unwrap().fmt(f)
    }
}
impl std::error::Error for FailedValidation {}

#[inline(always)]
pub fn redact_filter<'s>(outcome: Outcome<'s>) -> Option<Outcome<'s>> {
    match &outcome {
        Outcome::Annotation(crate::Annotation::Redact(_)) => Some(outcome),
        _ => None,
    }
}

#[inline(always)]
pub fn reduce_filter<'s>(outcome: Outcome<'s>) -> Option<Outcome<'s>> {
    match &outcome {
        Outcome::Annotation(crate::Annotation::Reduce(_)) => Some(outcome),
        _ => None,
    }
}

pub fn error_filter<'s>(outcome: Outcome<'s>) -> Option<Outcome<'s>> {
    match &outcome {
        Outcome::Annotation(_) => None,
        _ => Some(outcome),
    }
}

#[cfg(test)]
mod tests {
    use crate::HeapNode;

    #[test]
    fn values_are_apart_until_merged() {
        let schema = br#"{
            "properties": {
                "id": {"type": "string"},
                "hashed": {"type": "integer", "redact": {"strategy": "sha256"}},
                "blocked": {"type": "integer", "redact": {"strategy": "block"}},
                "items": {"items": {"type": "integer"}},
                "shifted": {
                    "items": {"type": "integer"},
                    "prefixItems": [{"redact": {"strategy": "block"}}]
                },
                "long": {"type": "integer"}
            },
            "required": ["missing"]
        }"#;
        let doc = serde_json::json!({
            "id": 42,
            "hashed": "hash me",
            "blocked": "block me",
            "items": [1, "two", null],
            "shifted": [0, "moved", 2],
            "long": "x".repeat(300),
            "valid": {"other": true},
        });
        let mut validator = super::Validator::new(super::build_bundle(schema).unwrap()).unwrap();
        let failed = validator.validate(&doc, |_| None).unwrap_err();

        let rendered = format!("{failed} {failed:?}");
        for value in ["42", "hash me", "block me", "two", "moved", "xxx", "true"] {
            assert!(!rendered.contains(value), "{value} is in {rendered}");
        }

        let mut merged = failed.clone();
        merged.merge_values();
        assert!(merged.take_values().is_none());

        insta::assert_json_snapshot!(serde_json::json!({
            "as_built": failed,
            "merged": merged,
        }));
    }

    #[test]
    fn null_document_is_merged() {
        let schema = br#"{"type": "string"}"#;
        let mut validator = super::Validator::new(super::build_bundle(schema).unwrap()).unwrap();
        let mut failed = validator
            .validate(&serde_json::Value::Null, |_| None)
            .unwrap_err();

        failed.merge_values();
        assert_eq!(failed.document(), Some(&serde_json::Value::Null));
    }

    /// If redaction removes the whole document then there are no values.
    #[test]
    fn blocked_document_has_no_values() {
        let schema = br#"{"type": "object", "redact": {"strategy": "block"}}"#;
        let mut validator = super::Validator::new(super::build_bundle(schema).unwrap()).unwrap();
        let mut failed = validator
            .validate(&serde_json::json!("block me"), |_| None)
            .unwrap_err();
        assert!(failed.take_values().is_none());

        failed.merge_values();
        assert_eq!(failed.document(), None);
    }

    #[test]
    fn only_applicable_root_reductions_authorize_deletion() {
        let schema = br#"{
            "not": {"type": "string", "reduce": {"strategy": "merge", "delete": true}},
            "anyOf": [true, {
                "required": ["removed"],
                "reduce": {"strategy": "lastWriteWins", "delete": true}
            }],
            "properties": {"child": {"reduce": {"strategy": "merge", "delete": true}}},
            "if": {"required": ["retired"]},
            "then": {"reduce": {"strategy": "merge", "delete": true}},
            "allOf": [{
                "if": {"required": ["keep"]},
                "then": {"reduce": {"strategy": "merge"}}
            }]
        }"#;
        let mut validator = super::Validator::new(super::build_bundle(schema).unwrap()).unwrap();
        for (doc, deleted) in [
            (serde_json::json!({"_meta": {"op": "d"}}), false),
            (serde_json::json!({"child": {}}), false),
            (serde_json::json!({"retired": true}), true),
            (serde_json::json!({"removed": true}), true),
            // A lone document is deleted if any applicable strategy deletes.
            (serde_json::json!({"retired": true, "keep": true}), true),
        ] {
            assert_eq!(validator.check_delete(&doc), Some(deleted), "{doc}");
        }
        assert_eq!(validator.check_delete(&serde_json::json!("invalid")), None);
    }

    #[test]
    fn test_duplicate_properties() {
        // HeapNode preserves duplicate properties (unlike serde_json::Value).
        // This tests that each occurrence of a duplicate property is validated.
        // We test this functionality here to avoid introducing `doc` as a
        // dev-dependency of the `json` crate.

        struct Case {
            name: &'static str,
            doc: &'static str,
            schema: serde_json::Value,
            expect_valid: bool,
            expect_type_errors: usize,
            expect_missing_errors: usize,
        }

        let cases = [
            Case {
                name: "both duplicates valid",
                doc: r#"{"foo": "a", "foo": "b"}"#,
                schema: serde_json::json!({"properties": {"foo": {"type": "string"}}}),
                expect_valid: true,
                expect_type_errors: 0,
                expect_missing_errors: 0,
            },
            Case {
                name: "one duplicate invalid",
                doc: r#"{"foo": "a", "foo": 42}"#,
                schema: serde_json::json!({"properties": {"foo": {"type": "string"}}}),
                expect_valid: false,
                expect_type_errors: 1,
                expect_missing_errors: 0,
            },
            Case {
                name: "both duplicates invalid",
                doc: r#"{"foo": 42, "foo": 99}"#,
                schema: serde_json::json!({"properties": {"foo": {"type": "string"}}}),
                expect_valid: false,
                expect_type_errors: 2,
                expect_missing_errors: 0,
            },
            Case {
                name: "required with duplicates present (both invalid type)",
                doc: r#"{"foo": 1, "foo": 2}"#,
                schema: serde_json::json!({
                    "properties": {"foo": {"type": "string"}},
                    "required": ["foo"]
                }),
                expect_valid: false,
                expect_type_errors: 2,
                expect_missing_errors: 0, // foo IS present, just wrong type
            },
            Case {
                name: "missing required after duplicates",
                doc: r#"{"aaa": 1, "aaa": 2, "zzz": 3}"#,
                schema: serde_json::json!({
                    "properties": {
                        "aaa": {"type": "integer"},
                        "missing": {"type": "integer"}
                    },
                    "required": ["missing"]
                }),
                expect_valid: false,
                expect_type_errors: 0,
                expect_missing_errors: 1,
            },
            Case {
                name: "three duplicates all invalid",
                doc: r#"{"foo": 1, "foo": 2, "foo": 3}"#,
                schema: serde_json::json!({"properties": {"foo": {"type": "string"}}}),
                expect_valid: false,
                expect_type_errors: 3,
                expect_missing_errors: 0,
            },
            Case {
                name: "multiple properties each with duplicates",
                doc: r#"{"aaa": 1, "aaa": 2, "bbb": 3, "bbb": 4}"#,
                schema: serde_json::json!({
                    "properties": {
                        "aaa": {"type": "string"},
                        "bbb": {"type": "string"}
                    }
                }),
                expect_valid: false,
                expect_type_errors: 4,
                expect_missing_errors: 0,
            },
            Case {
                name: "duplicates not matching any schema property",
                doc: r#"{"unknown": 1, "unknown": 2}"#,
                schema: serde_json::json!({"properties": {"other": {"type": "integer"}}}),
                expect_valid: true, // additionalProperties defaults to true
                expect_type_errors: 0,
                expect_missing_errors: 0,
            },
        ];

        for case in cases {
            // Parse doc as HeapNode to preserve duplicates
            let alloc = HeapNode::new_allocator();
            let mut de = serde_json::Deserializer::from_str(case.doc);
            let heap_doc = HeapNode::from_serde(&mut de, &alloc)
                .unwrap_or_else(|e| panic!("{}: failed to parse doc: {}", case.name, e));

            let schema = json::schema::build::build_schema::<crate::Annotation>(
                &url::Url::parse("https://example.com/test.json").unwrap(),
                &case.schema,
            )
            .unwrap_or_else(|e| panic!("{}: failed to build schema: {:?}", case.name, e));

            let mut builder = json::schema::index::Builder::new();
            builder.add(&schema).unwrap();
            builder.verify_references().unwrap();
            let index = builder.into_index();

            let mut validator = json::Validator::new(&index);
            let (valid, outcomes) = validator.validate(&schema, &heap_doc, |o| Some(o));

            assert_eq!(
                valid, case.expect_valid,
                "{}: expected valid={}, got valid={}\noutcomes: {:?}",
                case.name, case.expect_valid, valid, outcomes
            );

            let type_errors = outcomes
                .iter()
                .filter(|o| matches!(o.outcome, json::validator::Outcome::TypeNotMet(_)))
                .count();
            assert_eq!(
                type_errors, case.expect_type_errors,
                "{}: expected {} type errors, got {}\noutcomes: {:?}",
                case.name, case.expect_type_errors, type_errors, outcomes
            );

            let missing_errors = outcomes
                .iter()
                .filter(|o| {
                    matches!(
                        o.outcome,
                        json::validator::Outcome::MissingRequiredProperty(_)
                    )
                })
                .count();
            assert_eq!(
                missing_errors, case.expect_missing_errors,
                "{}: expected {} missing errors, got {}\noutcomes: {:?}",
                case.name, case.expect_missing_errors, missing_errors, outcomes
            );
        }
    }
}
