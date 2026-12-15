mod encode;
mod schema;

pub use schema::AVRO_FIELD_RE;
use schema::Naming;

// Re-export fundamental schema types so crates don't have to depend on apache_avro.
pub use apache_avro::{
    Schema,
    schema::{Name as RecordName, RecordField, RecordSchema, UnionSchema},
};

// FLOW_KEY_NAME names a field which contains a sub-record of the
// collection key components. Records are nested in this manner because
// some systems compose top-level fields of a Kafka key and value,
// and placing key components in this sub-field makes the relationship
// clearer and minimizes the chance of collision with document fields.
pub const FLOW_KEY_NAME: &str = "_flow_key";

// FLOW_EXTRA_NAME names a field which contains dynamic properties of a
// document object which are unknown or could not be mapped by the schema.
// For example, properties which don't conform to Avro naming restrictions
// are placed into `_flow_extra`.
pub const FLOW_EXTRA_NAME: &str = "_flow_extra";

// DEFAULT_RECORD_NAME is the fullname of a document's top-level record
// when the caller doesn't choose one.
pub const DEFAULT_RECORD_NAME: &str = "root";

fn default_naming() -> Naming {
    Naming::Dotted(RecordName::new(DEFAULT_RECORD_NAME).unwrap())
}

#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error(transparent)]
    BuildError(#[from] json::schema::build::Errors<doc::Annotation>),
    #[error(transparent)]
    IndexError(#[from] json::schema::index::Error),
    #[error("at {ptr}, value {actual} does not conform to AVRO schema {}", serde_json::to_string(expected).unwrap())]
    NotMatched {
        ptr: String,
        expected: apache_avro::Schema,
        actual: serde_json::Value,
    },
    #[error("schema field {} is not a map and must be", FLOW_EXTRA_NAME)]
    ExtraPropertiesMap,
    #[error("key schema is malformed")]
    KeySchemaMalformed,
    #[error("key components mismatch: expected {expected} but found {actual}")]
    KeyComponentsMismatch { expected: usize, actual: usize },
    #[error("failed to parse string {0:?} into double")]
    ParseFloat(String, #[source] std::num::ParseFloatError),
    #[error("schema has two different records named {0}, which Avro forbids")]
    DuplicateRecordName(String),
}

/// Map a [`doc::Shape`] into its equivalent AVRO schema,
/// with a top-level record named [`DEFAULT_RECORD_NAME`].
pub fn shape_to_avro(shape: doc::Shape) -> apache_avro::Schema {
    schema::shape_to_avro(&default_naming(), json::Location::Root, shape, true)
}

/// Map a [`doc::Shape`] into its equivalent AVRO schema, with a top-level
/// record named `root`. Nested records share the namespace of `root` and
/// extend its name with their location, as `com.acme.Order_obj_bar`.
/// It's an error if distinct locations map to the same name,
/// such as `/a/b` and `/a_b`.
pub fn shape_to_avro_named(
    root: &RecordName,
    shape: doc::Shape,
) -> Result<apache_avro::Schema, Error> {
    let schema = schema::shape_to_avro(
        &Naming::Flat(root.clone()),
        json::Location::Root,
        shape,
        true,
    );
    schema::check_unique_names(&schema)?;
    Ok(schema)
}

/// Map the [`doc::Shape`] at `loc` into its equivalent AVRO schema, naming its
/// records as if nested within a top-level record named [`DEFAULT_RECORD_NAME`].
/// If the location is not required and has no non-null default, it may implicitly be none.
pub fn located_shape_to_avro(
    loc: json::Location,
    shape: doc::Shape,
    required: bool,
) -> apache_avro::Schema {
    schema::shape_to_avro(&default_naming(), loc, shape, required)
}

/// Map key pointers of a [`doc::Shape`] into an AVRO record of the key,
/// named `Key` in namespace [`DEFAULT_RECORD_NAME`].
pub fn key_to_avro(key: &[json::Pointer], shape: doc::Shape) -> apache_avro::Schema {
    schema::key_to_avro(&default_naming(), key, shape)
}

/// Map key pointers of a [`doc::Shape`] into an AVRO record of the key,
/// named for `root` with suffix `Key`, as `com.acme.OrderKey`.
/// Its nested records are named as by [`shape_to_avro_named`].
pub fn key_to_avro_named(
    root: &RecordName,
    key: &[json::Pointer],
    shape: doc::Shape,
) -> Result<apache_avro::Schema, Error> {
    let schema = schema::key_to_avro(&Naming::Flat(root.clone()), key, shape);
    schema::check_unique_names(&schema)?;
    Ok(schema)
}

/// Map a JSON schema bundle and key pointers into its equivalent AVRO schema.
pub fn json_schema_to_avro(
    schema: &str,
    key: &[json::Pointer],
) -> Result<(apache_avro::Schema, apache_avro::Schema), Error> {
    let schema = doc::validation::build_bundle(schema.as_bytes())?;
    let validator = doc::Validator::new(schema)?;
    let shape = doc::Shape::infer(validator.schema(), validator.schema_index());

    Ok((key_to_avro(key, shape.clone()), shape_to_avro(shape)))
}

/// Encode a document into a binary AVRO representation using the given schema.
pub fn encode<'s, 'n, N: json::AsNode>(
    b: &mut Vec<u8>,
    schema: &'s Schema,
    node: &'n N,
) -> Result<(), Error> {
    encode::encode(json::Location::Root, b, schema, node)
}

pub use encode::encode_key;
