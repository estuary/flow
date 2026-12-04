use json::schema::types;
use proto_flow::flow::collection_spec::derivation::ShuffleType;
use url::Url;

#[must_use]
#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("{entity} name cannot be empty")]
    NameEmpty { entity: &'static str },
    #[error("{name} cannot be used as name for {entity} ({unmatched:?} is invalid)")]
    NameRegex {
        entity: &'static str,
        name: String,
        unmatched: String,
    },
    #[error("{entity} name is {len} bytes, which exceeds the limit of {limit}")]
    NameTooLong {
        entity: &'static str,
        len: usize,
        limit: usize,
    },
    #[error(
        "{lhs_entity} {lhs_name} {error_class} {rhs_entity} {rhs_name}, defined at {rhs_scope}"
    )]
    NameCollision {
        error_class: &'static str,
        lhs_entity: &'static str,
        lhs_name: String,
        rhs_entity: &'static str,
        rhs_name: String,
        rhs_scope: Url,
    },
    #[error("{ref_entity} {ref_name}, referenced by {this_entity} {this_name}, was not found")]
    NoSuchEntity {
        this_entity: &'static str,
        this_name: String,
        ref_entity: &'static str,
        ref_name: String,
    },
    #[error(
        "{ref_entity} {ref_name}, referenced by {this_entity} {this_name}, was not found; did you mean {ref_entity} {suggest_name}?"
    )]
    NoSuchEntitySuggest {
        this_entity: &'static str,
        this_name: String,
        ref_entity: &'static str,
        ref_name: String,
        suggest_name: String,
    },
    /// This comes from a validation that ensures users cannot specify the `endpoint` property of a Store that pertains
    /// to the 'default/' prefix. This is because the prefix is used to look up the AWS credentials for each store that
    /// uses a custom endpoint, but the 'default' profile is always used for Flow's own credentials. Therefore, allowing
    /// a user to specify a custom endpoint for that profile could result in Flow's own credentials being sent to a
    /// malicious endpoint. This also pertains to the empty storage prefix, which is also disallowed for custom storage endpoints.
    #[error("'custom' storage mapping '{prefix}' is not allowed under the {disallowed} prefix")]
    InvalidCustomStoragePrefix {
        prefix: String,
        disallowed: &'static str, // will either be "empty" or "'default/'"
    },
    #[error("could not map {this_entity} {this_name} into a storage mapping")]
    NoStorageMapping {
        this_entity: &'static str,
        this_name: String,
    },
    #[error(
        "could not map {this_entity} {this_name} into a storage mapping; did you mean {suggest_prefix}?"
    )]
    NoStorageMappingSuggest {
        this_entity: &'static str,
        this_name: String,
        suggest_prefix: models::Prefix,
    },
    #[error(
        "{this_thing} references {ref_entity} {ref_name}, defined at {ref_scope}, without importing it or being imported by it"
    )]
    MissingImport {
        this_thing: String,
        ref_entity: &'static str,
        ref_name: String,
        ref_scope: Url,
    },
    #[error(
        "collection {collection} must define either `schema` or both of `writeSchema` and `readSchema`"
    )]
    InvalidSchemaCombination { collection: String },
    #[error("referenced schema fragment location {schema} does not exist")]
    NoSuchSchema { schema: Url },
    #[error("collection {collection} key cannot be empty (https://go.estuary.dev/Zq6zVB)")]
    CollectionKeyEmpty { collection: String },
    #[error("collection {collection} key has {len} components, which exceeds the limit of {limit}")]
    CollectionKeyTooLong {
        collection: String,
        len: usize,
        limit: usize,
    },
    #[error(
        "collection {collection} key location is {len} bytes, which exceeds the limit of {limit}"
    )]
    CollectionKeyPtrTooLong {
        collection: String,
        len: usize,
        limit: usize,
    },
    #[error("collection {collection} schema is {len} bytes, which exceeds the limit of {limit}")]
    CollectionSchemaTooLong {
        collection: String,
        len: usize,
        limit: usize,
    },
    #[error(
        "the logical partitions of existing collection {collection} cannot change (from {live:?} to {draft:?}) without also resetting it"
    )]
    CollectionPartitionsChanged {
        collection: String,
        live: Vec<String>,
        draft: Vec<String>,
    },
    #[error("collection schema {schema} must have type 'object'")]
    CollectionSchemaNotObject { schema: Url },
    #[error("{ptr} is not a valid JSON pointer (missing leading '/' slash)")]
    PtrMissingLeadingSlash { ptr: String },
    #[error("{ptr} is not a valid JSON pointer ({unmatched:?} is invalid)")]
    PtrRegexUnmatched { ptr: String, unmatched: String },
    #[error("location {ptr} is prohibited from ever existing by the schema {schema}")]
    PtrCannotExist { ptr: String, schema: Url },
    #[error(
        "location {ptr} accepts {type_:?} in schema {schema}, but locations used as keys may only be null-able integers, strings, or booleans"
    )]
    KeyWrongType {
        ptr: String,
        type_: types::Set,
        schema: Url,
    },
    #[error(
        "groupBy field {field} accepts {type_:?}, but groupBy locations may only be null-able integers, strings, or booleans"
    )]
    GroupByWrongType { field: String, type_: types::Set },
    #[error(
        "the group-by key of non-delta resource {path:?} cannot change (from {live:?} to {draft:?}) without a backfill"
    )]
    GroupByChanged {
        path: Vec<String>,
        live: Vec<String>,
        draft: Vec<String>,
    },
    #[error(
        "location {ptr} is {read_type:?} in readSchema {read_schema}, but {write_type:?} in writeSchema {write_schema}. Types of keyed locations must be the same in read and write schemas."
    )]
    KeyReadWriteTypesDiffer {
        ptr: String,
        read_type: types::Set,
        read_schema: Url,
        write_type: types::Set,
        write_schema: Url,
    },
    #[error("location {ptr} is unknown in schema {schema}")]
    PtrIsImplicit { ptr: String, schema: Url },
    #[error(
        "location {ptr} has a `reduce` strategy, which is disallowed because the location is used as a key"
    )]
    KeyHasReduce {
        ptr: String,
        schema: Url,
        strategy: doc::shape::Reduce,
    },
    #[error(
        "location {ptr} has a `redact` strategy, which is disallowed because the location is used as a key"
    )]
    KeyHasRedact {
        ptr: String,
        schema: Url,
        strategy: doc::shape::Redact,
    },
    #[error(
        "location {ptr} has a `redact` strategy, which is disallowed because /_meta/uuid \
         holds the runtime document UUID"
    )]
    UuidPtrHasRedact {
        ptr: String,
        schema: Url,
        strategy: doc::shape::Redact,
    },
    #[error(
        "{location} has a `redact` strategy in the read schema but the write schema has \
         no `redact` at this location; redaction is applied at capture time using the write \
         schema, so this annotation does not protect stored data. Move the annotation to the \
         write schema."
    )]
    ReadSchemaRedactNotInWriteSchema {
        location: String,
        ptr: String,
        schema: Url,
        strategy: doc::shape::Redact,
    },
    #[error(
        "{location} inside `$defs/{def_id}` has a `redact` strategy, but `$defs/{def_id}` is a \
         system-managed schema subtree that is overwritten by discover or validation-time \
         inlining. Move the annotation to the top level of the schema."
    )]
    RedactInsideManagedDefs {
        location: String,
        ptr: String,
        def_id: String,
        schema: Url,
        strategy: doc::shape::Redact,
    },
    #[error("{category} projection {field} does not exist in collection {collection}")]
    NoSuchProjection {
        category: String,
        field: String,
        collection: String,
    },
    #[error("{category} projection {field} of collection {collection} is not a partition")]
    ProjectionNotPartitioned {
        category: String,
        field: String,
        collection: String,
    },
    #[error(
        "projection {field} is the canonical field name of location {canonical_ptr:?}, and cannot re-map it to {wrong_ptr:?}"
    )]
    ProjectionRemapsCanonicalField {
        field: String,
        canonical_ptr: String,
        wrong_ptr: String,
    },
    #[error(
        "{category} partition selector field {field} value {value} is incompatible with the projections type, {type_:?}"
    )]
    SelectorTypeMismatch {
        category: String,
        field: String,
        value: String,
        type_: types::Set,
    },
    #[error("{category} partition selector field {field} cannot be an empty string")]
    SelectorEmptyString { category: String, field: String },
    #[error(
        "file {path} must be `/`-separated names of letters, numbers, `-`, `_`, and `.`, without `.` or `..` components, and can't be under {reserved}"
    )]
    CustomFilePath { path: String, reserved: String },
    #[error("list {paths} in `files`: they're this task's manifest and entry point")]
    CustomFilesMissing { paths: String },
    #[error(
        "the final component of a Python task's name is its directory, and `{dir}` isn't a Python identifier: use only letters, numbers, and `_`, don't start with a number, and don't use a keyword"
    )]
    CustomTaskDirectory { dir: String },
    #[error(
        "a derivation cannot mix the deprecated `module` with `files`, `config`, or `spec`: list its module in `files` instead"
    )]
    CustomLegacyMixed {},
    #[error("`{field}` is no longer supported: {replacement}")]
    CustomRemovedField {
        field: &'static str,
        replacement: &'static str,
    },
    #[error("`config` {detail}")]
    CustomConfig { detail: String },
    #[error(
        "network port {port} is invalid: it must be between 1 and 65535, and not {} (flow-connector-init)",
        models::CONNECTOR_INIT_PORT
    )]
    NetworkPortInvalid { port: u32 },
    #[error(
        "cannot infer shuffle key types because all transforms use a computed `lambda` or `any`.\nFlow must know the key types that your computed shuffle lambda will output.\nPlease add an explicit `shuffleKeyTypes` to this derivation."
    )]
    ShuffleKeyCannotInfer {},
    #[error("transform {transform} shuffle key cannot be empty")]
    ShuffleKeyEmpty { transform: String },
    #[error(
        "transform {lhs_name} shuffled key types {lhs_types:?} don't align with transform {rhs_name} types {rhs_types:?}"
    )]
    ShuffleKeyImplicitMismatch {
        lhs_name: String,
        lhs_types: Vec<ShuffleType>,
        rhs_name: String,
        rhs_types: Vec<ShuffleType>,
    },
    #[error(
        "transform {name} shuffled key types {types:?} don't align with declared shuffle key types {given_types:?}"
    )]
    ShuffleKeyExplicitMismatch {
        name: String,
        types: Vec<ShuffleType>,
        given_types: Vec<ShuffleType>,
    },
    #[error(
        "connector returned generated file {url:?}, which isn't a URL underneath the project root {root:?}"
    )]
    InvalidGeneratedFileUrl { url: String, root: String },
    #[error(transparent)]
    Connector {
        #[from]
        detail: anyhow::Error,
    },
    #[error("connector returned wrong number of bindings (expected {expect}, got {got})")]
    WrongConnectorBindings { expect: usize, got: usize },
    #[error("VMM execution does not support persistentDisk")]
    VmmPersistentDisk,
    #[error(
        "{entity} {name} requests VMM execution, which requires the V2 runtime, but its shards select the V1 runtime (see shard flag {flag:?})"
    )]
    VmmRequiresRuntimeV2 {
        entity: &'static str,
        name: String,
        flag: &'static str,
    },
    #[error(
        "{entity} {name} declares egress, which its connector's execution cannot enforce; egress is enforced only by VMM execution (`vmm: true`)"
    )]
    EgressRequiresEnforcement { entity: &'static str, name: String },
    #[error("{entity} {name} declares an invalid egress host")]
    InvalidEgressHost {
        entity: &'static str,
        name: String,
        #[source]
        detail: anyhow::Error,
    },
    #[error("{entity} {name} declares an invalid egress CIDR")]
    InvalidEgressCidr {
        entity: &'static str,
        name: String,
        #[source]
        detail: anyhow::Error,
    },
    #[error("{entity} {name} declares too many egress entries")]
    TooManyEgressEntries {
        entity: &'static str,
        name: String,
        #[source]
        detail: anyhow::Error,
    },
    #[error("error while communicating with the Flow control-plane API")]
    ControlPlane {
        #[source]
        detail: anyhow::Error,
    },
    #[error(transparent)]
    FieldConflict(#[from] crate::field_selection::Conflict),
    #[error("documents to verify are not in collection key order")]
    TestVerifyOrder,
    #[error("tests do not support `notBefore` and `notAfter`")]
    TestStepNotBeforeAfter,
    #[error("a `notBefore` constraint must happen before `notAfter`")]
    NotBeforeAfterOrder,
    #[error("test ingest document is invalid against the collection schema: {}", serde_json::to_string_pretty(.0).unwrap())]
    IngestDocInvalid(doc::FailedValidation),
    #[error(
        "this {entity} binding at offset {rhs_index} is bound to endpoint resource {path:?}, but so is the binding at offset {lhs_index}, which is not permitted (each binding must have a unique endpoint resource)"
    )]
    BindingDuplicatesResource {
        entity: &'static str,
        path: Vec<String>,
        lhs_index: usize,
        rhs_index: usize,
    },
    #[error("connector returned an invalid empty resource path for this {entity} binding")]
    BindingMissingResourcePath { entity: &'static str },
    #[error(transparent)]
    SchemaBuild(#[from] json::schema::build::Errors<doc::Annotation>),
    #[error(transparent)]
    SchemaIndex(#[from] json::schema::index::Error),
    #[error(transparent)]
    SchemaShape(#[from] doc::shape::inspections::Error),
    #[error(transparent)]
    SerdeJson(#[from] serde_json::Error),

    #[error("publication id must be greater than last_pub_id when `is_touch=false`")]
    PubIdNotIncreased {
        pub_id: models::Id,
        last_pub_id: models::Id,
    },
    #[error(
        "current publication ID {pub_id} has been superseded by a larger last_pub_id {last_pub_id} of the spec; please retry the operation"
    )]
    PublicationSuperseded {
        pub_id: models::Id,
        last_pub_id: models::Id,
    },
    #[error(
        "current build ID {build_id} has been superseded by a larger build ID {larger_id}; please retry the operation"
    )]
    BuildSuperseded {
        build_id: models::Id,
        larger_id: models::Id,
    },
    #[error(
        "This spec was updated while you were editing — please refresh and re-apply your changes.\nThis may have been an automated system update. (expected publication ID {expect_id}, actual {actual_id})"
    )]
    ExpectPubIdNotMatched {
        expect_id: models::Id,
        actual_id: models::Id,
    },
    #[error("drafted deletion references a specification that does not exist")]
    DeletedSpecDoesNotExist,
    #[error("deleted {ref_entity} {ref_name} is still referenced by {this_entity}")]
    DeletedSpecStillInUse {
        this_entity: String,
        ref_entity: &'static str,
        ref_name: String,
    },
    #[error("draft model is a 'touch' operation but is not equal to the live model (and must be)")]
    TouchModelIsNotEqual,
    #[error(
        "draft model is a 'touch' operation but a corresponding live model doesn't exist (and must)"
    )]
    TouchModelIsCreate,
    #[error("draft model is a 'touch' operation but also a deletion , which is invalid")]
    TouchModelIsDelete,
    #[error("this binding must backfill because its source collection {collection} was reset")]
    SourceCollectionWasReset { collection: String },
    #[error("the connector's resource config schema doesn't support `source` or `targetNaming`")]
    ResourceSchemaAnnotations {
        #[source]
        detail: anyhow::Error,
    },
    #[error("targetNaming requires the connector to support x-schema-name in its resource config")]
    TargetNamingWithoutSchemaName,
    #[error("source.deltaUpdates set but the connector does not support delta updates")]
    SourceDeltaUpdatesUnsupported,
    #[error("source.targetNaming set but the connector does not support resource schemas")]
    SourceTargetSchemaUnsupported,
    #[error("materialization {materialization} uses Dekaf endpoint which cannot be reset")]
    DekafMaterializationCannotReset { materialization: String },
    #[error("shard flag {flag} must be {expect:?} if set, but is {value:?}")]
    InvalidShardFlagValue {
        flag: &'static str,
        value: String,
        expect: &'static str,
    },
    #[error("{entity} {name} has {count} bindings, which exceeds the maximum of {limit} bindings")]
    TooManyBindings {
        entity: &'static str,
        name: String,
        count: usize,
        limit: usize,
    },

    #[error(
        "{entity} {name} uses `{capability}`, which requires the V2 task runtime: set `{flag}: \"true\"` under its `shards.flags`"
    )]
    RequireRuntimeV2 {
        entity: &'static str,
        name: String,
        capability: &'static str,
        flag: &'static str,
    },
    #[error(
        "{entity} {name} may use only secrets which are its siblings, but secret {secret} is not directly under the prefix {prefix}"
    )]
    SecretNotSibling {
        entity: &'static str,
        name: String,
        secret: String,
        prefix: String,
    },
    #[error(
        "{entity} {name} may use only secrets which are its siblings, or which its connector image vouches for, but secret {secret} is neither directly under the prefix {prefix} nor named <prefix>/connectors/{image}/<secret>"
    )]
    SecretNotSiblingOrImage {
        entity: &'static str,
        name: String,
        secret: String,
        prefix: String,
        image: String,
    },
    #[error(
        "{entity} {name} uses `secrets`, but its endpoint configuration has a top-level `sops` property: a configuration is either wrapped as a whole by `sops`, or is plaintext and draws its secrets from `secrets` (where `sops` is reserved)"
    )]
    SecretsWithSops { entity: &'static str, name: String },
    #[error(
        "{entity} {name} endpoint configuration location {ptr} is annotated `secret: true` and cannot hold a plaintext value: set it with `flowctl secret set` and reference the secret from `secrets`"
    )]
    SecretsPlaintextValue {
        entity: &'static str,
        name: String,
        ptr: String,
    },
    #[error(
        "{entity} {name} cannot apply secret {secret} at endpoint configuration location {ptr}: the pointer is incompatible with the configuration's structure"
    )]
    SecretsPointerIncompatible {
        entity: &'static str,
        name: String,
        secret: String,
        ptr: String,
    },

    #[error("trigger {index}: invalid URL: {detail}")]
    TriggerInvalidUrl { index: usize, detail: String },
    #[error("trigger {index}: timeout must be greater than 0")]
    TriggerInvalidTimeout { index: usize },
    #[error("trigger {index}: payload template is invalid: {detail}")]
    TriggerTemplateInvalid { index: usize, detail: String },
    #[error("trigger {index}: rendered payload template is not valid JSON: {detail}")]
    TriggerTemplateInvalidJson { index: usize, detail: String },

    #[error("invalid sync schedule: {detail}")]
    SyncScheduleInvalid { detail: String },

    #[error("raising an error because {this_entity} specifies `onIncompatibleSchemaChange: abort`")]
    AbortOnIncompatibleSchemaChange {
        this_entity: String,
        #[source]
        inner: Box<Self>,
    },
}

impl Error {
    pub fn push(self, scope: crate::Scope, errors: &mut tables::Errors) {
        errors.insert_row(scope.flatten(), anyhow::anyhow!(self));
    }
}
