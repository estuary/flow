use crate::Capture;
use crate::{Collection, Id, connector::DekafConfig, source::OnIncompatibleSchemaChange};

use crate::source_capture::SourceType;

use super::{
    ConnectorConfig, Field, JsonPointer, LocalConfig, PersistentDiskDef, RawValue, Secret,
    ShardTemplate, Source,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;

/// Naming strategy for materialization binding resource names.
///
/// Controls how collection names are mapped to destination table and schema
/// names when bindings are added. Only applies to connectors whose
/// destination system supports schemas.
///
/// Given a collection like `acmeCo/marketing/mySchema/myTable`, all
/// strategies use the last two path segments: `mySchema` and `myTable`.
///
/// Template fields use mustache-style substitution to wrap computed names
/// (e.g. `"staging_{{table}}"` produces `"staging_myTable"`).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq)]
#[serde(tag = "strategy", rename_all = "camelCase")]
pub enum TargetNamingStrategy {
    /// Use the collection's path segments directly as the destination
    /// schema and table names.
    ///
    /// `acmeCo/mySchema/myTable` -> schema `mySchema`, table `myTable`.
    #[serde(rename_all = "camelCase")]
    MatchSourceStructure {
        /// Template for the table name. `{{table}}` is replaced with
        /// the last path segment (e.g. `myTable`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(with = "String")]
        table_template: Option<String>,
        /// Template for the schema name. `{{schema}}` is replaced with
        /// the second-to-last path segment (e.g. `mySchema`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(with = "String")]
        schema_template: Option<String>,
    },
    /// Place all tables in a single, explicitly named schema, using only
    /// the last path segment as the table name.
    ///
    /// With `schema: "prod"`: `acmeCo/mySchema/myTable` -> schema `prod`,
    /// table `myTable`.
    #[serde(rename_all = "camelCase")]
    SingleSchema {
        /// The destination schema name.
        schema: String,
        /// Template for the table name. `{{table}}` is replaced with
        /// the last path segment (e.g. `myTable`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(with = "String")]
        table_template: Option<String>,
    },
    /// Like `singleSchema`, but prefixes each table name with the
    /// second-to-last path segment and `_` to avoid collisions when
    /// multiple source schemas contain identically named tables.
    ///
    /// With `schema: "prod"`: `acmeCo/mySchema/myTable` -> schema `prod`,
    /// table `mySchema_myTable`.
    ///
    /// With `skipCommonDefaults: true`, the prefix is omitted for common
    /// defaults (`public`, `dbo`): `acmeCo/public/myTable` -> table
    /// `myTable` instead of `public_myTable`.
    #[serde(rename_all = "camelCase")]
    PrefixTableNames {
        /// The destination schema name.
        schema: String,
        /// When true, omit the prefix for common default schema names
        /// like "public" or "dbo".
        #[serde(default)]
        skip_common_defaults: bool,
        /// Template for the table name. `{{table}}` is replaced with
        /// the already-prefixed name (e.g. `mySchema_myTable`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(with = "String")]
        table_template: Option<String>,
    },
}

/// A Materialization binds a Flow collection with an external system & target
/// (e.x, a SQL table) into which the collection is to be continuously materialized.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct MaterializationDef {
    /// # Automatically materialize new bindings from a named capture
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(alias = "sourceCapture")]
    #[schemars(with = "SourceType")]
    pub source: Option<SourceType>,
    /// # Naming strategy for destination resources.
    /// Controls how collection names are mapped to destination table and schema
    /// names when bindings are added. Only applies to connectors whose
    /// destination system supports schemas.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_naming: Option<TargetNamingStrategy>,
    /// # Default handling of schema changes that are incompatible with the target resource.
    /// A binding's setting takes precedence. If neither is set, bindings whose
    /// source collection's primary store is Estuary trial storage are disabled.
    /// Other bindings are backfilled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "OnIncompatibleSchemaChange")]
    pub on_incompatible_schema_change: Option<OnIncompatibleSchemaChange>,
    /// # Endpoint to materialize into.
    pub endpoint: MaterializationEndpoint,
    /// # Secrets which are merged into the endpoint configuration.
    /// Maps the name of a secret to a JSON pointer within the endpoint
    /// configuration. On task start, the resolved value is applied into
    /// the specified location as an RFC 7396 JSON merge patch.
    ///
    /// A configuration using `secrets` may not also be sealed with `sops`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secrets: BTreeMap<Secret, JsonPointer>,
    /// # Give this materialization a persistent disk.
    /// Persistent disks are currently only supported for custom connectors.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "PersistentDiskDef")]
    pub persistent_disk: Option<PersistentDiskDef>,
    /// # Run this materialization's connector within a VMM.
    /// When true, every invocation of the connector runs within a VMM rather
    /// than an ordinary container. Only connectors which are eligible for VMM
    /// execution may request it, and only with declared `egress`. A data plane
    /// which cannot run the connector within a VMM fails the invocation: it
    /// never falls back to an ordinary container.
    #[serde(default, skip_serializing_if = "super::is_false")]
    pub vmm: bool,
    /// # Egress this materialization's connector is held to.
    /// Required with `vmm: true`. The connector may reach only the hosts and
    /// address ranges listed: neither it nor its image adds any, and empty
    /// egress (`{}`) permits no external destination.
    /// Only an execution which enforces egress, such as VMM execution
    /// (`vmm: true`), may run a task which declares it; any other fails the
    /// task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "super::Egress")]
    pub egress: Option<super::Egress>,
    /// # Bound collections to materialize into the endpoint.
    pub bindings: Vec<MaterializationBinding>,
    /// # Template for shards of this materialization task.
    #[serde(default, skip_serializing_if = "ShardTemplate::is_empty")]
    pub shards: ShardTemplate,
    /// # Expected publication ID of this materialization within the control plane.
    /// When present, a publication of the materialization will fail if the
    /// last publication ID in the control plane doesn't match this value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Id")]
    pub expect_pub_id: Option<Id>,
    /// # Triggers to fire upon transaction completion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub triggers: Option<crate::triggers::Triggers>,
    /// # Schedule controlling how often transactions commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync_schedule: Option<crate::sync_schedule::SyncSchedule>,
    /// # Delete this materialization.
    /// When true, a publication will delete this materialization.
    #[serde(default, skip_serializing_if = "super::is_false")]
    pub delete: bool,
    /// # Reset this materialization.
    /// Publishing a value of `true` will reset this materialization, which is
    /// equivalent to deleting and then re-creating the materialization but
    /// applied as a single publication.
    #[serde(default, skip_serializing_if = "super::is_false")]
    pub reset: bool,
}

/// An Endpoint connector used for Flow materializations.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub enum MaterializationEndpoint {
    /// # An image connector.
    #[serde(alias = "flowSink")]
    Connector(ConnectorConfig),
    /// # A custom Python connector.
    Python(super::MaterializePython),
    /// # A local command (development only).
    Local(LocalConfig),
    /// # A Dekaf connection
    Dekaf(DekafConfig),
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[schemars(example = MaterializationBinding::example())]
pub struct MaterializationBinding {
    /// # Endpoint resource to materialize into.
    pub resource: RawValue,
    /// # The collection to be materialized.
    pub source: Source,
    /// # Whether to disable the binding
    /// Disabled bindings are inactive, and not validated.
    #[serde(default, skip_serializing_if = "super::is_false")]
    pub disable: bool,
    /// # Priority applied to documents processed by this binding.
    /// When all bindings are of equal priority, Flow processes documents
    /// according to their associated publishing time, as encoded in the
    /// document UUID.
    ///
    /// However, when one binding has a higher priority than others,
    /// then *all* ready documents are processed through the binding
    /// before *any* documents of other bindings are processed.
    ///
    /// Priority may be negative, which de-prioritizes a binding with
    /// respect to bindings having the default priority of zero.
    #[serde(
        default,
        skip_serializing_if = "MaterializationBinding::priority_is_zero"
    )]
    pub priority: i32,
    /// # Selected projections for this materialization.
    #[serde(default)]
    pub fields: MaterializationFields,
    /// # Backfill counter for this binding.
    /// Every increment of this counter will result in a new backfill of this
    /// binding from its source collection to its materialized resource.
    /// For example when materializing to a SQL table, incrementing this counter
    /// causes the table to be dropped and then rebuilt by re-reading the source
    /// collection.
    #[serde(default, skip_serializing_if = "super::is_u32_zero")]
    pub backfill: u32,

    /// # Action to take when a schema change is rejected due to incompatibility.
    /// Overrides the materialization's `onIncompatibleSchemaChange`. If neither
    /// is set, the binding is disabled when its source collection's primary store
    /// is Estuary trial storage, which retains only recent data. Otherwise the
    /// binding is backfilled from its source collection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "OnIncompatibleSchemaChange")]
    pub on_incompatible_schema_change: Option<OnIncompatibleSchemaChange>,
}

/// MaterializationFields defines a selection of projections to materialize,
/// as well as optional per-projection, driver-specific configuration.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[schemars(example = MaterializationFields::example())]
pub struct MaterializationFields {
    /// # Fields to use as the grouping key of this materialization.
    /// If not specified, the key of the source collection is used.
    /// Materialization bindings may select an ordered subset of scalar fields
    /// which will be grouped over, resulting in a natural index over the chosen
    /// group-by key. Fields may or may not be part of the collection key.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub group_by: Vec<Field>,
    /// # Fields to require.
    /// This supplements any selected fields, where enabled.
    /// Values are passed to and interpreted by the connector, which may use it
    /// to customize DDL generation or other behaviors with respect to the field.
    /// Consult connector documentation to see what it supports.
    ///
    /// Note that this field has been renamed from `include`,
    /// which will continue to be accepted as an alias.
    #[serde(default, alias = "include", skip_serializing_if = "BTreeMap::is_empty")]
    pub require: BTreeMap<Field, RawValue>,
    /// # Fields to exclude.
    /// This removes from recommended projections, where enabled.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude: Vec<Field>,
    /// # Mode for automatic field selection of this materialization binding.
    pub recommended: RecommendedDepth,
}

/// Available selection modes and their meanings:
///  `false`/`0` = Only fields required by the user or the connector are materialized.
///  `1` = Only top-level fields are selected.
///  `2` = Second-level fields are selected, or top-level fields having no children.
///  `3`, `4`, ... = Further levels of nesting are selected.
///  `true` = Select nested fields regardless of their depth.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq)]
#[serde(untagged)]
pub enum RecommendedDepth {
    Bool(bool),
    Usize(usize),
}

impl Default for RecommendedDepth {
    fn default() -> Self {
        // TODO(johnny): We want this to be RecommendedDepth::Usize(1) in the future.
        // First we must re-publish all extant specs with an explicit representation
        // of the legacy value. The UI is separately using `1` for new-task creation
        // in the meantime.
        RecommendedDepth::Bool(true)
    }
}

impl MaterializationDef {
    pub fn example() -> Self {
        Self {
            source: None,
            target_naming: None,
            endpoint: MaterializationEndpoint::Connector(ConnectorConfig::example()),
            secrets: BTreeMap::new(),
            persistent_disk: None,
            vmm: false,
            egress: None,
            bindings: vec![MaterializationBinding::example()],
            shards: ShardTemplate::default(),
            expect_pub_id: None,
            triggers: None,
            sync_schedule: None,
            delete: false,
            reset: false,
            on_incompatible_schema_change: None,
        }
    }
}

impl MaterializationBinding {
    fn example() -> Self {
        Self {
            resource: serde_json::from_value(json!({"table": "a_table"})).unwrap(),
            source: Source::example(),
            disable: false,
            priority: 0,
            fields: MaterializationFields::default(),
            backfill: 0,
            on_incompatible_schema_change: None,
        }
    }

    fn priority_is_zero(p: &i32) -> bool {
        *p == 0
    }
}

impl MaterializationFields {
    pub fn example() -> Self {
        MaterializationFields {
            group_by: Vec::new(),
            require: vec![(Field::new("added"), serde_json::from_str("{}").unwrap())]
                .into_iter()
                .collect(),
            exclude: vec![Field::new("removed")],
            recommended: RecommendedDepth::Bool(true),
        }
    }
}

impl Default for MaterializationFields {
    fn default() -> Self {
        Self {
            group_by: Vec::new(),
            require: BTreeMap::new(),
            exclude: Vec::new(),
            recommended: RecommendedDepth::Bool(true),
        }
    }
}

impl super::ModelDef for MaterializationDef {
    fn sources(&self) -> impl Iterator<Item = &crate::Source> {
        self.bindings
            .iter()
            .filter(|b| !b.disable)
            .map(|binding| &binding.source)
    }
    fn targets(&self) -> impl Iterator<Item = &Collection> {
        std::iter::empty()
    }

    fn catalog_type(&self) -> crate::CatalogType {
        crate::CatalogType::Materialization
    }

    fn is_enabled(&self) -> bool {
        !self.shards.disable
    }

    fn materialization_source_capture_name(&self) -> Option<&Capture> {
        match &self.source {
            Some(SourceType::Simple(capture_name)) => Some(capture_name),
            Some(SourceType::Configured(sc)) => sc.capture.as_ref(),
            None => None,
        }
    }

    fn connector_image(&self) -> Option<String> {
        match &self.endpoint {
            MaterializationEndpoint::Connector(cfg) => Some(cfg.image.to_owned()),
            MaterializationEndpoint::Dekaf(cfg) => Some(cfg.image_name()),
            _ => None,
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn explicit_backfill_policy_round_trips() {
        // An explicit `backfill` differs from an unset policy, so it is serialized.
        let fixture = json!({
            "endpoint": {"connector": {"image": "an/image", "config": {}}},
            "onIncompatibleSchemaChange": "backfill",
            "bindings": [],
        });
        let model: MaterializationDef = serde_json::from_value(fixture.clone()).unwrap();
        assert_eq!(serde_json::to_value(&model).unwrap(), fixture);
    }

    #[test]
    fn secrets_stanza_round_trips() {
        let fixture = json!({
            "endpoint": {"connector": {"image": "an/image", "config": {}}},
            "secrets": {
                "acmeCo/widgets/password": "/credentials/password",
                "acmeCo/widgets/whole-config": "",
            },
            "bindings": [],
        });
        let model: MaterializationDef = serde_json::from_value(fixture.clone()).unwrap();

        // Secret names are unique and canonicalized into lexicographic order.
        assert_eq!(
            model
                .secrets
                .keys()
                .map(AsRef::as_ref)
                .collect::<Vec<&str>>(),
            ["acmeCo/widgets/password", "acmeCo/widgets/whole-config"],
        );
        assert_eq!(serde_json::to_value(&model).unwrap(), fixture);

        // An empty stanza is omitted entirely.
        let model = MaterializationDef {
            secrets: BTreeMap::new(),
            ..model
        };
        assert!(
            serde_json::to_value(&model)
                .unwrap()
                .get("secrets")
                .is_none()
        );
    }
}
