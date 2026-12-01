use super::{Binding, Task};
use anyhow::Context;
use proto_flow::flow;
use proto_flow::materialize::{Request, request};

impl Task {
    pub fn new(open: &Request) -> anyhow::Result<Self> {
        let Some(request::Kind::Open(open)) = open.kind.clone() else {
            anyhow::bail!("expected Open");
        };
        let request::Open {
            materialization: spec,
            range,
            state_json: _,
            sealed_config_json: _,
            version,
        } = *open;

        let spec = spec.as_ref().context("missing materialization")?;

        let flow::MaterializationSpec {
            bindings: _,
            config_json,
            connector_type: _,
            name,
            network_ports: _,
            recovery_log_template: _,
            disk_journal_template: _,
            shard_template: _,
            inactive_bindings: _,
            triggers_json: _,
            created_at: _,
            sync_schedule_json: _,
            linked_collections: _,
            secrets: _,
            connector_spec: _,
            execution: _,
        } = spec;
        let range = range.context("missing range")?;

        if range.r_clock_begin != 0 || range.r_clock_end != u32::MAX {
            anyhow::bail!("materialization cannot split on r-clock: {range:?}");
        }

        // TODO(johnny): Hack to limit serialized value sizes for these common materialization connectors
        // that don't handle large strings very well. This should be negotiated via connector protocol.
        // See go/runtime/materialize.go:135
        let ser_policy = if let Some(limit) = [
            ("ghcr.io/estuary/materialize-azure-fabric-warehouse", 1000),
            ("ghcr.io/estuary/materialize-bigquery", 1500),
            ("ghcr.io/estuary/materialize-kafka", 1000),
            ("ghcr.io/estuary/materialize-snowflake", 1000),
            ("ghcr.io/estuary/materialize-redshift", 1000),
            ("ghcr.io/estuary/materialize-sqlite", 1000),
        ]
        .iter()
        .filter_map(|(image, limit)| {
            config_json
                .windows(image.len())
                .any(|window| window == image.as_bytes())
                .then_some(*limit)
        })
        .next()
        {
            doc::SerPolicy {
                str_truncate_after: 1 << 16, // Truncate at 64KB.
                nested_obj_truncate_after: limit,
                array_truncate_after: limit,
                ..doc::SerPolicy::noop()
            }
        } else {
            doc::SerPolicy::noop()
        };

        // `doc::combine` packs its binding index into a u16. This guards the
        // *format* limit and deliberately shares no constant with
        // `validation::MAX_BINDINGS`, which gates published tasks far below it:
        // tripping this means an unvalidated spec reached the runtime.
        if spec.bindings.len() > u16::MAX as usize {
            anyhow::bail!(
                "materialization has {} bindings, which exceeds the combiner limit of {}",
                spec.bindings.len(),
                u16::MAX,
            );
        }

        let bindings = spec
            .resolved_bindings()
            .enumerate()
            .map(|(index, (binding, resolved))| {
                let (collection, _identity) =
                    resolved.context("missing collection").context(index)?;
                Binding::new(binding, collection, &ser_policy).context(index)
            })
            .collect::<Result<Vec<_>, _>>()?;

        let shard_ref = ops::ShardRef {
            kind: ops::TaskType::Materialization as i32,
            name: name.clone(),
            key_begin: format!("{:08x}", range.key_begin),
            r_clock_begin: format!("{:08x}", range.r_clock_begin),
            build: version.clone(),
        };

        Ok(Self {
            bindings,
            shard_ref,
        })
    }

    pub fn combine_spec(&self) -> anyhow::Result<doc::combine::Spec> {
        let combiner_spec = self
            .bindings
            .iter()
            .enumerate()
            .map(|(index, binding)| binding.combiner_spec().context(index))
            .collect::<Result<Vec<_>, _>>()?;

        let (bindings, validators): (Vec<_>, Vec<_>) = combiner_spec
            .into_iter()
            .enumerate()
            .map(|(index, (is_full, key, name, validator))| {
                ((is_full, key, index as u32), (name, validator))
            })
            .unzip();

        Ok(doc::combine::Spec::with_bindings(
            bindings,
            validators,
            Vec::new(),
        ))
    }
}

impl Binding {
    pub fn new(
        spec: &flow::materialization_spec::Binding,
        collection: &flow::CollectionSpec,
        default_ser_policy: &doc::SerPolicy,
    ) -> anyhow::Result<Self> {
        let flow::materialization_spec::Binding {
            backfill: _,
            collection: _,
            collection_index: _,
            delta_updates,
            deprecated_shuffle: _,
            field_selection,
            journal_read_suffix,
            not_after: _,
            not_before: _,
            partition_selector: _,
            priority: _,
            resource_config_json: _,
            resource_path: _,
            state_key,
            ser_policy: binding_ser_policy,
        } = spec;

        let flow::FieldSelection {
            document: selected_root,
            field_config_json_map: _,
            keys: selected_key,
            values: selected_values,
        } = field_selection
            .as_ref()
            .context("missing field selection")?;

        let flow::CollectionSpec {
            ack_template_json: _,
            derivation: _,
            key: _,
            name: collection_name,
            partition_fields: _,
            partition_template: _,
            projections,
            read_schema_json,
            uuid_ptr,
            write_schema_json,
        } = collection;

        // TODO(whb): At some point once all built materialization specs have
        // been updated we can get rid of the `default_ser_policy` parameter and
        // just default to doc::SerPolicy::noop() with overrides from the
        // specific binding serialization policy.
        let ser_policy = if let Some(binding_ser_policy) = binding_ser_policy {
            let mut base = doc::SerPolicy::noop();
            if binding_ser_policy.str_truncate_after > 0 {
                base.str_truncate_after = binding_ser_policy.str_truncate_after as usize;
            };
            if binding_ser_policy.nested_obj_truncate_after > 0 {
                base.nested_obj_truncate_after =
                    binding_ser_policy.nested_obj_truncate_after as usize;
            };
            if binding_ser_policy.array_truncate_after > 0 {
                base.array_truncate_after = binding_ser_policy.array_truncate_after as usize;
            };
            base
        } else {
            default_ser_policy.clone()
        };

        let key_extractors = extractors::for_fields(selected_key, projections, &ser_policy)?;
        let value_plan = doc::ExtractorPlan::new(&extractors::for_fields(
            selected_values,
            projections,
            &ser_policy,
        )?);

        let read_schema_json = if read_schema_json.is_empty() {
            write_schema_json
        } else {
            read_schema_json
        }
        .clone();

        let uuid_ptr = json::Pointer::from_str(uuid_ptr.as_str());

        Ok(Self {
            collection_name: collection_name.clone(),
            delta_updates: *delta_updates,
            journal_read_suffix: journal_read_suffix.clone(),
            key_extractors,
            read_schema_json,
            ser_policy,
            state_key: state_key.clone(),
            store_document: !selected_root.is_empty(),
            value_plan,
            uuid_ptr,
        })
    }

    pub fn combiner_spec(
        &self,
    ) -> anyhow::Result<(bool, Vec<doc::Extractor>, String, doc::Validator)> {
        let built_schema = doc::validation::build_bundle(&self.read_schema_json)
            .context("collection read_schema_json is not a JSON schema")?;
        let validator =
            doc::Validator::new(built_schema).context("could not build a schema validator")?;

        Ok((
            !self.delta_updates,
            self.key_extractors.clone(),
            format!("materialized collection {}", self.collection_name),
            validator,
        ))
    }
}
