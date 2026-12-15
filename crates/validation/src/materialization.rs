use super::{
    Connectors, Error, Scope, collection, field_selection, indexed, linked, reference,
    walk_transition,
};
use itertools::Itertools;
use json::schema::types;
use proto_flow::{connector, flow, materialize};
use std::collections::{BTreeMap, BTreeSet};
use tables::EitherOrBoth as EOB;

/// Live bindings of a materialization, indexed on resource path and paired
/// with their resolved collections. The live built spec may be in either
/// encoding, so its bindings are meaningless apart from the spec which
/// resolves them.
type LiveBindings<'a> = BTreeMap<
    &'a [String],
    (
        &'a flow::materialization_spec::Binding,
        Option<&'a proto_flow::Arc<flow::CollectionSpec>>,
    ),
>;

pub async fn walk_all_materializations(
    pub_id: models::Id,
    build_id: models::Id,
    draft_materializations: &tables::DraftMaterializations,
    live_materializations: &tables::LiveMaterializations,
    built_collections: &tables::BuiltCollections,
    connectors: &Connectors<'_>,
    dependencies: &tables::Dependencies<'_>,
    noop_materializations: bool,
    storage_mappings: &tables::StorageMappings,
    init_vector: &[u8],
    trial_stores: &BTreeSet<String>,
    errors: &mut tables::Errors,
) -> tables::BuiltMaterializations {
    // Outer join of live and draft materializations.
    let it = live_materializations.outer_join(
        draft_materializations
            .iter()
            .map(|r| (&r.materialization, r)),
        |eob| match eob {
            EOB::Left(live) => Some(EOB::Left(live)),
            EOB::Right((_materialization, draft)) => Some(EOB::Right(draft)),
            EOB::Both(live, (_materialization, draft)) => Some(EOB::Both(live, draft)),
        },
    );

    let futures: Vec<_> = it
        .map(|eob| async {
            let mut local_errors = tables::Errors::new();

            let built_materialization = walk_materialization(
                pub_id,
                build_id,
                eob,
                built_collections,
                connectors,
                dependencies,
                noop_materializations,
                storage_mappings,
                init_vector,
                trial_stores,
                &mut local_errors,
            )
            .await;

            (built_materialization, local_errors)
        })
        .collect();

    // Evaluate all validations concurrently.
    let outcomes = futures::future::join_all(futures).await;

    outcomes
        .into_iter()
        .filter_map(|(built, local_errors)| {
            errors.extend(local_errors.into_iter());
            built
        })
        .collect()
}

/// Map a materialization's endpoint into the connector Spec request used by
/// validation and by local flowctl commands.
pub fn materialization_spec_request(
    endpoint: &models::MaterializationEndpoint,
    shards: &models::ShardTemplate,
) -> materialize::request::Spec {
    let (connector_type, config_json) = match endpoint {
        models::MaterializationEndpoint::Connector(config) => (
            flow::materialization_spec::ConnectorType::Image as i32,
            serde_json::to_string(config).unwrap().into(),
        ),
        models::MaterializationEndpoint::Local(config) => (
            flow::materialization_spec::ConnectorType::Local as i32,
            serde_json::to_string(config).unwrap().into(),
        ),
        models::MaterializationEndpoint::Dekaf(config) => (
            flow::materialization_spec::ConnectorType::Dekaf as i32,
            serde_json::to_string(config).unwrap().into(),
        ),
        models::MaterializationEndpoint::Python(config) => (
            flow::materialization_spec::ConnectorType::Image as i32,
            serde_json::to_string(&crate::custom::materialize_python_connector(config, shards))
                .unwrap()
                .into(),
        ),
    };
    materialize::request::Spec {
        connector_type,
        config_json,
    }
}

async fn walk_materialization(
    pub_id: models::Id,
    build_id: models::Id,
    eob: EOB<&tables::LiveMaterialization, &tables::DraftMaterialization>,
    built_collections: &tables::BuiltCollections,
    connectors: &Connectors<'_>,
    dependencies: &tables::Dependencies<'_>,
    noop_materializations: bool,
    storage_mappings: &tables::StorageMappings,
    init_vector: &[u8],
    trial_stores: &BTreeSet<String>,
    errors: &mut tables::Errors,
) -> Option<tables::BuiltMaterialization> {
    let (
        materialization,
        scope,
        model,
        control_id,
        data_plane_id,
        _partition_stores,
        recovery_stores,
        expect_pub_id,
        expect_build_id,
        live_model,
        live_spec,
        is_touch,
    ) = match walk_transition(
        pub_id,
        build_id,
        "materialization",
        eob,
        storage_mappings,
        errors,
    ) {
        Ok(ok) => ok,
        Err(built) => return built,
    };
    let scope = Scope::new(scope);
    let mut model_fixes = Vec::new();
    let mut auto_disabled_bindings = Vec::new();

    let models::MaterializationDef {
        on_incompatible_schema_change,
        source: sources,
        target_naming,
        endpoint,
        secrets,
        persistent_disk,
        vmm,
        egress,
        bindings: bindings_model,
        mut shards,
        expect_pub_id: _,
        triggers,
        sync_schedule,
        delete: _,
        reset,
    } = model;

    indexed::walk_catalog_name(
        scope,
        "materialization",
        materialization,
        models::Materialization::regex(),
        errors,
    );

    let indirect_specs = super::indirect_specs_flag(scope, &shards.flags, errors);
    let execution = super::walk_execution(
        scope,
        "materialization",
        materialization,
        models::CatalogType::Materialization,
        vmm,
        persistent_disk.is_some(),
        egress.as_ref(),
        &shards,
        errors,
    );

    let max_bindings = crate::max_bindings(indirect_specs);

    if !shards.disable && bindings_model.len() > max_bindings {
        Error::TooManyBindings {
            entity: "materialization",
            name: materialization.to_string(),
            count: bindings_model.len(),
            limit: max_bindings,
        }
        .push(scope, errors);
        return None;
    }

    // Unwrap `endpoint` into a connector type and configuration.
    let materialize::request::Spec {
        connector_type,
        config_json,
    } = materialization_spec_request(&endpoint, &shards);

    if let models::MaterializationEndpoint::Python(python) = &endpoint {
        let scope = scope.push_prop("endpoint");
        let scope = scope.push_prop("python");

        // The V1 runtime sends no JSON keys of Loads and Stores, which user code reads.
        if !shards.uses_runtime_v2(models::CatalogType::Materialization) {
            Error::RequireRuntimeV2 {
                entity: "materialization",
                name: materialization.to_string(),
                feature: "python",
                flag: models::ENABLE_RUNTIME_V2,
            }
            .push(scope, errors);
        }
        crate::custom::walk_python(
            scope,
            materialization,
            &python.files,
            &python.config,
            &python.spec,
            errors,
        );
    }

    let secrets_spec = assemble::secrets(&secrets);
    let secrets_ctx = crate::secrets::Context::of_materialization(&secrets, &endpoint);

    crate::secrets::walk_model(
        scope,
        "materialization",
        materialization,
        models::CatalogType::Materialization,
        &shards,
        &secrets_ctx,
        errors,
    );

    // Index live binding models on their (non-empty) resource /_meta/path .
    let live_bindings_model: BTreeMap<Vec<String>, &models::MaterializationBinding> = live_model
        .iter()
        .flat_map(|model| model.bindings.iter())
        .filter_map(|model| {
            let model_path = super::load_resource_meta_path(model.resource.get().as_bytes());
            (!model_path.is_empty()).then_some((model_path, model))
        })
        .collect();

    // Index live binding specs, both active and inactive, on their declared
    // resource paths, each paired with its resolved collection.
    let mut live_bindings_spec: LiveBindings = live_spec
        .iter()
        .flat_map(|spec| {
            spec.resolved_inactive_bindings()
                .chain(spec.resolved_bindings())
        })
        .map(|(binding, resolved)| {
            (
                binding.resource_path.as_slice(),
                (binding, resolved.map(|(collection, _identity)| collection)),
            )
        })
        .collect();

    let scope_bindings = scope.push_prop("bindings");

    // Map enumerated binding models into paired validation requests.
    let bindings_model_len = bindings_model.len();
    let bindings: Vec<(
        models::ResourcePath,
        models::MaterializationBinding,
        Option<String>,
        Option<materialize::request::validate::Binding>,
    )> = bindings_model
        .into_iter()
        .enumerate()
        .map(|(index, model)| {
            walk_materialization_binding(
                scope_bindings.push_item(index),
                pub_id,
                on_incompatible_schema_change,
                model,
                built_collections,
                trial_stores,
                materialization,
                shards.disable,
                &live_bindings_model,
                &live_bindings_spec,
                &mut model_fixes,
                &mut auto_disabled_bindings,
                errors,
            )
        })
        .collect();

    // Disable the whole task if any binding requested it (group-by change with onIncompatibleSchemaChange: disableTask).
    if let Some(reason) = bindings
        .iter()
        .filter_map(|(_, _, disable_task, _)| disable_task.as_ref())
        .next()
    {
        model_fixes.push(format!(
            "disabling materialization due to {reason} (onIncompatibleSchemaChange: disableTask)",
        ));
        shards.disable = true;
    }

    // We've completed all cheap validation checks.
    // If we've already encountered errors then stop now.
    if !errors.is_empty() {
        return None;
    }

    // Filter to validation requests of active bindings, interning the source
    // collection of each into the request's shared table. Two bindings of one
    // collection intern separately if their `group_by` rewrote `key` or
    // `projections` differently.
    let mut interner = linked::Interner::default();
    let bindings_validate: Vec<materialize::request::validate::Binding> = bindings
        .iter()
        .filter_map(|(_path, _model, _disable_task, validate)| validate.as_ref())
        .map(|binding| materialize::request::validate::Binding {
            resource_config_json: binding.resource_config_json.clone(),
            collection: None,
            field_config_json_map: binding.field_config_json_map.clone(),
            backfill: binding.backfill,
            group_by: binding.group_by.clone(),
            collection_index: interner.intern(
                binding
                    .collection
                    .clone()
                    .expect("active binding resolved its source collection"),
            ),
        })
        .collect();
    let bindings_validate_len = bindings_validate.len();
    let project_root = super::project_root(&scope.flatten());

    let mut validate_request = materialize::request::Validate {
        name: materialization.to_string(),
        connector_type,
        config_json: config_json.clone(),
        bindings: bindings_validate,
        last_materialization: live_spec.cloned(),
        last_version: if expect_build_id.is_zero() {
            String::new()
        } else {
            expect_build_id.to_string()
        },
        linked_collections: Vec::new(),
        secrets: secrets_spec.clone(),
        project_root: project_root.clone(),
    };
    linked::install_materialize_validate(&mut validate_request, interner, indirect_specs);

    let no_op = noop_materializations || shards.disable;
    let (mut validated_response, network_ports, connector_spec) = super::validate_connector(
        scope,
        connectors,
        no_op,
        data_plane_id,
        shards.log_level.as_deref(),
        execution.clone(),
        connector::request::Kind::Materialize(materialize::Request {
            kind: Some(materialize::request::Kind::Validate(Box::new(
                validate_request,
            ))),
            ..Default::default()
        }),
        |response| match response {
            connector::response::Kind::Materialize(materialize::Response {
                kind: Some(materialize::response::Kind::Validated(validated)),
                ..
            }) => Some(validated),
            _ => None,
        },
        errors,
    )
    .await?;

    let network_ports = match &endpoint {
        models::MaterializationEndpoint::Python(python) => {
            crate::custom::network_ports(&python.spec)
        }
        _ => network_ports,
    };

    let declared = match &endpoint {
        models::MaterializationEndpoint::Python(python) if noop_materializations => {
            python.spec.config_schema.as_ref()
        }
        _ => None,
    };
    crate::secrets::walk_plaintext(
        scope,
        "materialization",
        materialization,
        &secrets_ctx,
        declared.map_or(&connector_spec.config_schema_json[..], |schema| {
            schema.get().as_bytes()
        }),
        errors,
    );

    // A no-op validation has no Spec of the connector to check against.
    // The checks run once the connector does.
    if !no_op {
        walk_resource_annotations(
            scope,
            sources.as_ref(),
            target_naming.is_some(),
            &connector_spec.resource_config_schema_json,
            errors,
        );
    }

    super::validate_generated_files(
        scope,
        &project_root,
        &mut validated_response.generated_files,
        errors,
    );

    if let models::MaterializationEndpoint::Python(python) = &endpoint {
        crate::custom::retain_generated_files(
            materialization,
            &project_root,
            &python.files,
            &mut validated_response.generated_files,
        );
    }

    let materialize::response::Validated {
        bindings: bindings_validated,
        generated_files: _,
    } = &validated_response;

    if bindings_validate_len != bindings_validated.len() {
        Error::WrongConnectorBindings {
            expect: bindings_validate_len,
            got: bindings_validated.len(),
        }
        .push(scope, errors);
    }

    // Join binding models and their Validate requests with their Validated responses.
    let bindings = bindings.into_iter().scan(
        bindings_validated.into_iter(),
        |validated, (path, model, _disable_task, validate)| {
            if let Some(validate) = validate {
                validated
                    .next()
                    .map(|validated| (path, model, Some((validate, validated))))
            } else {
                Some((path, model, None))
            }
        },
    );

    let mut bindings_path = Vec::with_capacity(bindings_model_len);
    let mut bindings_model = Vec::with_capacity(bindings_model_len);
    let mut bindings_spec = Vec::with_capacity(bindings_validate_len);
    let mut n_meta_updated = 0;
    // Source collections of the built spec, interned into its own table: the
    // table of the Validate request covers active bindings only.
    let mut interner = linked::Interner::default();

    // Map `bindings` into destructured binding models and built specs.
    for (index, (mut path, mut model, validate_validated)) in bindings.into_iter().enumerate() {
        let Some((validate, validated)) = validate_validated else {
            bindings_path.push(path);
            bindings_model.push(model);
            continue;
        };
        let scope = scope_bindings.push_item(index);

        let materialize::request::validate::Binding {
            resource_config_json,
            collection,
            field_config_json_map: _,
            backfill: _, // Same as `model.backfill`.
            group_by,
            collection_index: _,
        } = validate;
        let collection = collection.unwrap();

        let materialize::response::validated::Binding {
            case_insensitive_fields,
            delta_updates,
            resource_path: validated_path,
            ser_policy,
            ..
        } = validated;

        // Validate the list-form `projection_constraints`, mirroring the
        // Go-side Response_Validated_Binding.Validate(): each entry must name a
        // field and carry a constraint. Malformed entries are dropped by
        // `normalize_constraints`, so they're caught here against the raw response.
        for (index, pc) in validated.projection_constraints.iter().enumerate() {
            if pc.field.is_empty() {
                Error::Connector {
                    detail: anyhow::anyhow!(
                        "connector returned a projection constraint with an empty field (index {index})"
                    ),
                }
                .push(scope, errors);
            }
            if pc.constraint.is_none() {
                Error::Connector {
                    detail: anyhow::anyhow!(
                        "connector returned a projection constraint with no constraint for field {:?}",
                        pc.field
                    ),
                }
                .push(scope, errors);
            }
        }

        let normalized_constraints = field_selection::normalize_constraints(validated);

        for (field, constraints) in &normalized_constraints {
            use materialize::response::validated::constraint::Type;
            for constraint in constraints {
                let type_ = Type::try_from(constraint.r#type);
                if matches!(type_, Ok(Type::Invalid) | Err(_)) {
                    Error::Connector {
                        detail: anyhow::anyhow!(
                            "connector returned invalid constraint for field {field}: {type_:?}"
                        ),
                    }
                    .push(scope, errors);
                }
            }
        }

        if validated_path.is_empty() {
            Error::BindingMissingResourcePath {
                entity: "materialization",
            }
            .push(scope, errors);
        } else if path != *validated_path {
            path = validated_path.clone();
            model.resource = super::store_resource_meta(&model.resource, &path);
            n_meta_updated += 1;
        }

        // Map to the live binding now that we have a validated resource path.
        let live_spec: Option<&flow::materialization_spec::Binding> = live_bindings_spec
            .get(path.as_slice())
            .map(|(binding, _collection)| *binding);

        if let Some(live_spec) = live_spec {
            if model.backfill < live_spec.backfill {
                model_fixes.push(format!("restored `backfill` of resource {path:?}"));
                model.backfill = live_spec.backfill;
            }
        }

        let (field_selection, conflicts) = field_selection::evaluate(
            *case_insensitive_fields,
            &collection.projections,
            group_by,
            live_spec,
            &model,
            &normalized_constraints,
        );

        // "Incompatible" conflicts have different treatment compared to other conflicts.
        let (conflicts_incompatible, conflicts_other): (Vec<_>, Vec<_>) =
            conflicts.into_iter().partition(|conflict| {
                matches!(
                    conflict.reject,
                    field_selection::Reject::ConnectorIncompatible { .. }
                )
            });

        let (policy, trial_detail) = resolve_on_incompatible_schema_change(
            model.on_incompatible_schema_change,
            on_incompatible_schema_change,
            &collection,
            trial_stores,
        );
        match (
            !conflicts_other.is_empty(),
            !conflicts_incompatible.is_empty(),
            policy,
        ) {
            (false, false, _) => {
                // No conflicts.
            }
            (true, _, _) => {
                for conflict in conflicts_other {
                    Error::FieldConflict(conflict).push(scope, errors);
                }
            }
            (false, true, models::OnIncompatibleSchemaChange::Abort) => {
                for conflict in conflicts_incompatible {
                    Error::AbortOnIncompatibleSchemaChange {
                        this_entity: materialization.to_string(),
                        inner: Box::new(Error::FieldConflict(conflict)),
                    }
                    .push(scope, errors);
                }
            }
            (false, true, models::OnIncompatibleSchemaChange::Backfill) => {
                model_fixes.push(format!(
                    "backfilling binding {path:?} due to incompatible field selection (onIncompatibleSchemaChange: backfill)",
                ));
                model.backfill += 1;

                // Note that `field_selection` is valid given our backfill.
            }
            (false, true, models::OnIncompatibleSchemaChange::DisableBinding) => {
                model_fixes.push(format!(
                    "disabling binding {path:?} due to incompatible field selection (onIncompatibleSchemaChange: disableBinding)",
                ));
                auto_disabled_bindings.push(models::status::AutoDisabledBinding {
                    resource_path: path.clone(),
                    collection: model.source.collection().clone(),
                    reason: models::status::AutoDisabledReason::IncompatibleSchemaChange,
                    detail: conflicts_incompatible.iter().join("; ") + trial_detail,
                    pub_id,
                });
                model.disable = true;

                // Loop now to skip building a spec.
                bindings_path.push(path);
                bindings_model.push(model);
                continue;
            }
            (false, true, models::OnIncompatibleSchemaChange::DisableTask) => {
                model_fixes.push(format!(
                    "disabling materialization due to incompatible field selection of binding {path:?} (onIncompatibleSchemaChange: disableTask)",
                ));
                shards.disable = true;

                // No need to continue. All `binding_specs` will be discarded later.
            }
        }

        // Build a partition LabelSelector for this source.
        let (source_partitions, not_before, not_after) = match &model.source {
            models::Source::Collection(_name) => (None, None, None),
            models::Source::Source(models::FullSource {
                name: _,
                partitions,
                not_before,
                not_after,
            }) => (partitions.as_ref(), not_before.as_ref(), not_after.as_ref()),
        };
        let partition_selector = Some(assemble::journal_selector(&collection, source_partitions));

        // Build a state key and read suffix using the validated resource path.
        let state_key = assemble::encode_state_key(&path, model.backfill);
        let journal_read_suffix = format!("materialize/{materialization}/{state_key}");

        let spec = flow::materialization_spec::Binding {
            resource_config_json,
            resource_path: path.clone(),
            collection: None,
            partition_selector,
            priority: model.priority,
            field_selection: Some(field_selection),
            delta_updates: *delta_updates,
            deprecated_shuffle: None,
            journal_read_suffix,
            not_before: not_before.map(assemble::pb_datetime),
            not_after: not_after.map(assemble::pb_datetime),
            backfill: model.backfill,
            state_key,
            ser_policy: *ser_policy,
            collection_index: interner.intern(collection),
        };

        bindings_path.push(path);
        bindings_model.push(model);
        bindings_spec.push(spec);
    }

    if n_meta_updated != 0 {
        model_fixes.push(format!(
            "updated resource /_meta of {n_meta_updated} bindings"
        ));
    }

    super::validate_resource_paths(
        scope,
        "materialization",
        bindings_path.len(),
        |index| &bindings_path[index],
        errors,
    );

    // Enforce that Dekaf materializations cannot be reset.
    if let models::MaterializationEndpoint::Dekaf(_) = &endpoint
        && reset
    {
        Error::DekafMaterializationCannotReset {
            materialization: materialization.to_string(),
        }
        .push(scope, errors);
    }

    // Determine the correct shard_id_prefix to use and its generation_id,
    // which is regenerated if `reset` is true or if this is a new materialization.
    let shard_id_prefix = if let Some(flow::MaterializationSpec {
        shard_template: Some(shard_template),
        ..
    }) = live_spec
        && !reset
    {
        shard_template.id.clone()
    } else {
        if live_spec.is_some() {
            model_fixes.push(format!("reset materialization to new generation {pub_id}"));
        }
        let generation_id = if let models::MaterializationEndpoint::Dekaf(_) = &endpoint {
            // Dekaf materializations don't have shards or recovery logs,
            // and thus don't need to distinguish across distinct generations.
            // We use zero to have a predictable shard template ID for use with
            // the authorization API.
            models::Id::zero()
        } else {
            pub_id
        };

        assemble::shard_id_prefix(
            generation_id,
            materialization,
            labels::TASK_TYPE_MATERIALIZATION,
        )
    };

    // If `shards.disable` was or has become true, then all live bindings are inactive.
    // Otherwise remove built bindings from `live_bindings_spec`, and the remainder must be inactive.
    let inactive_bindings = if shards.disable {
        // Discarded active bindings take their interned collections with them,
        // so that the built table has no entry which no binding references.
        bindings_spec.clear();
        interner = linked::Interner::default();
        inactive_bindings(&mut interner, &live_bindings_spec)
    } else {
        for binding in &bindings_spec {
            live_bindings_spec.remove(binding.resource_path.as_slice());
        }
        inactive_bindings(&mut interner, &live_bindings_spec)
    };

    let recovery_log_template = assemble::recovery_log_template(
        build_id,
        materialization,
        labels::TASK_TYPE_MATERIALIZATION,
        &shard_id_prefix,
        recovery_stores,
    );
    let has_disk =
        persistent_disk.is_some() && matches!(endpoint, models::MaterializationEndpoint::Python(_));
    let disk_journal_template = has_disk.then(|| {
        assemble::disk_journal_template(
            build_id,
            materialization,
            labels::TASK_TYPE_MATERIALIZATION,
            &shard_id_prefix,
            recovery_stores,
        )
    });
    let hostname = super::shard_hostname(
        live_spec.and_then(|l| l.shard_template.as_ref()),
        init_vector,
        &shard_id_prefix,
    );
    let shard_template = assemble::shard_template(
        build_id,
        materialization,
        labels::TASK_TYPE_MATERIALIZATION,
        &shards,
        &shard_id_prefix,
        false, // Don't disable wait_for_ack.
        &hostname,
        &network_ports,
    );
    let triggers_json: bytes::Bytes = match &triggers {
        None => bytes::Bytes::new(),
        Some(t) => {
            validate_triggers(scope.push_prop("triggers"), &t.config, errors);
            bytes::Bytes::from(serde_json::to_vec(t).expect("triggers must serialize"))
        }
    };
    let sync_schedule_json: bytes::Bytes = match &sync_schedule {
        None => bytes::Bytes::new(),
        Some(sync_schedule) => {
            let scope = scope.push_prop("syncSchedule");
            if let Err(detail) = sync_schedule.validate() {
                Error::SyncScheduleInvalid { detail }.push(scope, errors);
            }
            bytes::Bytes::from(
                serde_json::to_vec(sync_schedule).expect("sync schedule must serialize"),
            )
        }
    };

    let mut spec = flow::MaterializationSpec {
        name: materialization.to_string(),
        connector_type,
        config_json,
        bindings: bindings_spec,
        recovery_log_template: Some(recovery_log_template),
        disk_journal_template,
        shard_template: Some(shard_template),
        network_ports,
        inactive_bindings,
        triggers_json,
        created_at: crate::created_at_date(
            live_spec.map(|s| s.created_at.as_str()),
            control_id,
            pub_id,
        ),
        sync_schedule_json,
        linked_collections: Vec::new(),
        secrets: secrets_spec,
        connector_spec: (!no_op).then(|| Box::new(connector_spec)),
        execution,
    };
    linked::install_materialization_spec(&mut spec, interner, indirect_specs);

    let model = models::MaterializationDef {
        source: sources,
        target_naming,
        on_incompatible_schema_change,
        endpoint,
        secrets,
        persistent_disk,
        vmm,
        egress,
        bindings: bindings_model,
        shards,
        expect_pub_id: None,
        triggers,
        sync_schedule,
        delete: false,
        reset: false,
    };

    // Compute the dependency hash after we're done with any potential modifications of the model,
    // since disabling a binding would change the hash.
    let dependency_hash = dependencies.compute_hash(&model);
    Some(tables::BuiltMaterialization {
        materialization: materialization.clone(),
        scope: scope.flatten(),
        control_id,
        data_plane_id,
        dependency_hash,
        expect_build_id,
        expect_pub_id,
        is_touch: is_touch && model_fixes.is_empty(),
        model: Some(model),
        model_fixes,
        auto_disabled_bindings,
        previous_spec: live_spec.cloned(),
        spec: Some(spec),
        validated: Some(validated_response),
    })
}

fn walk_materialization_binding<'a>(
    scope: Scope<'a>,
    pub_id: models::Id,
    default_on_incompatible_schema_change: Option<models::OnIncompatibleSchemaChange>,
    mut model: models::MaterializationBinding,
    built_collections: &'a tables::BuiltCollections,
    trial_stores: &BTreeSet<String>,
    catalog_name: &models::Materialization,
    disable: bool,
    live_bindings_model: &BTreeMap<Vec<String>, &models::MaterializationBinding>,
    live_bindings_spec: &LiveBindings,
    model_fixes: &mut Vec<String>,
    auto_disabled_bindings: &mut Vec<models::status::AutoDisabledBinding>,
    errors: &mut tables::Errors,
) -> (
    models::ResourcePath,           // Path extracted from the model resource.
    models::MaterializationBinding, // Model with fixes applied.
    Option<String>,                 // Should we disable the task due to onIncompatibleSchemaChange?
    Option<materialize::request::validate::Binding>, // Validate request if active.
) {
    let model_path = super::load_resource_meta_path(model.resource.get().as_bytes());

    if model.disable {
        // A disabled binding may reference a non-extant collection.
        return (model_path, model, None, None);
    }

    let live_model = live_bindings_model.get(&model_path);
    let live_entry = live_bindings_spec.get(model_path.as_slice());
    let live_spec = live_entry.map(|(binding, _collection)| *binding);
    let live_collection = live_entry.and_then(|(_binding, collection)| *collection);
    let modified_source = Some(&model.source) != live_model.map(|l| &l.source);

    // We must resolve the source collection to continue.
    let (source, source_partitions) = match &model.source {
        models::Source::Collection(collection) => (collection, None),
        models::Source::Source(models::FullSource {
            name,
            partitions,
            not_before,
            not_after,
        }) => {
            if let (Some(not_before), Some(not_after)) = (not_before, not_after) {
                if not_before > not_after {
                    Error::NotBeforeAfterOrder.push(scope.push_prop("source"), errors);
                }
            }
            (name, partitions.as_ref())
        }
    };
    let Some((mut source_spec, _)) = reference::walk_reference(
        scope,
        "materialization binding",
        || {
            if !model_path.is_empty() {
                model_path.join(".")
            } else {
                model.resource.get().to_string()
            }
        },
        source,
        built_collections,
        modified_source.then_some(errors),
    ) else {
        model_fixes.push(format!("disabled binding of deleted collection {source}"));
        model.disable = true;
        return (model_path, model, None, None);
    };

    if disable {
        // Perform no further validations if the task is disabled.
        return (model_path, model, None, None);
    }

    if let Some(selector) = source_partitions {
        collection::walk_selector(scope, &source_spec, &selector, errors);
    }

    let field_config_json_map: BTreeMap<String, bytes::Bytes>;
    let (group_by_fields, group_by_ptrs): (Vec<String>, Vec<String>);
    (
        model.fields,
        field_config_json_map,
        group_by_fields,
        group_by_ptrs,
    ) = walk_materialization_fields(
        scope.push_prop("fields"),
        model.fields,
        &source_spec,
        live_model.map(|l| &l.fields),
        live_spec.and_then(|s| s.field_selection.as_ref()),
        model_fixes,
        errors,
    );

    let (on_incompatible_schema_change, trial_detail) = resolve_on_incompatible_schema_change(
        model.on_incompatible_schema_change,
        default_on_incompatible_schema_change,
        &source_spec,
        trial_stores,
    );

    // Was this binding's source collection reset under its current backfill count?
    let was_reset = live_spec.is_some_and(|live_spec| {
        live_spec.backfill == model.backfill
            && super::collection_was_reset(&source_spec, live_collection)
    });
    // Has the effective group-by key of the live materialization changed?
    let group_by_changed = live_spec
        // Reset already implies a backfill.
        .filter(|_| !was_reset)
        // An increased backfill count permits a group-by change.
        .filter(|live| model.backfill <= live.backfill)
        // Delta-updates bindings may change their group-by at any time.
        .filter(|live| !live.delta_updates)
        .and_then(|live| live.field_selection.as_ref())
        .map(|fields| &fields.keys)
        .filter(|live_group_by| *live_group_by != &group_by_fields);

    match (was_reset, on_incompatible_schema_change) {
        (false, _) => {}
        (true, models::OnIncompatibleSchemaChange::Abort) => {
            Error::AbortOnIncompatibleSchemaChange {
                this_entity: catalog_name.to_string(),
                inner: Box::new(Error::SourceCollectionWasReset {
                    collection: source.to_string(),
                }),
            }
            .push(scope, errors);
            return (model_path, model, None, None);
        }
        (true, _) => {
            model_fixes.push(format!("backfilled binding of reset collection {source}"));
            model.backfill += 1;
        }
    }

    match (group_by_changed, on_incompatible_schema_change) {
        (None, _) => {}
        (Some(live_group_by), models::OnIncompatibleSchemaChange::Abort) => {
            Error::AbortOnIncompatibleSchemaChange {
                this_entity: catalog_name.to_string(),
                inner: Box::new(Error::GroupByChanged {
                    path: model_path.clone(),
                    live: live_group_by.clone(),
                    draft: group_by_fields.clone(),
                }),
            }
            .push(scope, errors);
            return (model_path, model, None, None);
        }
        (Some(live_group_by), models::OnIncompatibleSchemaChange::Backfill) => {
            model_fixes.push(format!(
                "backfilled binding {model_path:?} due to group-by change from {live_group_by:?} to {group_by_fields:?}",
            ));
            model.backfill += 1;
        }
        (Some(live_group_by), models::OnIncompatibleSchemaChange::DisableBinding) => {
            model_fixes.push(format!(
                "disabling binding {model_path:?} due to group-by change from {live_group_by:?} to {group_by_fields:?}",
            ));
            auto_disabled_bindings.push(models::status::AutoDisabledBinding {
                resource_path: model_path.clone(),
                collection: source.clone(),
                reason: models::status::AutoDisabledReason::IncompatibleSchemaChange,
                detail: format!(
                    "group-by key changed from {live_group_by:?} to {group_by_fields:?}{trial_detail}"
                ),
                pub_id,
            });
            model.disable = true;
            return (model_path, model, None, None);
        }
        (Some(live_group_by), models::OnIncompatibleSchemaChange::DisableTask) => {
            // Caller handles disabling the task.
            let reason = format!(
                "binding {model_path:?} group-by change from {live_group_by:?} to {group_by_fields:?}",
            );
            return (model_path, model, Some(reason), None);
        }
    }

    // `key` and `projections` of the binding's collection must be consistent
    // with `group_by`. A `group_by` which differs from the collection key
    // deep-copies the collection, and the binding no longer shares it.
    if source_spec.key != group_by_ptrs
        || source_spec.projections.iter().any(|projection| {
            projection.is_primary_key != group_by_fields.contains(&projection.field)
        })
    {
        let source_spec = proto_flow::Arc::make_mut(&mut source_spec);
        source_spec.key = group_by_ptrs;
        for projection in source_spec.projections.iter_mut() {
            projection.is_primary_key = group_by_fields.contains(&projection.field);
        }
    }

    // The binding inlines its collection while it's detached from a request:
    // interning happens in `walk_materialization`, which holds the shared table.
    let validate = materialize::request::validate::Binding {
        resource_config_json: super::strip_resource_meta(&model.resource),
        collection: Some(source_spec),
        field_config_json_map,
        backfill: model.backfill,
        group_by: group_by_fields,
        collection_index: 0,
    };

    (model_path, model, None, Some(validate))
}

fn resolve_on_incompatible_schema_change(
    binding: Option<models::OnIncompatibleSchemaChange>,
    task: Option<models::OnIncompatibleSchemaChange>,
    source: &flow::CollectionSpec,
    trial_stores: &BTreeSet<String>,
) -> (models::OnIncompatibleSchemaChange, &'static str) {
    if let Some(policy) = binding.or(task) {
        return (policy, "");
    }

    let is_trial = source
        .partition_template
        .as_ref()
        .and_then(|journal| journal.fragment.as_ref())
        .and_then(|fragment| fragment.stores.first())
        .is_some_and(|store| trial_stores.contains(store));
    if is_trial {
        (
            models::OnIncompatibleSchemaChange::DisableBinding,
            "\n\nThis binding was disabled because its source collection uses Estuary trial storage as its primary store. Automatically backfilling could rebuild the destination from incomplete history.",
        )
    } else {
        (models::OnIncompatibleSchemaChange::Backfill, "")
    }
}

/// Verifies that the connector's resource config schema has the annotated
/// locations which `source` and `targetNaming` will write into the
/// resources of generated bindings.
fn walk_resource_annotations(
    scope: Scope,
    source: Option<&models::SourceType>,
    target_naming: bool,
    resource_config_schema_json: &[u8],
    errors: &mut tables::Errors,
) {
    let source = match source {
        Some(models::SourceType::Configured(source)) => Some(source),
        Some(models::SourceType::Simple(_)) => None,
        None if !target_naming => return,
        None => None,
    };

    let pointers = match std::str::from_utf8(resource_config_schema_json)
        .map_err(anyhow::Error::from)
        .and_then(tables::utils::pointer_for_schema)
    {
        Ok(pointers) => pointers,
        Err(detail) => {
            Error::ResourceSchemaAnnotations { detail }.push(scope, errors);
            return;
        }
    };

    if target_naming && pointers.x_schema_name.is_none() {
        Error::TargetNamingWithoutSchemaName.push(scope.push_prop("targetNaming"), errors);
    }
    let Some(source) = source else {
        return;
    };
    let scope = scope.push_prop("source");

    if source.delta_updates && pointers.x_delta_updates.is_none() {
        Error::SourceDeltaUpdatesUnsupported.push(scope.push_prop("deltaUpdates"), errors);
    }
    // TODO(js): Remove this check once we finish the target naming migration
    if source.target_naming == models::TargetNaming::WithSchema && pointers.x_schema_name.is_none()
    {
        Error::SourceTargetSchemaUnsupported.push(scope.push_prop("targetNaming"), errors);
    }
}

/// Carry live bindings over as inactive bindings of the spec being built,
/// re-interning each resolved collection into `interner`: an index into the
/// *live* spec's table is meaningless in the spec we're building, so it's never
/// copied across generations. A binding whose collection doesn't resolve is
/// dropped, as the live spec which gave it meaning is malformed.
fn inactive_bindings(
    interner: &mut linked::Interner,
    live_bindings_spec: &LiveBindings,
) -> Vec<flow::materialization_spec::Binding> {
    live_bindings_spec
        .values()
        .filter_map(|(binding, collection)| {
            Some(flow::materialization_spec::Binding {
                collection: None,
                collection_index: interner.intern((*collection)?.clone()),
                ..(*binding).clone()
            })
        })
        .collect()
}

fn walk_materialization_fields(
    scope: Scope,
    model: models::MaterializationFields,
    collection: &flow::CollectionSpec,
    live_model: Option<&models::MaterializationFields>,
    live_selection: Option<&flow::FieldSelection>,
    model_fixes: &mut Vec<String>,
    errors: &mut tables::Errors,
) -> (
    models::MaterializationFields,  // `model` with fixes.
    BTreeMap<String, bytes::Bytes>, // `field_config` for the connector.
    Vec<String>,                    // Effective group-by key fields of the binding.
    Vec<String>,                    // Effective group-by key pointers of the binding.
) {
    let models::MaterializationFields {
        group_by,
        require,
        mut exclude,
        recommended,
    } = model;

    let flow::CollectionSpec {
        key,
        name: source,
        projections,
        ..
    } = collection;

    // Temporary migration which adds `groupBy` as needed to materialization
    // bindings which are using non-canonical projections for their group-by.
    // TODO(johnny): Remove once all materializations have been migrated.
    let group_by = temporary_group_by_migration(group_by, live_selection, collection, model_fixes);

    let live_exclude = live_model.map(|l| l.exclude.as_slice()).unwrap_or_default();

    let mut effective_group_by_fields = Vec::new();
    let mut effective_group_by_ptrs = Vec::new();
    let mut field_config = BTreeMap::new();

    // Enforce each `groupBy` field is present in projections and is a key-able type.
    for (index, field) in group_by.iter().enumerate() {
        let scope = scope.push_prop("groupBy");
        let scope = scope.push_item(index);

        let Some(proj) = projections.iter().find(|p| p.field == field.as_str()) else {
            Error::NoSuchProjection {
                category: "groupBy".to_string(),
                field: field.to_string(),
                collection: source.clone(),
            }
            .push(scope, errors);
            continue;
        };

        let ty_set = proj
            .inference
            .as_ref()
            .map(|inf| types::Set::from_iter(&inf.types))
            .unwrap_or(types::INVALID);

        if !ty_set.is_keyable_type() {
            Error::GroupByWrongType {
                field: field.to_string(),
                type_: ty_set,
            }
            .push(scope, errors);
        }
        effective_group_by_fields.push(field.to_string());
        effective_group_by_ptrs.push(proj.ptr.to_string());
    }

    if effective_group_by_fields.is_empty() {
        // Fall back to the canonical projections of collection key fields.
        effective_group_by_fields.extend(
            key.iter()
                .map(|k| k.strip_prefix("/").unwrap_or(k).to_string()),
        );
        effective_group_by_ptrs.extend(key.iter().cloned());
    }

    for (field, config) in &require {
        let scope = scope.push_prop("require");
        let scope = scope.push_prop(field);

        if projections.iter().any(|p| p.field == field.as_str()) {
            field_config.insert(field.to_string(), config.to_string().into());
        } else {
            Error::NoSuchProjection {
                category: "required".to_string(),
                field: field.to_string(),
                collection: source.clone(),
            }
            .push(scope, errors);
        }
    }

    let mut index = 0;
    exclude.retain(|field| {
        let scope = scope.push_prop("exclude");
        let scope = scope.push_item(index);
        index += 1;

        if projections.iter().any(|p| p.field == field.as_str()) {
            true // Matches an existing collection projection.
        } else if live_exclude.contains(field) {
            // This exclusion doesn't match a collection projection,
            // but it also wasn't added by this draft.
            // This implies the projection was removed from the source collection,
            // and we should react by removing the exclusion rather than error.
            model_fixes.push(format!(
                "removed dropped exclude projection {field} of source collection {source}"
            ));
            false
        } else {
            Error::NoSuchProjection {
                category: "exclude".to_string(),
                field: field.to_string(),
                collection: source.clone(),
            }
            .push(scope, errors);
            false
        }
    });

    let model = models::MaterializationFields {
        group_by,
        require,
        exclude,
        recommended,
    };

    (
        model,
        field_config,
        effective_group_by_fields,
        effective_group_by_ptrs,
    )
}

fn temporary_group_by_migration(
    group_by: Vec<models::Field>,
    live_selection: Option<&flow::FieldSelection>,
    collection: &flow::CollectionSpec,
    model_fixes: &mut Vec<String>,
) -> Vec<models::Field> {
    if !group_by.is_empty() {
        return group_by; // Don't touch.
    }
    let Some(live) = live_selection else {
        return Vec::new(); // Cannot migrate without a live selection.
    };

    // Determine the canonical collection group-by.
    let canonical_fields = collection.key.iter().map(|f| &f[1..]);

    // Don't migrate if the live selection is already canonical.
    if canonical_fields.eq(live.keys.iter()) {
        return Vec::new();
    }

    // Map live selection keys into the pointers of their projections.
    let live_ptrs = live.keys.iter().map(|field| {
        if let Ok(ind) = collection
            .projections
            .binary_search_by_key(&field, |p| &p.field)
        {
            collection.projections[ind].ptr.as_str()
        } else {
            ""
        }
    });

    // Require that the live selection pointers match the collection key,
    // despite using different fields.
    if !live_ptrs.eq(collection.key.iter()) {
        return Vec::new();
    }

    model_fixes.push("added groupBy for migrated non-canonical key".to_string());

    live.keys
        .iter()
        .map(|field| models::Field::new(field))
        .collect()
}

fn validate_triggers(
    scope: Scope,
    triggers: &[models::TriggerConfig],
    errors: &mut tables::Errors,
) {
    let placeholder = models::TriggerVariables::placeholder();

    for (index, trigger) in triggers.iter().enumerate() {
        let scope = scope.push_item(index);

        match url::Url::parse(&trigger.url) {
            Err(err) => {
                Error::TriggerInvalidUrl {
                    index,
                    detail: err.to_string(),
                }
                .push(scope, errors);
            }
            Ok(url) if url.scheme() != "http" && url.scheme() != "https" => {
                Error::TriggerInvalidUrl {
                    index,
                    detail: format!(
                        "unsupported scheme '{}', must be http or https",
                        url.scheme()
                    ),
                }
                .push(scope, errors);
            }
            _ => {}
        }

        if trigger.timeout.is_zero() {
            Error::TriggerInvalidTimeout { index }.push(scope, errors);
        }

        // Use the trigger's header keys with placeholder values so that
        // `{{headers.Name}}` references pass strict mode validation without
        // needing real (possibly encrypted) secret values.
        let placeholder_headers: std::collections::BTreeMap<String, String> = trigger
            .headers
            .keys()
            .map(|k| {
                let key = k.strip_suffix("_sops").unwrap_or(k).to_string();
                (key, "placeholder".to_string())
            })
            .collect();
        let context = models::build_template_context(&placeholder, &placeholder_headers);

        match models::render_payload_template(&trigger.payload_template, &context) {
            Err(err) => {
                Error::TriggerTemplateInvalid {
                    index,
                    detail: err.to_string(),
                }
                .push(scope, errors);
            }
            Ok(rendered) => {
                if let Err(err) = serde_json::from_str::<serde_json::Value>(&rendered) {
                    Error::TriggerTemplateInvalidJson {
                        index,
                        detail: err.to_string(),
                    }
                    .push(scope, errors);
                }
            }
        }
    }
}

#[cfg(test)]
mod test {
    #[test]
    fn incompatible_schema_policy() {
        use models::OnIncompatibleSchemaChange as Policy;

        const GCS: &str = "gs://estuary-trial/collection-data/";
        let trial_stores = [GCS.to_string()].into();

        let mut source = proto_flow::flow::CollectionSpec::default();
        let mut results = Vec::new();
        for (label, stores, binding, task) in [
            ("no stores", vec![], None, None),
            ("trial primary", vec![GCS], None, None),
            ("durable primary", vec!["gs://durable/", GCS], None, None),
            ("different prefix", vec!["gs://estuary-trial/"], None, None),
            ("task backfill", vec![GCS], None, Some(Policy::Backfill)),
            (
                "binding backfill",
                vec![GCS],
                Some(Policy::Backfill),
                Some(Policy::Abort),
            ),
        ] {
            source.partition_template = Some(proto_gazette::broker::JournalSpec {
                fragment: Some(proto_gazette::broker::journal_spec::Fragment {
                    stores: stores.into_iter().map(str::to_string).collect(),
                    ..Default::default()
                }),
                ..Default::default()
            });
            results.push((
                label,
                super::resolve_on_incompatible_schema_change(binding, task, &source, &trial_stores),
            ));
        }
        insta::assert_debug_snapshot!(results);
    }
}
