use super::{Connectors, Error, Scope, indexed, linked, reference};
use proto_flow::{capture, connector, flow};
use std::collections::BTreeMap;
use tables::EitherOrBoth as EOB;
use xxhash_rust::xxh3::Xxh3;

/// Live bindings of a capture, indexed on resource path and paired with their
/// resolved collections. The live built spec may be in either encoding, so its
/// bindings are meaningless apart from the spec which resolves them.
type LiveBindings<'a> = BTreeMap<
    &'a [String],
    (
        &'a flow::capture_spec::Binding,
        Option<&'a proto_flow::Arc<flow::CollectionSpec>>,
    ),
>;

pub async fn walk_all_captures(
    pub_id: models::Id,
    build_id: models::Id,
    draft_captures: &tables::DraftCaptures,
    live_captures: &tables::LiveCaptures,
    built_collections: &tables::BuiltCollections,
    connectors: &Connectors<'_>,
    dependencies: &tables::Dependencies<'_>,
    noop_captures: bool,
    storage_mappings: &tables::StorageMappings,
    init_vector: &[u8],
    errors: &mut tables::Errors,
) -> tables::BuiltCaptures {
    // Outer join of live and draft captures.
    let it =
        live_captures.outer_join(
            draft_captures.iter().map(|r| (&r.capture, r)),
            |eob| match eob {
                EOB::Left(live) => Some(EOB::Left(live)),
                EOB::Right((_capture, draft)) => Some(EOB::Right(draft)),
                EOB::Both(live, (_capture, draft)) => Some(EOB::Both(live, draft)),
            },
        );

    let futures: Vec<_> = it
        .map(|eob| async {
            let mut local_errors = tables::Errors::new();

            let built_capture = walk_capture(
                pub_id,
                build_id,
                eob,
                built_collections,
                connectors,
                dependencies,
                noop_captures,
                storage_mappings,
                init_vector,
                &mut local_errors,
            )
            .await;

            (built_capture, local_errors)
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

/// Map a capture's endpoint into the connector Spec request used by
/// validation and by local flowctl commands.
pub fn capture_spec_request(
    endpoint: &models::CaptureEndpoint,
    shards: &models::ShardTemplate,
) -> capture::request::Spec {
    let (connector_type, config_json) = match endpoint {
        models::CaptureEndpoint::Connector(config) => (
            flow::capture_spec::ConnectorType::Image as i32,
            serde_json::to_string(config).unwrap().into(),
        ),
        models::CaptureEndpoint::Local(config) => (
            flow::capture_spec::ConnectorType::Local as i32,
            serde_json::to_string(config).unwrap().into(),
        ),
        models::CaptureEndpoint::Python(config) => (
            flow::capture_spec::ConnectorType::Image as i32,
            serde_json::to_string(&crate::custom::capture_python_connector(config, shards))
                .unwrap()
                .into(),
        ),
    };
    capture::request::Spec {
        connector_type,
        config_json,
    }
}

async fn walk_capture(
    pub_id: models::Id,
    build_id: models::Id,
    eob: EOB<&tables::LiveCapture, &tables::DraftCapture>,
    built_collections: &tables::BuiltCollections,
    connectors: &Connectors<'_>,
    dependencies: &tables::Dependencies<'_>,
    noop_captures: bool,
    storage_mappings: &tables::StorageMappings,
    init_vector: &[u8],
    errors: &mut tables::Errors,
) -> Option<tables::BuiltCapture> {
    let (
        capture,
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
    ) = match crate::walk_transition(pub_id, build_id, "capture", eob, storage_mappings, errors) {
        Ok(ok) => ok,
        Err(built) => return built,
    };
    let scope = Scope::new(scope);
    let mut model_fixes = Vec::new();

    let models::CaptureDef {
        auto_discover,
        endpoint,
        bindings: bindings_model,
        interval,
        redact_salt: model_redact_salt,
        secrets,
        persistent_disk,
        vmm,
        egress,
        shards,
        expect_pub_id: _,
        delete: _,
        reset,
    } = model;

    indexed::walk_catalog_name(scope, "capture", capture, models::Capture::regex(), errors);

    let indirect_specs = super::indirect_specs_flag(scope, &shards.flags, errors);
    let execution = super::walk_execution(
        scope,
        "capture",
        capture,
        models::CatalogType::Capture,
        vmm,
        persistent_disk.is_some(),
        egress.as_ref(),
        &shards,
        errors,
    );

    let max_bindings = crate::max_bindings(indirect_specs);

    if !shards.disable && bindings_model.len() > max_bindings {
        Error::TooManyBindings {
            entity: "capture",
            name: capture.to_string(),
            count: bindings_model.len(),
            limit: max_bindings,
        }
        .push(scope, errors);
        return None;
    }

    // Unwrap `endpoint` into a connector type and configuration.
    let capture::request::Spec {
        connector_type,
        config_json,
    } = capture_spec_request(&endpoint, &shards);

    if let models::CaptureEndpoint::Python(python) = &endpoint {
        let scope = scope.push_prop("endpoint");
        let scope = scope.push_prop("python");

        if !shards.uses_runtime_v2(models::CatalogType::Capture) {
            Error::RequireRuntimeV2 {
                entity: "capture",
                name: capture.to_string(),
                feature: "python",
                flag: models::ENABLE_RUNTIME_V2,
            }
            .push(scope, errors);
        }
        crate::custom::walk_python(
            scope,
            capture,
            &python.files,
            &python.config,
            &python.spec,
            errors,
        );
    }

    let secrets_spec = assemble::secrets(&secrets);
    let secrets_ctx = crate::secrets::Context::of_capture(&secrets, &endpoint);

    crate::secrets::walk_model(
        scope,
        "capture",
        capture,
        models::CatalogType::Capture,
        &shards,
        &secrets_ctx,
        errors,
    );

    // Index live binding models having a non-empty resource /_meta/path .
    let live_bindings_model: BTreeMap<Vec<String>, &models::CaptureBinding> = live_model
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

    // Target collections of this capture, resolved once each.
    let mut targets: BTreeMap<models::Collection, proto_flow::Arc<flow::CollectionSpec>> =
        BTreeMap::new();

    // Map enumerated binding models into their (possibly fixed) models, paired
    // with the stripped resource config of each *active* binding: one which
    // resolved its target collection and will be validated.
    let bindings_model_len = bindings_model.len();
    let bindings: Vec<(
        models::ResourcePath,
        models::CaptureBinding,
        Option<bytes::Bytes>,
    )> = bindings_model
        .into_iter()
        .enumerate()
        .map(|(index, model)| {
            walk_capture_binding(
                scope_bindings.push_item(index),
                model,
                built_collections,
                capture,
                shards.disable,
                &live_bindings_model,
                &live_bindings_spec,
                &mut targets,
                &mut model_fixes,
                errors,
            )
        })
        .collect();

    // Live binding models have served their purpose. The map is proportional
    // to the binding count, so release it before building the Validate request.
    std::mem::drop(live_bindings_model);

    // We've completed all cheap validation checks.
    // If we've already encountered errors then stop now.
    if !errors.is_empty() {
        return None;
    }

    // Filter to validation requests of active bindings, interning the target
    // collection of each into the request's shared table.
    let mut interner = linked::Interner::default();
    let bindings_validate: Vec<capture::request::validate::Binding> = bindings
        .iter()
        .filter_map(|(_path, model, resource_config)| {
            let resource_config_json = resource_config.as_ref()?.clone();
            Some(capture::request::validate::Binding {
                resource_config_json,
                collection: None,
                backfill: model.backfill,
                collection_index: interner.intern(targets[&model.target].clone()),
            })
        })
        .collect();
    let bindings_validate_len = bindings_validate.len();
    let project_root = super::project_root(&scope.flatten());

    let mut validate_request = capture::request::Validate {
        name: capture.to_string(),
        connector_type,
        config_json: config_json.clone(),
        bindings: bindings_validate,
        last_capture: live_spec.cloned(),
        last_version: if expect_build_id.is_zero() {
            String::new()
        } else {
            expect_build_id.to_string()
        },
        linked_collections: Vec::new(),
        secrets: secrets_spec.clone(),
        project_root: project_root.clone(),
    };
    linked::install_capture_validate(&mut validate_request, interner, indirect_specs);

    let no_op = noop_captures || shards.disable;
    let (mut validated_response, network_ports, connector_spec) = super::validate_connector(
        scope,
        connectors,
        no_op,
        data_plane_id,
        shards.log_level.as_deref(),
        execution.clone(),
        connector::request::Kind::Capture(capture::Request {
            kind: Some(capture::request::Kind::Validate(Box::new(validate_request))),
            ..Default::default()
        }),
        |response| match response {
            connector::response::Kind::Capture(capture::Response {
                kind: Some(capture::response::Kind::Validated(validated)),
                ..
            }) => Some(validated),
            _ => None,
        },
        errors,
    )
    .await?;

    let network_ports = match &endpoint {
        models::CaptureEndpoint::Python(python) => crate::custom::network_ports(&python.spec),
        _ => network_ports,
    };

    let declared = match &endpoint {
        models::CaptureEndpoint::Python(python) if noop_captures => {
            python.spec.config_schema.as_ref()
        }
        _ => None,
    };
    crate::secrets::walk_plaintext(
        scope,
        "capture",
        capture,
        &secrets_ctx,
        declared.map_or(&connector_spec.config_schema_json[..], |schema| {
            schema.get().as_bytes()
        }),
        errors,
    );

    super::validate_generated_files(
        scope,
        &project_root,
        &mut validated_response.generated_files,
        errors,
    );

    if let models::CaptureEndpoint::Python(python) = &endpoint {
        crate::custom::retain_generated_files(
            capture,
            &project_root,
            &python.files,
            &mut validated_response.generated_files,
        );
    }

    let capture::response::Validated {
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
        |validated, (path, model, resource_config)| {
            if let Some(resource_config) = resource_config {
                validated
                    .next()
                    .map(|validated| (path, model, Some((resource_config, validated))))
            } else {
                Some((path, model, None))
            }
        },
    );

    let mut bindings_path = Vec::with_capacity(bindings_model_len);
    let mut bindings_model = Vec::with_capacity(bindings_model_len);
    let mut bindings_spec = Vec::with_capacity(bindings_validate_len);
    let mut n_meta_updated = 0;
    // Target collections of the built spec, interned into its own table: the
    // table of the Validate request covers active bindings only.
    let mut interner = linked::Interner::default();

    // Map `bindings` into destructured binding models and built specs.
    for (index, (mut path, mut model, active_validated)) in bindings.into_iter().enumerate() {
        let Some((resource_config_json, validated)) = active_validated else {
            bindings_path.push(path);
            bindings_model.push(model);
            continue;
        };
        let scope = scope_bindings.push_item(index);

        let capture::response::validated::Binding {
            resource_path: validated_path,
        } = validated;

        if validated_path.is_empty() {
            Error::BindingMissingResourcePath { entity: "capture" }.push(scope, errors);
        } else if path != *validated_path {
            path = validated_path.clone();
            model.resource = super::store_resource_meta(&model.resource, &path);
            n_meta_updated += 1;
        }

        // Map to the live binding now that we have a validated resource path.
        let live_binding: Option<&flow::capture_spec::Binding> = live_bindings_spec
            .get(path.as_slice())
            .map(|(binding, _collection)| *binding);

        if let Some(live_spec) = live_binding {
            if model.backfill < live_spec.backfill {
                model_fixes.push(format!("restored `backfill` of resource {path:?}"));
                model.backfill = live_spec.backfill;
            }
        }

        // Build a state key using the validated resource path.
        let state_key = assemble::encode_state_key(&path, model.backfill);

        let spec = flow::capture_spec::Binding {
            resource_config_json,
            resource_path: path.clone(),
            collection: None,
            backfill: model.backfill,
            state_key,
            collection_index: interner.intern(targets[&model.target].clone()),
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
        "capture",
        bindings_path.len(),
        |index| &bindings_path[index],
        errors,
    );

    // Determine the correct shard_id_prefix to use and its generation_id,
    // which is regenerated if `reset` is true or if this is a new capture.
    let shard_id_prefix = if let Some(flow::CaptureSpec {
        shard_template: Some(shard_template),
        ..
    }) = live_spec
        && !reset
    {
        shard_template.id.clone()
    } else {
        if live_spec.is_some() {
            model_fixes.push(format!("reset capture to new generation {pub_id}"));
        }
        assemble::shard_id_prefix(pub_id, &capture, labels::TASK_TYPE_CAPTURE)
    };

    // Remove built bindings from `live_bindings_spec`. The remainder must be inactive.
    for binding in &bindings_spec {
        live_bindings_spec.remove(binding.resource_path.as_slice());
    }
    // Carry over inactive bindings, re-interning each resolved collection: an
    // index into the *live* spec's table is meaningless in the spec we're
    // building, so it's never copied across generations. A binding whose
    // collection doesn't resolve is dropped, as the live spec which gave it
    // meaning is malformed.
    let inactive_bindings = live_bindings_spec
        .values()
        .filter_map(|(binding, collection)| {
            Some(flow::capture_spec::Binding {
                collection: None,
                collection_index: interner.intern((*collection)?.clone()),
                ..(*binding).clone()
            })
        })
        .collect();

    // Use manual salt if provided, otherwise the live salt, otherwise generate a new one.
    let redact_salt = if let Some(salt) = &model_redact_salt {
        salt.clone()
    } else if let Some(live_spec) = live_spec {
        live_spec.redact_salt.clone()
    } else {
        // Generate deterministic salt using xxhash of init_vector + capture name.
        let mut hasher = Xxh3::new();
        hasher.update(init_vector);
        hasher.update(shard_id_prefix.as_bytes());
        hasher.digest128().to_be_bytes().to_vec().into()
    };

    let recovery_log_template = assemble::recovery_log_template(
        build_id,
        &capture,
        labels::TASK_TYPE_CAPTURE,
        &shard_id_prefix,
        recovery_stores,
    );
    let has_disk =
        persistent_disk.is_some() && matches!(endpoint, models::CaptureEndpoint::Python(_));
    let disk_journal_template = has_disk.then(|| {
        assemble::disk_journal_template(
            build_id,
            &capture,
            labels::TASK_TYPE_CAPTURE,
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
        &capture,
        labels::TASK_TYPE_CAPTURE,
        &shards,
        &shard_id_prefix,
        false, // Don't disable wait_for_ack.
        &hostname,
        &network_ports,
    );
    let mut spec = flow::CaptureSpec {
        name: capture.to_string(),
        connector_type,
        config_json,
        bindings: bindings_spec,
        interval_seconds: interval.as_secs() as u32,
        recovery_log_template: Some(recovery_log_template),
        disk_journal_template,
        shard_template: Some(shard_template),
        network_ports,
        inactive_bindings,
        redact_salt,
        created_at: crate::created_at_date(
            live_spec.map(|s| s.created_at.as_str()),
            control_id,
            pub_id,
        ),
        linked_collections: Vec::new(),
        secrets: secrets_spec,
        connector_spec: (!no_op).then(|| Box::new(connector_spec)),
        execution,
    };
    linked::install_capture_spec(&mut spec, interner, indirect_specs);

    let model = models::CaptureDef {
        auto_discover,
        endpoint,
        bindings: bindings_model,
        interval,
        redact_salt: model_redact_salt,
        secrets,
        persistent_disk,
        vmm,
        egress,
        shards,
        expect_pub_id: None,
        delete: false,
        reset: false,
    };

    // Compute the dependency hash, now that we're done with any modifications of the model
    let dependency_hash = dependencies.compute_hash(&model);
    Some(tables::BuiltCapture {
        capture: capture.clone(),
        scope: scope.flatten(),
        control_id,
        data_plane_id,
        dependency_hash,
        expect_build_id,
        expect_pub_id,
        is_touch: is_touch && model_fixes.is_empty(),
        model: Some(model),
        model_fixes,
        previous_spec: live_spec.cloned(),
        spec: Some(spec),
        validated: Some(validated_response),
    })
}

fn walk_capture_binding<'a>(
    scope: Scope<'a>,
    mut model: models::CaptureBinding,
    built_collections: &'a tables::BuiltCollections,
    _catalog_name: &models::Capture,
    disable: bool,
    live_bindings_model: &BTreeMap<Vec<String>, &models::CaptureBinding>,
    live_bindings_spec: &LiveBindings,
    targets: &mut BTreeMap<models::Collection, proto_flow::Arc<flow::CollectionSpec>>,
    model_fixes: &mut Vec<String>,
    errors: &mut tables::Errors,
) -> (
    models::ResourcePath,
    models::CaptureBinding,
    Option<bytes::Bytes>,
) {
    let model_path = super::load_resource_meta_path(model.resource.get().as_bytes());

    if model.disable {
        // A disabled binding may reference a non-extant collection.
        return (model_path, model, None);
    }

    let live_model = live_bindings_model.get(&model_path);
    let modified_target = Some(&model.target) != live_model.map(|l| &l.target);

    // We must resolve the target collection to continue. A collection already
    // in `targets` resolved for an earlier binding, and that resolution is
    // also this binding's.
    if !targets.contains_key(&model.target) {
        let Some((target_spec, _built_collection)) = reference::walk_reference(
            scope,
            "capture binding",
            || {
                if !model_path.is_empty() {
                    model_path.join(".")
                } else {
                    model.resource.get().to_string()
                }
            },
            &model.target,
            built_collections,
            modified_target.then_some(errors),
        ) else {
            model_fixes.push(format!(
                "disabled binding of deleted collection {}",
                model.target
            ));
            model.disable = true;
            return (model_path, model, None);
        };
        targets.insert(model.target.clone(), target_spec);
    }

    if disable {
        // Perform no further validations if the task is disabled.
        return (model_path, model, None);
    }

    // Was this binding's target collection reset under its current backfill count?
    let live_binding = live_bindings_spec.get(model_path.as_slice());
    let was_reset = live_binding.is_some_and(|(live_binding, live_collection)| {
        live_binding.backfill == model.backfill
            && super::collection_was_reset(&targets[&model.target], *live_collection)
    });

    if was_reset {
        model_fixes.push(format!(
            "backfilled binding of reset collection {}",
            model.target
        ));
        model.backfill += 1;
    }

    let resource_config_json = super::strip_resource_meta(&model.resource);

    (model_path, model, Some(resource_config_json))
}
