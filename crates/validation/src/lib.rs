use itertools::Itertools;
use json::Scope;
use sha2::Digest;
use tables::EitherOrBoth as EOB;

mod capture;
pub mod collection;
mod custom;
mod derivation;
mod errors;
pub mod field_selection;
mod indexed;
mod linked;
mod materialization;
mod noop;
mod reference;
mod schema;
mod secrets;
mod storage_mapping;
mod test_step;

pub use capture::capture_spec_request;
pub use custom::CAPTURE_PYTHON_IMAGE;
pub use derivation::derive_spec_request;
pub use errors::Error;
pub use materialization::materialization_spec_request;

/// Portion of the binding namespace reserved for runtime-internal bindings
/// (today: the capture connector-state pseudo-binding). Internal additions must
/// not move the user-visible binding ceilings.
pub const RESERVED_BINDINGS: usize = 100;
/// Maximum number of bindings allowed in a capture, derivation, or materialization.
/// We have a hard upper limit of 65,535 because doc::combine uses u16 indices.
pub const MAX_BINDINGS: usize = 10_000;
/// Maximum number of bindings allowed in a task which sets the `indirect-specs`
/// shard flag: the 65,536 binding namespace of doc::combine's u16 binding
/// index, less the internal reserve. Indirect form interns each collection of a
/// spec once, so its size grows with the number of bindings and not with their
/// product with the size of an inlined collection, which is what holds
/// MAX_BINDINGS down.
pub const MAX_BINDINGS_INDIRECT_SPECS: usize = 65_536 - RESERVED_BINDINGS;
/// Maximum length in bytes of a catalog name or prefix. A collection's
/// journal names extend its name with a generation ID, partition fields and
/// a pivot, and Gazette limits a journal name to 512 bytes.
pub const MAX_CATALOG_NAME_LEN: usize = 384;
/// Maximum number of JSON pointers in a collection key.
pub const MAX_KEY_COMPONENTS: usize = 32;
/// Maximum length in bytes of each JSON pointer of a collection key.
pub const MAX_KEY_PTR_LEN: usize = 128;
/// Maximum length in bytes of a collection's `schema` or `writeSchema`.
/// `readSchema` has no limit: it inlines the inferred schema.
pub const MAX_SCHEMA_LEN: usize = 1 << 20;

/// Binding ceiling of a task, which its `indirect-specs` shard flag raises.
pub fn max_bindings(indirect_specs: bool) -> usize {
    if indirect_specs {
        MAX_BINDINGS_INDIRECT_SPECS
    } else {
        MAX_BINDINGS
    }
}

/// A thin, WASM-compatible seam for one connector request and response.
pub type Connectors<'a> = dyn Fn(
        models::Id,
        proto_flow::connector::Request,
    ) -> futures::future::BoxFuture<
        'a,
        anyhow::Result<(
            proto_flow::connector::response::Started,
            proto_flow::connector::response::Kind,
        )>,
    > + Send
    + Sync
    + 'a;

pub async fn validate(
    pub_id: models::Id,
    build_id: models::Id,
    connectors: &Connectors<'_>,
    draft: &tables::DraftCatalog,
    live: &tables::LiveCatalog,
    fail_fast: bool,
    noop_captures: bool,
    noop_derivations: bool,
    noop_materializations: bool,
    init_vector: &[u8],
    // Fragment store URLs of Estuary trial storage.
    trial_stores: &std::collections::BTreeSet<String>,
) -> tables::Validations {
    let mut errors = tables::Errors::new();

    storage_mapping::walk_all_storage_mappings(&live.storage_mappings, &mut errors);

    // Build all collections, without their derivations.
    let mut built_collections = collection::walk_all_collections(
        pub_id,
        build_id,
        &draft.collections,
        &live.inferred_schemas,
        &live.collections,
        &live.storage_mappings,
        &mut errors,
    );

    // If we failed to build one or more collections then further validation
    // will generate lots of misleading "not found" errors.
    if fail_fast && !errors.is_empty() {
        collection::restore_live_derivations(
            &draft.collections,
            &live.collections,
            &mut built_collections,
        );
        return tables::Validations {
            built_captures: tables::BuiltCaptures::new(),
            built_collections,
            built_materializations: tables::BuiltMaterializations::new(),
            built_tests: tables::BuiltTests::new(),
            errors,
        };
    }

    let dependencies = tables::Dependencies::of_publication(pub_id, draft, live);

    let built_tests = test_step::walk_all_tests(
        pub_id,
        build_id,
        &draft.tests,
        &live.tests,
        &built_collections,
        &dependencies,
        &live.storage_mappings,
        &mut errors,
    );

    // Validating tests is fast, and encountered errors are likely to impact
    // task validations (which are slower).
    if fail_fast && !errors.is_empty() {
        collection::restore_live_derivations(
            &draft.collections,
            &live.collections,
            &mut built_collections,
        );
        return tables::Validations {
            built_captures: tables::BuiltCaptures::new(),
            built_collections,
            built_materializations: tables::BuiltMaterializations::new(),
            built_tests,
            errors,
        };
    }

    // Task validations can run concurrently but require connector call-outs.

    let mut capture_errors = tables::Errors::new();
    let built_captures = capture::walk_all_captures(
        pub_id,
        build_id,
        &draft.captures,
        &live.captures,
        &built_collections,
        connectors,
        &dependencies,
        noop_captures,
        &live.storage_mappings,
        init_vector,
        &mut capture_errors,
    );

    let mut derive_errors = tables::Errors::new();
    let built_derivations = derivation::walk_all_derivations(
        pub_id,
        build_id,
        &draft.collections,
        &live.collections,
        &built_collections,
        connectors,
        &dependencies,
        &draft.imports,
        noop_derivations,
        &live.storage_mappings,
        init_vector,
        &mut derive_errors,
    );

    let mut materialize_errors = tables::Errors::new();
    let built_materializations = materialization::walk_all_materializations(
        pub_id,
        build_id,
        &draft.materializations,
        &live.materializations,
        &built_collections,
        connectors,
        &dependencies,
        noop_materializations,
        &live.storage_mappings,
        init_vector,
        trial_stores,
        &mut materialize_errors,
    );

    // Concurrently validate all tasks.
    let (built_captures, built_derivations, built_materializations) =
        futures::join!(built_captures, built_derivations, built_materializations);

    errors.extend(capture_errors.into_iter());
    errors.extend(derive_errors.into_iter());
    errors.extend(materialize_errors.into_iter());

    // Attach all built derivations to the corresponding collections.
    for (built_index, model, validated, derivation, dependency_hash, model_fixes) in
        built_derivations
    {
        let row = &mut built_collections[built_index];
        row.dependency_hash = dependency_hash;
        row.is_touch = row.is_touch && model_fixes.is_empty();
        row.model.as_mut().unwrap().derive = Some(model);
        row.model_fixes.extend(model_fixes.into_iter());
        // This deep-copies the spec if tasks reference it, as their shared
        // copies must remain without a derivation.
        proto_flow::Arc::make_mut(row.spec.as_mut().unwrap()).derivation =
            Some(Box::new(derivation));
        row.validated = Some(validated);
    }
    collection::restore_live_derivations(
        &draft.collections,
        &live.collections,
        &mut built_collections,
    );

    // Look for name collisions among all top-level catalog entities.
    let collections_it = built_collections
        .iter()
        .map(|c| ("collection", c.collection.as_str(), Scope::new(&c.scope)));
    let captures_it = built_captures
        .iter()
        .map(|c| ("capture", c.capture.as_str(), Scope::new(&c.scope)));
    let materializations_it = built_materializations.iter().map(|m| {
        (
            "materialization",
            m.materialization.as_str(),
            Scope::new(&m.scope),
        )
    });
    let tests_it = built_tests
        .iter()
        .map(|t| ("test", t.test.as_str(), Scope::new(&t.scope)));

    indexed::walk_duplicates(
        captures_it
            .chain(collections_it)
            .chain(materializations_it)
            .chain(tests_it),
        &mut errors,
    );

    tables::Validations {
        built_captures,
        built_collections,
        built_materializations,
        built_tests,
        errors,
    }
}

fn walk_transition<'a, D, L, B>(
    pub_id: models::Id,
    build_id: models::Id,
    entity: &'static str,
    eob: EOB<&'a L, &'a D>,
    storage_mappings: &'a tables::StorageMappings,
    errors: &mut tables::Errors,
) -> Result<
    // Result::Ok continues validation of this specification.
    (
        &'a D::Key,               // Catalog name.
        &'a url::Url,             // Scope.
        D::ModelDef,              // Model to validate.
        models::Id,               // Live control-plane ID.
        models::Id,               // Assigned data-plane.
        &'a [models::Store],      // Partition stores.
        &'a [models::Store],      // Recovery stores.
        models::Id,               // Live publication ID.
        models::Id,               // Live last build ID.
        Option<&'a L::ModelDef>,  // Live model.
        Option<&'a L::BuiltSpec>, // Live built spec.
        bool,                     // Is this a touch operation?
    ),
    // Result::Err is a completed BuiltRow for this specification.
    Option<B>,
>
where
    D: tables::DraftRow,
    L: tables::LiveRow<Key = D::Key, ModelDef = D::ModelDef>,
    B: tables::BuiltRow<Key = D::Key, ModelDef = D::ModelDef, BuiltSpec = L::BuiltSpec>,
    D::Key: AsRef<str>,
{
    match eob {
        EOB::Left(live) => {
            if live.last_build_id() > build_id {
                Error::BuildSuperseded {
                    build_id,
                    larger_id: live.last_build_id(),
                }
                .push(Scope::new(&live.scope()), errors);
            }

            Err(Some(B::new(
                live.catalog_name().clone(),
                live.scope(),
                live.control_id(),
                live.data_plane_id().unwrap_or(models::Id::zero()),
                live.last_pub_id(),
                live.last_build_id(),
                Some(live.model().clone()),
                Vec::new(),
                None,
                Some(live.spec().clone()),
                None,
                false, // !is_touch
                live.dependency_hash().map(|h| h.to_owned()),
            )))
        }
        EOB::Right(draft) => {
            if let Some(expect_id) = draft.expect_pub_id() {
                if expect_id != models::Id::zero() {
                    Error::ExpectPubIdNotMatched {
                        expect_id,
                        actual_id: models::Id::zero(),
                    }
                    .push(Scope::new(draft.scope()), errors);
                }
            }
            if draft.is_touch() {
                Error::TouchModelIsCreate.push(Scope::new(draft.scope()), errors);
            }

            let Some(model) = draft.model() else {
                // This is a deletion but there's no matched live specification.
                Error::DeletedSpecDoesNotExist.push(Scope::new(draft.scope()), errors);
                return Err(None);
            };

            let mapping = match storage_mapping::lookup_mapping(
                entity,
                draft.catalog_name().as_ref(),
                storage_mappings,
            ) {
                Ok(mapping) => mapping,
                Err(err) => {
                    err.push(Scope::new(draft.scope()), errors);
                    return Err(None); // Cannot continue without mapped stores.
                }
            };
            // Zero if placement is deferred, used by local `flowctl` builds.
            let data_plane_id = draft.data_plane_id().unwrap_or(models::Id::zero());

            Ok((
                draft.catalog_name(),
                draft.scope(),
                model.clone(),
                models::Id::zero(), // Has no control-plane ID.
                data_plane_id,
                &mapping.stores,
                &mapping.recovery_stores,
                models::Id::zero(), // Never published.
                models::Id::zero(), // Never built.
                None,               // Has no live model.
                None,               // Has no live built spec.
                false,              // !is_touch
            ))
        }
        EOB::Both(live, draft) => {
            match draft.expect_pub_id() {
                Some(expect_id) if expect_id != live.last_pub_id() => {
                    Error::ExpectPubIdNotMatched {
                        expect_id,
                        actual_id: live.last_pub_id(),
                    }
                    .push(Scope::new(draft.scope()), errors);
                }
                _ => (),
            }
            if pub_id < live.last_pub_id() {
                Error::PublicationSuperseded {
                    pub_id,
                    last_pub_id: live.last_pub_id(),
                }
                .push(Scope::new(draft.scope()), errors);
            } else if !draft.is_touch() && pub_id == live.last_pub_id() {
                // Only touch publications are allowed to publish at the same id.
                Error::PubIdNotIncreased {
                    pub_id,
                    last_pub_id: live.last_pub_id(),
                }
                .push(Scope::new(draft.scope()), errors);
            } else if live.last_build_id() > build_id {
                Error::BuildSuperseded {
                    build_id,
                    larger_id: live.last_build_id(),
                }
                .push(Scope::new(draft.scope()), errors);
            }
            let data_plane_id = live.data_plane_id().unwrap_or(models::Id::zero());

            let Some(model) = draft.model() else {
                // Catalog specification is being deleted.
                if draft.is_touch() {
                    Error::TouchModelIsDelete.push(Scope::new(draft.scope()), errors);
                }
                return Err(Some(B::new(
                    draft.catalog_name().clone(),
                    draft.scope().clone(),
                    live.control_id(),
                    data_plane_id,
                    live.last_pub_id(),
                    live.last_build_id(),
                    None, // Deletion has no draft model.
                    Vec::new(),
                    None, // Deletion is not validated.
                    None, // Deletion is not built into a spec.
                    Some(live.spec().clone()),
                    false, // !is_touch
                    live.dependency_hash().map(|h| h.to_owned()),
                )));
            };

            if draft.is_touch() && model != live.model() {
                Error::TouchModelIsNotEqual.push(Scope::new(draft.scope()), errors);
            }

            let mapping = match storage_mapping::lookup_mapping(
                entity,
                draft.catalog_name().as_ref(),
                storage_mappings,
            ) {
                Ok(mapping) => mapping,
                Err(err) => {
                    err.push(Scope::new(draft.scope()), errors);
                    return Err(None); // Cannot continue without mapped stores.
                }
            };

            Ok((
                draft.catalog_name(),
                draft.scope(),
                model.clone(),
                live.control_id(),
                data_plane_id,
                &mapping.stores,
                &mapping.recovery_stores,
                live.last_pub_id(),
                live.last_build_id(),
                Some(live.model()),
                Some(live.spec()),
                draft.is_touch(),
            ))
        }
    }
}

// The task creation date (UTC, YYYY-MM-DD) which is stamped into built task
// specs, resolving connector feature-flag defaults as-of task creation.
// Once stamped it's immutable: later builds carry it forward, so that a
// connector's flag resolution can never change under a running task.
// A build which must stamp it fresh uses the timestamp embedded in the
// task's control-plane Id — or in the publication's Id during the task's
// first build, which runs before its control-plane Id is assigned.
fn created_at_date(prior: Option<&str>, control_id: models::Id, pub_id: models::Id) -> String {
    match prior {
        Some(date) if !date.is_empty() => date.to_string(),
        _ if !control_id.is_zero() => control_id.timestamp().date_naive().to_string(),
        _ => pub_id.timestamp().date_naive().to_string(),
    }
}

// The hostname label which is stamped into the shard template of a built task
// spec, and which addresses the task's network ports. Once stamped it's
// immutable: later builds carry it forward from the `prior` template, even if
// the task is disabled or reset, so that its addresses never change.
//
// A new label is 96 bits drawn from a hash of the build's random `init_vector`
// and the task's `shard_id_prefix`. The label is public, while redaction salts
// derived from the same `init_vector` are not. A cryptographic hash ensures that
// the label reveals nothing about them.
//
// As 24 hex characters, the label leaves room for the shard range and port that
// may be joined with it in a DNS label, which has at most 63 characters.
fn shard_hostname(
    prior: Option<&proto_gazette::consumer::ShardSpec>,
    init_vector: &[u8],
    shard_id_prefix: &str,
) -> String {
    if let Some(labels) = prior.and_then(|template| template.labels.as_ref())
        && let Some(label) = labels::values(labels, labels::HOSTNAME).first()
    {
        return label.value.clone();
    }

    let digest = sha2::Sha256::new()
        .chain_update(b"shard-hostname")
        .chain_update(init_vector)
        .chain_update(shard_id_prefix)
        .finalize();

    digest[..12].iter().map(|b| format!("{b:02x}")).collect()
}

// Load the resource path encoded in /_meta/path, or return an empty Vec
// if there is no such location, or it's not an array of strings.
pub fn load_resource_meta_path(resource_config_json: &[u8]) -> Vec<String> {
    #[derive(serde::Deserialize)]
    struct Meta {
        path: Vec<String>,
    }
    #[derive(serde::Deserialize)]
    struct Skim {
        #[serde(rename = "_meta")]
        meta: Option<Meta>,
    }

    if let Ok(Skim {
        meta: Some(Meta { path }),
    }) = serde_json::from_slice::<Skim>(resource_config_json)
    {
        path
    } else {
        Vec::new()
    }
}

// Store `resource_path` under /_meta/path of `resource`, returning an updated clone.
pub fn store_resource_meta(resource: &models::RawValue, path: &[String]) -> models::RawValue {
    type Skim = std::collections::BTreeMap<String, models::RawValue>;

    let Ok(mut resource) = serde_json::from_str::<Skim>(resource.get()) else {
        return resource.clone();
    };

    resource.insert(
        "_meta".to_string(),
        models::RawValue::from_value(&serde_json::json!({
            "path": path
        })),
    );

    serde_json::value::to_raw_value(&resource).unwrap().into()
}

// Strip /_meta from a resource config, before sending it to a connector.
// TODO(johnny): We intend to remove this once connectors are updated.
fn strip_resource_meta(resource: &models::RawValue) -> bytes::Bytes {
    type Skim = std::collections::BTreeMap<String, models::RawValue>;

    let Ok(mut resource) = serde_json::from_str::<Skim>(resource.get()) else {
        return resource.get().to_string().into();
    };
    _ = resource.remove("_meta");

    let resource: Box<str> = serde_json::value::to_raw_value(&resource).unwrap().into();
    let resource: String = resource.into();
    resource.into()
}

/// Generate errors for duplicated, non-empty resource paths.
fn validate_resource_paths<'a>(
    scope: Scope<'a>,
    entity: &'static str,
    bindings_len: usize,
    resource_path: impl Fn(usize) -> &'a [String],
    errors: &mut tables::Errors,
) {
    let mut bindings_index: Vec<usize> = (0..bindings_len)
        .filter(|i| !resource_path(*i).is_empty())
        .collect();
    bindings_index.sort_by_key(|i| resource_path(*i));

    for (l_i, r_i) in bindings_index.into_iter().tuple_windows() {
        if resource_path(l_i) != resource_path(r_i) {
            continue;
        }
        Error::BindingDuplicatesResource {
            entity,
            path: resource_path(l_i).to_vec(),
            lhs_index: l_i,
            rhs_index: r_i,
        }
        .push(scope.push_prop("bindings").push_item(r_i), errors);
    }
}

/// Root of a task's project: the directory of the specification which
/// defines the task. It has no trailing slash, because connectors join it
/// with a relative path as `{project_root}/{path}`.
fn project_root(scope: &url::Url) -> String {
    let mut root = scope.clone();
    root.set_fragment(None);
    let root = root.join("./").unwrap_or(root);

    root.as_str()
        .strip_suffix('/')
        .unwrap_or(root.as_str())
        .to_string()
}

/// Remove, with an error, each of a connector's generated files whose key
/// isn't a URL underneath the task's `project_root`, or whose path has an
/// encoded `/`. flowctl writes the generated files of a build even if it
/// has errors, and this removal is what keeps those writes within each
/// task's project.
///
/// The project root is the security boundary for generated files. A catalog
/// trusts each connector it names to write any file within the project,
/// much as it trusts a `local` connector to run commands on the host.
fn validate_generated_files(
    scope: Scope,
    project_root: &str,
    generated_files: &mut std::collections::BTreeMap<String, String>,
    errors: &mut tables::Errors,
) {
    let prefix = format!("{project_root}/");

    generated_files.retain(|maybe_url, _content| {
        // Parsing resolves `..` segments, including encoded ones like `%2e%2e`.
        // It leaves an encoded `/` in place, which a writer then decodes into
        // a separator. That would let a segment hide `..` components, so it's
        // rejected.
        let ok = url::Url::parse(maybe_url).is_ok_and(|url| {
            url.as_str().starts_with(&prefix) && !url.path().to_ascii_lowercase().contains("%2f")
        });
        if !ok {
            Error::InvalidGeneratedFileUrl {
                url: maybe_url.clone(),
                root: project_root.to_string(),
            }
            .push(scope, errors);
        }
        ok
    });
}

/// Look up an unprefixed shard feature flag by name, returning its value.
/// `flags` is a task's `shards.flags`; the `estuary.dev/flag/` label prefix is
/// applied only when shard labels are emitted, not in the model.
fn flag_value<'a>(
    flags: &'a std::collections::BTreeMap<models::Token, models::Token>,
    name: &str,
) -> Option<&'a str> {
    flags
        .iter()
        .find_map(|(k, v)| (k.as_str() == name).then(|| v.as_str()))
}

/// Read the `indirect-specs` flag of a task, which asks that its built spec and
/// Validate request indirect their collections. This crate is the sole
/// reader of the flag, and the sole writer of indirect form.
///
/// The flag is an end-to-end assertion reaching all the way to the connector,
/// so a value other than `"true"` -- most likely a typo, since disabling is
/// spelled by omitting the flag -- is an error rather than a silent no-op.
fn indirect_specs_flag(
    scope: Scope,
    flags: &std::collections::BTreeMap<models::Token, models::Token>,
    errors: &mut tables::Errors,
) -> bool {
    match flag_value(flags, models::INDIRECT_SPECS) {
        None => false,
        Some("true") => true,
        Some(value) => {
            Error::InvalidShardFlagValue {
                flag: models::INDIRECT_SPECS,
                value: value.to_string(),
                expect: "true",
            }
            .push(scope.push_prop("shards").push_prop("flags"), errors);
            false
        }
    }
}

/// Determine if a collection was reset by inspecting for an equal collection
/// name, but a non-equal journal partition template name. We attach a
/// generation ID to the end of the journal partition template name, so these
/// will differ if and only if the collection was semantically deleted and
/// re-created (either literally, or through a reset).
fn collection_was_reset(
    built_spec: &proto_flow::flow::CollectionSpec,
    live_collection: Option<&proto_flow::Arc<proto_flow::flow::CollectionSpec>>,
) -> bool {
    if let Some(live_collection) = live_collection {
        if let Some(live_partition_template) = &live_collection.partition_template {
            let built_spec_partition_template_name = built_spec
                .partition_template
                .as_ref()
                .expect("built collections populate partition_template")
                .name
                .as_str();

            if live_collection.name == built_spec.name
                && live_partition_template.name != built_spec_partition_template_name
            {
                return true;
            }
        }
    }
    false
}

#[cfg(test)]
mod test {
    use tables::{BuiltCollection, DraftCollection, LiveCollection};

    use super::*;

    #[test]
    fn walk_transition_validates_is_touch_live_spec_exists() {
        let name = models::Collection::new("test/a");
        let pub_id = models::Id::new([0, 0, 0, 0, 0, 0, 0, 9]);
        let build_id = models::Id::new([0, 0, 0, 0, 0, 0, 0, 10]);
        let storage_mappings = prefix_fixture();

        let draft = tables::DraftCollection {
            collection: name.clone(),
            scope: tables::synthetic_scope(models::CatalogType::Collection, &name),
            expect_pub_id: None,
            data_plane_id: models::Id::zero(),
            model: Some(models::CollectionDef::example()),
            is_touch: true,
        };
        let mut errors = tables::Errors::default();
        let _ = walk_transition::<DraftCollection, LiveCollection, BuiltCollection>(
            pub_id,
            build_id,
            "collection",
            EOB::Right(&draft),
            &storage_mappings,
            &mut errors,
        );
        assert!(matches!(
            errors.get(0).and_then(|e| e.error.downcast_ref::<Error>()),
            Some(Error::TouchModelIsCreate)
        ));
    }

    #[test]
    fn walk_transition_validates_is_touch_model_is_equal() {
        let name = models::Collection::new("test/a");
        let last_pub_id = models::Id::new([0, 0, 0, 0, 0, 0, 0, 5]);
        let last_build_id = models::Id::new([0, 0, 0, 0, 0, 0, 0, 6]);
        let control_id = models::Id::new([0, 0, 0, 0, 0, 0, 1, 1]);
        let data_plane_id = models::Id::new([0, 0, 0, 0, 0, 0, 2, 2]);
        let live = tables::LiveCollection {
            control_id,
            data_plane_id,
            collection: name.clone(),
            last_pub_id,
            last_build_id,
            model: models::CollectionDef::example(),
            spec: proto_flow::Arc::new(proto_flow::flow::CollectionSpec {
                name: name.to_string(),
                write_schema_json: String::from("{}").into(),
                read_schema_json: String::from("{}").into(),
                key: vec![String::from("/id")],
                uuid_ptr: String::from("/_meta/uuid"),
                partition_fields: vec![],
                projections: vec![],
                ack_template_json: String::from("{}").into(),
                partition_template: None,
                derivation: None,
            }),
            dependency_hash: Some("abc123".to_owned()),
        };

        let mut draft = tables::DraftCollection {
            collection: name.clone(),
            scope: tables::synthetic_scope(models::CatalogType::Collection, &name),
            expect_pub_id: None,
            data_plane_id: models::Id::zero(),
            model: Some(models::CollectionDef::example()),
            is_touch: true,
        };

        let mut errors = tables::Errors::default();
        let pub_id = models::Id::new([0, 0, 0, 0, 0, 0, 0, 9]);
        let build_id = models::Id::new([0, 0, 0, 0, 0, 0, 0, 10]);
        let storage_mappings = prefix_fixture();

        let (
            _name,
            _scope,
            _model,
            _control_id,
            _data_plane,
            _partition_stores,
            _recovery_stores,
            expect_pub_id,
            expect_build_id,
            _live_model,
            _live_spec,
            is_touch,
        ) = walk_transition::<_, _, BuiltCollection>(
            pub_id,
            build_id,
            "collection",
            EOB::Both(&live, &draft),
            &storage_mappings,
            &mut errors,
        )
        .unwrap();
        assert!(errors.is_empty());
        assert!(is_touch);
        assert_eq!(last_pub_id, expect_pub_id);
        assert_eq!(last_build_id, expect_build_id);

        draft.model.as_mut().unwrap().projections.insert(
            models::Field::new("foo"),
            models::Projection::Pointer(models::JsonPointer::new("/fooooooo")),
        );
        let _ = walk_transition::<_, _, tables::BuiltCollection>(
            pub_id,
            build_id,
            "collection",
            EOB::Both(&live, &draft),
            &storage_mappings,
            &mut errors,
        );
        assert!(matches!(
            errors.pop().and_then(|e| e.error.downcast::<Error>().ok()),
            Some(Error::TouchModelIsNotEqual)
        ));

        draft.model = None;
        let _ = walk_transition::<_, _, tables::BuiltCollection>(
            pub_id,
            build_id,
            "collection",
            EOB::Both(&live, &draft),
            &storage_mappings,
            &mut errors,
        );
        assert!(matches!(
            errors.pop().and_then(|e| e.error.downcast::<Error>().ok()),
            Some(Error::TouchModelIsDelete)
        ));
    }

    #[test]
    fn connector_spec_fields_must_be_json() {
        let spec = proto_flow::flow::ConnectorSpec {
            config_schema_json: "{\"type\": \"object\"".into(),
            // An empty schema is permitted, as it's omitted from the built spec.
            resource_config_schema_json: bytes::Bytes::new(),
            oauth2: Some(proto_flow::flow::OAuth2 {
                provider: "acme".to_string(),
                access_token_headers_json_map: [
                    ("Accept".to_string(), "\"application/json\"".into()),
                    ("Authorization".to_string(), "Basic {{ client_id }}".into()),
                ]
                .into(),
                refresh_token_response_json_map: [("access_token".to_string(), "".into())].into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let errors: Vec<String> = connector_spec_errors(&spec)
            .into_iter()
            .map(|err| err.to_string())
            .collect();

        insta::assert_debug_snapshot!(errors, @r#"
        [
            "connector Spec response `configSchema` is not JSON: EOF while parsing an object at line 1 column 17",
            "connector Spec response `oauth2.accessTokenHeaders` \"Authorization\" is not JSON: expected value at line 1 column 1",
            "connector Spec response `oauth2.refreshTokenResponseMap` \"access_token\" is not JSON: EOF while parsing a value at line 1 column 0",
        ]
        "#);

        let valid = proto_flow::flow::ConnectorSpec {
            config_schema_json: "{\"type\": \"object\"}".into(),
            resource_config_schema_json: "true".into(),
            ..Default::default()
        };
        assert!(connector_spec_errors(&valid).is_empty());
    }

    #[test]
    fn walk_execution_limits_egress_lists() {
        let resource =
            url::Url::parse("test://example/catalog.yaml#/captures/acmeCo~1capture").unwrap();
        let cases: [(Vec<&str>, Vec<&str>); 3] = [
            (vec!["api.acmeco.example"; 1024], vec!["0.0.0.0/0"; 1024]),
            (vec!["api.acmeco.example"; 1025], vec!["0.0.0.0/0"; 1025]),
            (vec!["api.acmeco.example"; 1025], vec!["fd00::/8"]),
        ];

        let mut rows = Vec::new();
        for (hosts, cidrs) in cases {
            let egress = models::Egress {
                hosts: hosts.iter().map(ToString::to_string).collect(),
                cidrs: cidrs.iter().map(ToString::to_string).collect(),
            };
            let mut errors = tables::Errors::default();
            let execution = walk_execution(
                Scope::new(&resource),
                "capture",
                "acmeCo/capture",
                models::CatalogType::Capture,
                true,
                false,
                Some(&egress),
                &models::ShardTemplate::default(),
                &mut errors,
            );
            let execution = match execution.as_deref().and_then(|e| e.egress.as_ref()) {
                Some(egress) => {
                    format!("hosts={} cidrs={}", egress.hosts.len(), egress.cidrs.len())
                }
                None => "none".to_string(),
            };
            rows.push(format!(
                "{} hosts, {} cidrs => execution {execution}",
                hosts.len(),
                cidrs.len()
            ));
            for error in errors.iter() {
                rows.push(format!("  {}: {:#}", error.scope, error.error));
            }
        }

        insta::assert_snapshot!(rows.join("\n"), @"
        1024 hosts, 1024 cidrs => execution hosts=1024 cidrs=1024
        1025 hosts, 1025 cidrs => execution none
          test://example/catalog.yaml#/captures/acmeCo~1capture/egress/hosts: capture acmeCo/capture declares too many egress entries: egress.hosts has 1025 entries, which exceeds the maximum of 1024; repeated entries count toward it
          test://example/catalog.yaml#/captures/acmeCo~1capture/egress/cidrs: capture acmeCo/capture declares too many egress entries: egress.cidrs has 1025 entries, which exceeds the maximum of 1024; repeated entries count toward it
        1025 hosts, 1 cidrs => execution none
          test://example/catalog.yaml#/captures/acmeCo~1capture/egress/hosts: capture acmeCo/capture declares too many egress entries: egress.hosts has 1025 entries, which exceeds the maximum of 1024; repeated entries count toward it
        ");
    }

    fn prefix_fixture() -> tables::StorageMappings {
        let mut storage_mappings = tables::StorageMappings::new();
        storage_mappings.insert_row(
            models::Prefix::new("test/"),
            models::Id::zero(),
            vec![],
            vec![],
        );
        storage_mappings
    }

    #[test]
    fn test_shard_hostname() {
        let prefix = "capture/acmeCo/task/0000000000000001";
        let template = |labels| proto_gazette::consumer::ShardSpec {
            labels: Some(labels),
            ..Default::default()
        };
        let live = template(labels::build_set([(labels::HOSTNAME, "live")]));
        let unlabeled = template(labels::build_set([(labels::TASK_NAME, "acmeCo/task")]));

        insta::assert_debug_snapshot!(
            [
                (None, "init-vector-one", prefix),
                (Some(&unlabeled), "init-vector-one", prefix),
                // The hostname isn't a function of the task alone.
                (None, "init-vector-two", prefix),
                (None, "init-vector-one", "capture/acmeCo/other/0000000000000001"),
                (Some(&live), "init-vector-one", prefix),
            ]
            .map(|(prior, iv, prefix)| super::shard_hostname(prior, iv.as_bytes(), prefix)),
            @r#"
        [
            "77cd0da5072997f6e9139b22",
            "77cd0da5072997f6e9139b22",
            "6eedc6e52a70465c8a11b392",
            "5279a9498a663cfe239d154a",
            "live",
        ]
        "#
        );
    }
}

/// A task's network port must fit in a u16, and be neither 0 nor the port of
/// `flow-connector-init`.
fn is_valid_network_port(port: u32) -> bool {
    port != 0 && port <= u16::MAX as u32 && port != models::CONNECTOR_INIT_PORT as u32
}

/// Reject VMM execution on V1, and declared egress which no execution of the
/// task could enforce or which names invalid hosts or CIDRs, while preserving
/// both for the connector service. Whether the data plane accepts CIDRs is
/// the connector service's to decide.
fn walk_execution(
    scope: Scope,
    entity: &'static str,
    name: &str,
    task_type: models::CatalogType,
    vmm: bool,
    has_persistent_disk: bool,
    egress: Option<&models::Egress>,
    shards: &models::ShardTemplate,
    errors: &mut tables::Errors,
) -> Option<Box<proto_flow::flow::ConnectorExecution>> {
    if vmm && has_persistent_disk {
        Error::VmmPersistentDisk.push(scope.push_prop("persistentDisk"), errors);
    }
    if vmm && !shards.uses_runtime_v2(task_type) {
        Error::VmmRequiresRuntimeV2 {
            entity,
            name: name.to_string(),
            flag: models::ENABLE_RUNTIME_V2,
        }
        .push(scope.push_prop("vmm"), errors);
    }
    if let Some(models::Egress { hosts, cidrs }) = egress {
        let scope = scope.push_prop("egress");

        if !vmm {
            Error::EgressRequiresEnforcement {
                entity,
                name: name.to_string(),
            }
            .push(scope, errors);
        }
        // Assembly copies both lists into the execution.
        let counts = [
            (
                "hosts",
                models::egress::check_count("egress.hosts", hosts.len(), models::egress::MAX_HOSTS),
            ),
            (
                "cidrs",
                models::egress::check_count("egress.cidrs", cidrs.len(), models::egress::MAX_CIDRS),
            ),
        ];
        if counts.iter().any(|(_, count)| count.is_err()) {
            for (prop, count) in counts {
                if let Err(detail) = count {
                    Error::TooManyEgressEntries {
                        entity,
                        name: name.to_string(),
                        detail,
                    }
                    .push(scope.push_prop(prop), errors);
                }
            }
            return None;
        }
        // Each host and CIDR on its own, so that every invalid one is reported.
        let hosts_scope = scope.push_prop("hosts");
        for (index, host) in hosts.iter().enumerate() {
            if let Err(detail) = models::egress::hosts("egress.hosts", std::slice::from_ref(host)) {
                Error::InvalidEgressHost {
                    entity,
                    name: name.to_string(),
                    detail,
                }
                .push(hosts_scope.push_item(index), errors);
            }
        }
        let cidrs_scope = scope.push_prop("cidrs");
        for (index, cidr) in cidrs.iter().enumerate() {
            if let Err(detail) = models::egress::cidrs("egress.cidrs", std::slice::from_ref(cidr)) {
                Error::InvalidEgressCidr {
                    entity,
                    name: name.to_string(),
                    detail,
                }
                .push(cidrs_scope.push_item(index), errors);
            }
        }
    }
    assemble::connector_execution(vmm, egress).map(Box::new)
}

/// Issue a unary Validate `kind` to the task's connector (or to the permissive
/// no-op connector when `no_op`). Errors are pushed to `errors` under `scope`.
/// Returns the Validated response, network ports, and the ConnectorSpec.
async fn validate_connector<V>(
    scope: Scope<'_>,
    connectors: &Connectors<'_>,
    no_op: bool,
    data_plane_id: models::Id,
    log_level: Option<&str>,
    execution: Option<Box<proto_flow::flow::ConnectorExecution>>,
    kind: proto_flow::connector::request::Kind,
    unwrap_validated: fn(proto_flow::connector::response::Kind) -> Option<V>,
    errors: &mut tables::Errors,
) -> Option<(
    V,
    Vec<proto_flow::flow::NetworkPort>,
    proto_flow::flow::ConnectorSpec,
)> {
    use proto_flow::connector::request;

    let protocol = match &kind {
        request::Kind::Capture(_) => "capture",
        request::Kind::Derive(_) => "derivation",
        request::Kind::Materialize(_) => "materialization",
    };
    let request = proto_flow::connector::Request {
        start: Some(request::Start {
            log_level: log_level
                .and_then(proto_flow::ops::log::Level::from_str_name)
                .unwrap_or_default() as i32,
            execution,
            ..Default::default()
        }),
        kind: Some(kind),
        ..Default::default()
    };

    let result = if no_op {
        noop::no_op_connector(request).await
    } else {
        connectors(data_plane_id, request).await
    };
    let (started, response) = match result {
        Ok(response) => response,
        Err(detail) => {
            Error::Connector { detail }.push(scope, errors);
            return None;
        }
    };

    // `proto_grpc::connector::unary` verified that Started.Spec is present and
    // that it and the response are of the request's protocol, so a missing Spec
    // is a bug in a `Connectors` implementation rather than a connector fault.
    // `unwrap_validated` checks only for Validated.
    let Some(validated) = unwrap_validated(response) else {
        Error::Connector {
            detail: anyhow::anyhow!("connector did not return {protocol} Validated"),
        }
        .push(scope, errors);
        return None;
    };
    let network_ports = started.container.unwrap_or_default().advertised_ports;
    for port in &network_ports {
        if !is_valid_network_port(port.number) {
            Error::NetworkPortInvalid { port: port.number }.push(scope, errors);
        }
    }

    use proto_flow::connector::response::started::Spec;
    let spec = match started.spec.expect("unary verified Started.Spec is set") {
        Spec::Capture(spec) => {
            let proto_flow::capture::response::Spec {
                protocol,
                config_schema_json,
                resource_config_schema_json,
                documentation_url,
                oauth2,
                resource_path_pointers,
            } = *spec;
            proto_flow::flow::ConnectorSpec {
                protocol,
                config_schema_json,
                resource_config_schema_json,
                documentation_url,
                oauth2,
                resource_path_pointers,
            }
        }
        Spec::Derive(spec) => {
            let proto_flow::derive::response::Spec {
                protocol,
                config_schema_json,
                resource_config_schema_json,
                documentation_url,
                oauth2,
            } = *spec;
            proto_flow::flow::ConnectorSpec {
                protocol,
                config_schema_json,
                resource_config_schema_json,
                documentation_url,
                oauth2,
                resource_path_pointers: Vec::new(),
            }
        }
        Spec::Materialize(spec) => {
            let proto_flow::materialize::response::Spec {
                protocol,
                config_schema_json,
                resource_config_schema_json,
                documentation_url,
                oauth2,
            } = *spec;
            proto_flow::flow::ConnectorSpec {
                protocol,
                config_schema_json,
                resource_config_schema_json,
                documentation_url,
                oauth2,
                resource_path_pointers: Vec::new(),
            }
        }
    };

    // A field which isn't JSON would fail to persist with the built spec.
    let spec_errors = connector_spec_errors(&spec);
    if !spec_errors.is_empty() {
        for detail in spec_errors {
            Error::Connector { detail }.push(scope, errors);
        }
        return None;
    }

    Some((validated, network_ports, spec))
}

/// Errors of each field of a connector's Spec response which must be JSON, but
/// isn't. These fields are carried verbatim into the built spec, which is
/// persisted as JSON. A connector of the JSON codec can't return one which
/// isn't, but a connector of the protobuf codec can.
fn connector_spec_errors(spec: &proto_flow::flow::ConnectorSpec) -> Vec<anyhow::Error> {
    let proto_flow::flow::ConnectorSpec {
        config_schema_json,
        resource_config_schema_json,
        oauth2,
        ..
    } = spec;

    // An empty schema is omitted from the built spec's JSON, but each value
    // of an OAuth2 map is serialized.
    let mut fields: Vec<(String, &[u8])> = [
        ("configSchema", config_schema_json),
        ("resourceConfigSchema", resource_config_schema_json),
    ]
    .into_iter()
    .filter(|(_, value)| !value.is_empty())
    .map(|(field, value)| (format!("`{field}`"), value.as_ref()))
    .collect();

    if let Some(oauth2) = oauth2 {
        for (field, map) in [
            ("accessTokenHeaders", &oauth2.access_token_headers_json_map),
            (
                "accessTokenResponseMap",
                &oauth2.access_token_response_json_map,
            ),
            (
                "refreshTokenHeaders",
                &oauth2.refresh_token_headers_json_map,
            ),
            (
                "refreshTokenResponseMap",
                &oauth2.refresh_token_response_json_map,
            ),
        ] {
            fields.extend(
                map.iter()
                    .map(|(key, value)| (format!("`oauth2.{field}` {key:?}"), value.as_ref())),
            );
        }
    }

    fields
        .into_iter()
        .filter_map(|(field, value)| {
            let err = serde_json::from_slice::<&serde_json::value::RawValue>(value).err()?;
            Some(anyhow::anyhow!(
                "connector Spec response {field} is not JSON: {err}"
            ))
        })
        .collect()
}
