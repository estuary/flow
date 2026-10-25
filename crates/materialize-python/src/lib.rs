use anyhow::Context;
use codegen::Binding;
use models::custom_connector::{Spec, task_dir};
use proto_flow::flow;
use proto_flow::materialize::{Request, Response, request, response};
use python_connector::{ENTRY, Install, Project, ProjectConfig, Staged};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};

mod codegen;

pub fn run() -> anyhow::Result<()> {
    let mut requests = std::io::BufReader::new(std::io::stdin());
    let mut stdout = std::io::stdout();
    let mut line = String::new();

    // Handle Spec, Validate, and Apply requests, breaking upon an Open.
    let mut open = loop {
        line.clear();
        if requests.read_line(&mut line)? == 0 {
            return Ok(()); // Clean EOF.
        }
        let request: Request = serde_json::from_str(&line).context("parsing connector request")?;

        let response = match request.kind {
            Some(request::Kind::Spec(spec)) => {
                response::Kind::Spec(Box::new(spec_response(&spec.config_json)))
            }
            Some(request::Kind::Validate(validate)) => {
                response::Kind::Validated(validate_materialization(*validate)?)
            }
            Some(request::Kind::Apply(apply)) => {
                response::Kind::Applied(apply_materialization(*apply)?)
            }
            Some(request::Kind::Open(open)) => break open,
            kind => anyhow::bail!("unexpected request {kind:?}"),
        };
        stdout.write_all(
            &serde_json::to_vec(&Response {
                kind: Some(response),
                ..Default::default()
            })
            .unwrap(),
        )?;
        stdout.write_all("\n".as_bytes())?;
    };

    let materialization = open
        .materialization
        .as_ref()
        .context("Open request missing materialization")?;
    let project = project_of(&materialization.config_json)?;
    let bindings = spec_bindings(materialization)?;
    let staged = stage(
        &materialization.name,
        &project,
        &bindings,
        Install::of_request(false, project.has_lock()),
    )?;
    std::mem::drop(bindings);

    // User code sees only its own configuration, without the sentinel.
    strip_sentinels(open.materialization.as_mut());
    strip_sentinel(&mut open.sealed_config_json);

    let open = Request {
        kind: Some(request::Kind::Open(open)),
        ..Default::default()
    };
    tracing::debug!(temp_dir = ?staged.root(), "starting Python materialization");
    staged.hand_off(&["python", ENTRY], &open, requests)
}

fn validate_materialization(
    mut validate: request::Validate,
) -> anyhow::Result<response::Validated> {
    let project = project_of(&validate.config_json)?;
    let project_root = validate.project_root.trim_end_matches('/').to_string();
    let bindings = validate_bindings(&validate, &project.spec)?;
    let defaults = default_validated(&bindings);
    let mut generated_files = generated_files(&validate.name, &project, &bindings, &project_root)?;

    // A project having listed files which don't exist yet can't be run.
    // They're given starters (other than a lock, which the user creates), and
    // the materialization has its defaults. Its missing files are load
    // errors, and it can't be published.
    let missing = project.missing();
    if !missing.is_empty() {
        for path in missing {
            if let Some(starter) = starter(&validate.name, &bindings, path) {
                generated_files.insert(format!("{project_root}/{path}"), starter);
            }
        }
        return Ok(response::Validated {
            bindings: defaults,
            generated_files,
        });
    }

    let staged = stage(
        &validate.name,
        &project,
        &bindings,
        Install::of_request(true, project.has_lock()),
    )?;
    std::mem::drop(bindings);
    staged.check_types()?;

    // User code sees only its own configuration, without the sentinel.
    strip_sentinel(&mut validate.config_json);
    strip_sentinels(validate.last_materialization.as_mut());

    let input = serde_json::json!({
        "validate": validate,
        "validated": response::Validated {
            bindings: defaults.clone(),
            generated_files: BTreeMap::new(),
        },
    });
    let output = staged.run(
        &["python", ENTRY, "validate"],
        &serde_json::to_vec(&input).unwrap(),
    )?;
    let validated: response::Validated = serde_json::from_slice(&output)
        .context("parsing the Validated of `Materialization.validate`")?;

    check_validated(&defaults, &validated)?;

    Ok(response::Validated {
        bindings: validated.bindings,
        generated_files,
    })
}

fn apply_materialization(mut apply: request::Apply) -> anyhow::Result<response::Applied> {
    let materialization = apply
        .materialization
        .as_ref()
        .context("Apply request missing materialization")?;
    let project = project_of(&materialization.config_json)?;
    let bindings = spec_bindings(materialization)?;
    let staged = stage(
        &materialization.name,
        &project,
        &bindings,
        Install::of_request(false, project.has_lock()),
    )?;
    std::mem::drop(bindings);

    strip_sentinels(apply.materialization.as_mut());
    strip_sentinels(apply.last_materialization.as_mut());

    let output = staged.run(
        &["python", ENTRY, "apply"],
        &serde_json::to_vec(&apply).unwrap(),
    )?;
    serde_json::from_slice(&output).context("parsing the Applied of `Materialization.apply`")
}

/// Parse the Project of a materialization's configuration, whose declared
/// spec has its defaults resolved.
fn project_of(config_json: &[u8]) -> anyhow::Result<Project> {
    let ProjectConfig { mut project, .. } = serde_json::from_slice(config_json)
        .with_context(|| format!("invalid `{}` configuration", python_connector::SENTINEL))?;
    project.spec = resolve_spec(project.spec);
    Ok(project)
}

/// Remove the `_python` sentinel from the configuration of `materialization`,
/// before it's handed to user code.
fn strip_sentinels(materialization: Option<&mut flow::MaterializationSpec>) {
    if let Some(materialization) = materialization {
        strip_sentinel(&mut materialization.config_json);
    }
}

fn strip_sentinel(config_json: &mut bytes::Bytes) {
    models::custom_connector::strip_sentinel(config_json, python_connector::SENTINEL);
}

/// Resolve the schemas which a materialization's declared `spec` omits to
/// this connector's defaults: `Spec::config_schema_or_default`, and a resource
/// of the common shape of SQL materializations.
fn resolve_spec(mut spec: Spec) -> Spec {
    let config_schema = spec.config_schema_or_default().to_string();
    spec.config_schema = Some(models::Schema::new(
        models::RawValue::from_string(config_schema).unwrap(),
    ));
    spec.resource_config_schema.get_or_insert_with(|| {
        models::Schema::new(models::RawValue::from_value(&serde_json::json!({
            "type": "object",
            "properties": {
                "table": {
                    "type": "string",
                    "title": "Table",
                    "description": "Name of the endpoint resource of this binding.",
                    "x-collection-name": true,
                },
                "schema": {
                    "type": "string",
                    "title": "Alternative Schema",
                    "description": "Schema or namespace of the endpoint resource (optional).",
                    "x-schema-name": true,
                },
                "delta_updates": {
                    "type": "boolean",
                    "default": false,
                    "title": "Delta Updates",
                    "description": "Should updates of this resource be delta updates, which are never loaded?",
                    "x-delta-updates": true,
                },
            },
            "required": ["table"],
        })))
    });
    spec
}

/// Answer a Spec from the spec declared by a ProjectConfig, without staging
/// or running its code. Any other configuration (the `{}` of a bare image
/// Spec, or an invalid one, which Validate reports) has the connector's
/// defaults.
fn spec_response(config_json: &[u8]) -> response::Spec {
    let spec = serde_json::from_slice::<ProjectConfig>(config_json)
        .map(|config| config.project.spec)
        .unwrap_or_default();
    let Spec {
        config_schema,
        resource_config_schema,
        oauth2,
    } = resolve_spec(spec);

    let schema_json = |schema: Option<models::Schema>| {
        schema
            .expect("resolved by resolve_spec")
            .get()
            .to_string()
            .into()
    };

    response::Spec {
        protocol: python_connector::PROTOCOL,
        config_schema_json: schema_json(config_schema),
        resource_config_schema_json: schema_json(resource_config_schema),
        documentation_url: DOCUMENTATION_URL.to_string(),
        // `models::custom_connector::OAuth2` mirrors `flow::OAuth2`.
        oauth2: oauth2.map(|oauth2| {
            serde_json::from_value(serde_json::to_value(oauth2).unwrap())
                .expect("OAuth2 of a Spec is a flow::OAuth2")
        }),
    }
}

const DOCUMENTATION_URL: &str = "https://docs.estuary.dev";

/// Bindings of a Validate request. Each binding's resource path and
/// delta-updates mode are its resource configuration's, at the locations
/// annotated by the resolved `spec.resourceConfigSchema`.
fn validate_bindings<'a>(
    validate: &'a request::Validate,
    spec: &Spec,
) -> anyhow::Result<Vec<Binding<'a>>> {
    let schema = spec
        .resource_config_schema
        .as_ref()
        .expect("resolved by resolve_spec");
    let pointers = tables::utils::pointer_for_schema(schema.get())
        .context("invalid `resourceConfigSchema`")?;

    let bindings: Vec<_> = validate
        .resolved_bindings()
        .enumerate()
        .map(|(index, (binding, resolved))| {
            let (collection, _) =
                resolved.with_context(|| format!("binding {index} is missing its collection"))?;
            let resource: serde_json::Value = serde_json::from_slice(&binding.resource_config_json)
                .with_context(|| {
                    format!("binding {index} has an invalid resource configuration")
                })?;
            let (resource_path, delta_updates) = resource_of(&pointers, &resource)
                .with_context(|| format!("binding {index} of collection {}", collection.name))?;

            Ok((
                resource_path,
                delta_updates,
                collection,
                binding.group_by.as_slice(),
            ))
        })
        .collect::<anyhow::Result<_>>()?;

    Binding::of(bindings)
}

/// Resource path and delta-updates mode of a resource configuration: its
/// `x-schema-name` (if non-empty) followed by its `x-collection-name`,
/// and its `x-delta-updates` (or else false).
fn resource_of(
    pointers: &tables::utils::ResourceSpecPointers,
    resource: &serde_json::Value,
) -> anyhow::Result<(Vec<String>, bool)> {
    let string_at = |ptr: &json::Pointer| {
        ptr.query(resource)
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.is_empty())
    };
    let name = string_at(&pointers.x_collection_name).with_context(|| {
        format!(
            "its resource configuration has no `{}`, which is the name of its resource",
            pointers.x_collection_name
        )
    })?;
    let schema = pointers.x_schema_name.as_ref().and_then(string_at);

    let delta_updates = pointers
        .x_delta_updates
        .as_ref()
        .and_then(|ptr| ptr.query(resource))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or_default();

    Ok((
        schema
            .into_iter()
            .chain([name])
            .map(str::to_string)
            .collect(),
        delta_updates,
    ))
}

/// Bindings of a built MaterializationSpec, which carry their validated
/// resource paths, delta-updates modes, and keys.
fn spec_bindings(materialization: &flow::MaterializationSpec) -> anyhow::Result<Vec<Binding<'_>>> {
    let bindings: Vec<_> = materialization
        .resolved_bindings()
        .enumerate()
        .map(|(index, (binding, resolved))| {
            let (collection, _) =
                resolved.with_context(|| format!("binding {index} is missing its collection"))?;
            let keys = binding
                .field_selection
                .as_ref()
                .map(|selection| selection.keys.as_slice())
                .unwrap_or_default();

            Ok((
                binding.resource_path.clone(),
                binding.delta_updates,
                collection,
                keys,
            ))
        })
        .collect::<anyhow::Result<_>>()?;

    Binding::of(bindings)
}

/// Default Validated bindings, whose constraints require the root document,
/// allow the fields of the binding's key, and forbid every other field.
/// User code sees each binding's document and key, and nothing else.
fn default_validated(bindings: &[Binding]) -> Vec<response::validated::Binding> {
    use response::validated::{Constraint, ProjectionConstraint, constraint::Type};

    bindings
        .iter()
        .map(|binding| {
            let projection_constraints = binding
                .collection
                .projections
                .iter()
                .map(|projection| {
                    let (type_, reason) = if projection.ptr.is_empty() {
                        (
                            Type::LocationRequired,
                            "The root document is the `doc` of each stored document",
                        )
                    } else if binding.keys.contains(&projection.field) {
                        (
                            Type::FieldOptional,
                            "The field is a component of the binding's key",
                        )
                    } else {
                        (
                            Type::FieldForbidden,
                            "Only the root document and its key are materialized",
                        )
                    };
                    ProjectionConstraint {
                        field: projection.field.clone(),
                        constraint: Some(Constraint {
                            r#type: type_ as i32,
                            reason: reason.to_string(),
                            folded_field: String::new(),
                        }),
                    }
                })
                .collect();

            response::validated::Binding {
                resource_path: binding.resource_path.clone(),
                delta_updates: binding.delta_updates,
                projection_constraints,
                ..Default::default()
            }
        })
        .collect()
}

/// Check that `Materialization.validate` kept each binding of `defaults`,
/// with its resource path and delta-updates mode, which are its resource
/// configuration's.
fn check_validated(
    defaults: &[response::validated::Binding],
    validated: &response::Validated,
) -> anyhow::Result<()> {
    if validated.bindings.len() != defaults.len() {
        anyhow::bail!(
            "Materialization.validate left {} bindings, but the materialization has {}",
            validated.bindings.len(),
            defaults.len(),
        );
    }
    for (default, binding) in defaults.iter().zip(validated.bindings.iter()) {
        if binding.resource_path != default.resource_path {
            anyhow::bail!(
                "Materialization.validate changed the resource path of binding {:?} to {:?}: \
                 a binding's resource path is that of its resource configuration",
                default.resource_path,
                binding.resource_path,
            );
        }
        if binding.delta_updates != default.delta_updates {
            anyhow::bail!(
                "Materialization.validate changed the delta updates of binding {:?} to {}: \
                 a binding's delta updates are those of its resource configuration",
                default.resource_path,
                binding.delta_updates,
            );
        }
    }
    Ok(())
}

/// Stage the project of materialization `task` with its generated module and
/// entry point, and `install` its dependencies.
fn stage(
    task: &str,
    project: &Project,
    bindings: &[Binding],
    install: Install,
) -> anyhow::Result<Staged> {
    let mut generated = generated_module(task, &project.spec, bindings)?;
    generated.push((
        ENTRY.to_string(),
        codegen::main_py(task, bindings, task_dir(task)),
    ));

    let mut staged = Staged::stage(
        project
            .files
            .iter()
            .filter_map(|(path, content)| Some((path.as_str(), content.as_deref()?)))
            .chain(
                generated
                    .iter()
                    .map(|(path, content)| (path.as_str(), content.as_str())),
            ),
    )?;
    staged.install(install)?;

    tracing::debug!(temp_dir = ?staged.root(), ?install, "staged Python materialization");

    Ok(staged)
}

/// Generated files of a Validated response, keyed on their URL within the
/// user's project: the materialization's generated module, for the user's IDE.
fn generated_files(
    task: &str,
    project: &Project,
    bindings: &[Binding],
    project_root: &str,
) -> anyhow::Result<BTreeMap<String, String>> {
    Ok(generated_module(task, &project.spec, bindings)?
        .into_iter()
        .map(|(path, content)| (format!("{project_root}/{path}"), content))
        .collect())
}

/// Files of the module generated for materialization `task`, relative to the project.
fn generated_module(
    task: &str,
    spec: &Spec,
    bindings: &[Binding],
) -> anyhow::Result<Vec<(String, String)>> {
    let content = codegen::types_py(task, spec, bindings)
        .context("failed to generate the materialization's types")?;
    Ok(python_connector::module_files(task, content))
}

/// Starter content of a listed file at `path` which doesn't exist yet: a
/// working materialization as its entry, a project manifest, none of a lock,
/// or else empty.
fn starter(task: &str, bindings: &[Binding], path: &str) -> Option<String> {
    let dir = task_dir(task);

    if path == python_connector::entry(dir) {
        Some(codegen::starter_py(task, bindings))
    } else if path == python_connector::MANIFEST {
        Some(python_connector::starter_manifest(dir))
    } else if path == python_connector::LOCK {
        None
    } else {
        Some(String::new())
    }
}

#[cfg(test)]
mod test {
    use super::*;

    /// A Validate of two bindings: a delta-updates binding having a schema,
    /// and a standard-updates binding of a collection having a composite key.
    fn fixture_validate(files: serde_json::Value, spec: serde_json::Value) -> request::Validate {
        let projection = |ptr: &str, field: &str, types: serde_json::Value, exists: &str| serde_json::json!({"ptr": ptr, "field": field, "inference": {"types": types, "exists": exists}});
        serde_json::from_value(serde_json::json!({
            "name": "acmeCo/materialize-acme",
            "connectorType": "IMAGE",
            "config": {"apiKey": "k", "_python": {"files": files, "spec": spec}},
            "bindings": [
                {
                    "resourceConfig": {"table": "Contacts", "schema": "crm", "delta_updates": true},
                    "collection": {
                        "name": "acmeCo/contacts",
                        "key": ["/id"],
                        "writeSchema": {
                            "type": "object",
                            "properties": {"id": {"type": "integer"}, "email": {"type": "string"}},
                            "required": ["id", "email"],
                        },
                        "projections": [
                            projection("", "flow_document", serde_json::json!(["object"]), "MUST"),
                            projection("/id", "id", serde_json::json!(["integer"]), "MUST"),
                            projection("/email", "email", serde_json::json!(["string"]), "MUST"),
                        ],
                    },
                    "groupBy": ["id"],
                },
                {
                    "resourceConfig": {"table": "page_views"},
                    "collection": {
                        "name": "acmeCo/page-views",
                        "key": ["/site", "/page"],
                        "writeSchema": {
                            "type": "object",
                            "properties": {
                                "site": {"type": "string"},
                                "page": {"type": ["string", "null"]},
                                "views": {"type": "integer"},
                            },
                            "required": ["site", "views"],
                        },
                        "projections": [
                            projection("", "flow_document", serde_json::json!(["object"]), "MUST"),
                            projection("/site", "site/name", serde_json::json!(["string"]), "MUST"),
                            projection("/page", "count", serde_json::json!(["null", "string"]), "MAY"),
                            projection("/views", "views", serde_json::json!(["integer"]), "MUST"),
                        ],
                    },
                    "groupBy": ["site/name", "count"],
                },
            ],
            "projectRoot": "file:///project/acmeCo/",
        }))
        .unwrap()
    }

    #[test]
    fn specs_are_answered_from_the_sentinel() {
        let declared = serde_json::json!({"_python": {"files": {}, "spec": {
            "configSchema": {"type": "object", "properties": {"apiKey": {"type": "string", "secret": true}}},
            "resourceConfigSchema": {"type": "object", "properties": {"object": {"type": "string", "x-collection-name": true}}},
            "oauth2": {"provider": "acme", "authUrlTemplate": "https://acme.example/authorize", "accessTokenUrlTemplate": "https://acme.example/token"},
        }}});

        // A spec which declares nothing, or a configuration which isn't a
        // ProjectConfig, has the defaults of the connector.
        let responses = [
            spec_response(declared.to_string().as_bytes()),
            spec_response(br#"{"_python": {}}"#),
            spec_response(b"{}"),
        ]
        .map(|spec| Response {
            kind: Some(response::Kind::Spec(Box::new(spec))),
            ..Default::default()
        });
        insta::assert_json_snapshot!(serde_json::to_value(responses).unwrap());
    }

    #[test]
    fn bindings_and_their_defaults() {
        let validate = fixture_validate(serde_json::json!({}), serde_json::json!({}));
        let project = project_of(&validate.config_json).unwrap();
        let bindings = validate_bindings(&validate, &project.spec).unwrap();

        insta::assert_debug_snapshot!((
            bindings
                .iter()
                .map(|b| (
                    &b.name,
                    &b.pascal,
                    &b.resource_path,
                    b.delta_updates,
                    b.keys
                ))
                .collect::<Vec<_>>(),
            serde_json::to_value(default_validated(&bindings)).unwrap(),
        ));
    }

    #[test]
    fn resources_and_their_errors() {
        let pointers = tables::utils::pointer_for_schema(
            resolve_spec(Spec::default())
                .resource_config_schema
                .unwrap()
                .get(),
        )
        .unwrap();
        let resource = |resource: serde_json::Value| {
            resource_of(&pointers, &resource).map_err(|err| format!("{err:#}"))
        };

        insta::assert_debug_snapshot!([
            resource(serde_json::json!({"table": "t"})),
            // An empty schema is no schema.
            resource(serde_json::json!({"table": "t", "schema": "", "delta_updates": true})),
            resource(serde_json::json!({"table": "t", "schema": "s", "delta_updates": false})),
            resource(serde_json::json!({"table": ""})),
            resource(serde_json::json!({"schema": "s"})),
        ]);

        // A declared resource schema must annotate its resource's name.
        let validate = fixture_validate(
            serde_json::json!({}),
            serde_json::json!({"resourceConfigSchema": {"type": "object", "properties": {"table": {"type": "string"}}}}),
        );
        let project = project_of(&validate.config_json).unwrap();
        let err = validate_bindings(&validate, &project.spec).unwrap_err();
        insta::assert_snapshot!(format!("{err:#}"), @"invalid `resourceConfigSchema`: resource spec schema does not contain any location annotated with x-collection-name");
    }

    #[test]
    fn validated_bindings_keep_their_paths_and_delta_updates() {
        let defaults = vec![response::validated::Binding {
            resource_path: vec!["crm".to_string(), "contacts".to_string()],
            delta_updates: true,
            ..Default::default()
        }];
        let check = |bindings: Vec<response::validated::Binding>| {
            check_validated(
                &defaults,
                &response::Validated {
                    bindings,
                    ..Default::default()
                },
            )
            .map_err(|err| format!("{err:#}"))
        };
        let mut moved = defaults.clone();
        moved[0].resource_path.pop();
        let mut standard = defaults.clone();
        standard[0].delta_updates = false;
        let mut constrained = defaults.clone();
        constrained[0].case_insensitive_fields = true;

        insta::assert_debug_snapshot!([
            check(constrained),
            check(Vec::new()),
            check(moved),
            check(standard),
        ]);
    }

    #[test]
    fn missing_files_are_given_starters() {
        let validate = fixture_validate(
            serde_json::json!({
                "pyproject.toml": null,
                "materialize-acme/__init__.py": null,
                "materialize-acme/models.py": null,
                // A lock has no starter.
                "uv.lock": null,
            }),
            serde_json::json!({}),
        );
        let validated = validate_materialization(validate).unwrap();

        insta::assert_debug_snapshot!(
            "starter_files",
            validated.generated_files.keys().collect::<Vec<_>>()
        );
        insta::assert_snapshot!(
            "starter_py",
            validated.generated_files["file:///project/acmeCo/materialize-acme/__init__.py"]
        );
    }

    #[test]
    fn generated_module_and_entry() {
        let validate = fixture_validate(
            serde_json::json!({}),
            serde_json::json!({"configSchema": {
                "type": "object",
                "properties": {"apiKey": {"type": "string", "secret": true}},
                "required": ["apiKey"],
            }}),
        );
        let project = project_of(&validate.config_json).unwrap();
        let bindings = validate_bindings(&validate, &project.spec).unwrap();

        insta::assert_snapshot!(
            "types_py",
            codegen::types_py(&validate.name, &project.spec, &bindings).unwrap()
        );
        insta::assert_snapshot!(
            "main_py",
            codegen::main_py(&validate.name, &bindings, task_dir(&validate.name))
        );
    }

    #[test]
    fn sentinels_are_stripped() {
        let validate = fixture_validate(serde_json::json!({}), serde_json::json!({}));
        let mut materialization = flow::MaterializationSpec {
            name: validate.name.clone(),
            config_json: validate.config_json.clone(),
            ..Default::default()
        };
        let mut sealed = validate.config_json.clone();

        strip_sentinels(Some(&mut materialization));
        strip_sentinel(&mut sealed);

        assert_eq!(materialization.config_json, r#"{"apiKey":"k"}"#);
        assert_eq!(sealed, r#"{"apiKey":"k"}"#);
    }
}
