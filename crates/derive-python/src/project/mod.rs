//! A derivation which is a project of `files` (a `ProjectConfig`).

use anyhow::Context;
use models::custom_connector;
use proto_flow::{derive, flow};
use python_connector::{ENTRY, Install, Project, ProjectConfig, Staged};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};

mod codegen;

/// Is `request` of a derivation which is a project? Only a `ProjectConfig`
/// has the `SENTINEL` property.
pub fn is_project(request: &derive::Request) -> bool {
    let config_json = match &request.kind {
        Some(derive::request::Kind::Spec(spec)) => &spec.config_json,
        Some(derive::request::Kind::Validate(validate)) => &validate.config_json,
        Some(derive::request::Kind::Open(open)) => match open
            .collection
            .as_ref()
            .and_then(|collection| collection.derivation.as_ref())
        {
            Some(derivation) => &derivation.config_json,
            None => return false,
        },
        _ => return false,
    };
    serde_json::from_slice::<BTreeMap<String, serde_json::Value>>(config_json)
        .is_ok_and(|config| config.contains_key(python_connector::SENTINEL))
}

/// Serve the requests of a project: `request`, and then those of `requests`.
pub fn run(
    request: derive::Request,
    mut requests: std::io::BufReader<std::io::Stdin>,
) -> anyhow::Result<()> {
    let mut stdout = std::io::stdout();
    let mut line = String::new();
    let mut next = Some(request);

    // Handle Spec and Validate requests, breaking upon an Open.
    let mut open = loop {
        let request = match next.take() {
            Some(request) => request,
            None => {
                line.clear();
                if requests.read_line(&mut line)? == 0 {
                    return Ok(()); // Clean EOF.
                }
                serde_json::from_str(&line).context("parsing connector request")?
            }
        };

        let response = match request.kind {
            Some(derive::request::Kind::Spec(spec)) => {
                derive::response::Kind::Spec(Box::new(spec_response(&spec.config_json)))
            }
            Some(derive::request::Kind::Validate(validate)) => {
                derive::response::Kind::Validated(validate_derivation(*validate)?)
            }
            Some(derive::request::Kind::Open(open)) => break open,
            kind => anyhow::bail!("unexpected request {kind:?}"),
        };
        stdout.write_all(
            &serde_json::to_vec(&derive::Response {
                kind: Some(response),
                ..Default::default()
            })
            .unwrap(),
        )?;
        stdout.write_all("\n".as_bytes())?;
    };

    // `collection` and its `derivation` are taken from `open` to be staged,
    // and are restored after `config_json` is rewritten.
    let mut collection = open
        .collection
        .take()
        .context("Open request missing collection")?;
    let mut derivation = collection
        .derivation
        .take()
        .context("Collection missing derivation")?;

    let transforms = resolve_transforms(
        derivation
            .resolved_transforms()
            .map(|(transform, resolved)| (transform.name.as_str(), resolved)),
    )?;
    let ProjectConfig { project, config } = parse_config(&derivation.config_json)?;
    let staged = stage(
        &project,
        &collection,
        &codegen::types_py(&collection, &transforms, &project.spec)?,
        &transforms,
        Install::of_request(false, project.has_lock()),
    )?;

    // User code sees only its own configuration, without the sentinel.
    derivation.config_json = serde_json::to_vec(&config).unwrap().into();
    collection.derivation = Some(derivation);
    open.collection = Some(collection);

    let open = derive::Request {
        kind: Some(derive::request::Kind::Open(open)),
        ..Default::default()
    };

    tracing::debug!(temp_dir = ?staged.root(), "starting Python derivation");
    staged.hand_off(&["python", ENTRY], &open, requests)
}

/// Parse the connector configuration of a derivation into its ProjectConfig,
/// whose declared spec has its defaults resolved.
fn parse_config(config_json: &[u8]) -> anyhow::Result<ProjectConfig> {
    let mut config = serde_json::from_slice::<ProjectConfig>(config_json)
        .context("invalid derivation configuration")?;
    config.project.spec = resolve_spec(config.project.spec);
    Ok(config)
}

/// Resolve the schemas which a derivation's declared `spec` omits to this
/// connector's defaults: `Spec::config_schema_or_default`, and a transform
/// `lambda` of `{readOnly: boolean}`.
fn resolve_spec(mut spec: custom_connector::Spec) -> custom_connector::Spec {
    let config_schema = spec.config_schema_or_default().to_string();
    spec.config_schema = Some(models::Schema::new(
        models::RawValue::from_string(config_schema).unwrap(),
    ));
    spec.resource_config_schema.get_or_insert_with(|| {
        models::Schema::new(models::RawValue::from_value(&serde_json::json!({
            "type": "object",
            "properties": {
                "readOnly": {
                    "type": "boolean",
                    "default": false,
                    "description": "Does this transform never publish documents?",
                },
            },
        })))
    });
    spec
}

/// Answer a Spec from the spec declared by a ProjectConfig, without staging
/// or running its code. An invalid configuration, which Validate reports,
/// has the response of images which predate ProjectConfig, whose schemas
/// allow anything.
fn spec_response(config_json: &[u8]) -> derive::response::Spec {
    let Ok(ProjectConfig { project, .. }) = serde_json::from_slice(config_json) else {
        return derive::response::Spec {
            protocol: python_connector::PROTOCOL,
            config_schema_json: "{}".into(),
            resource_config_schema_json: "{}".into(),
            documentation_url: DOCUMENTATION_URL.to_string(),
            oauth2: None,
        };
    };
    let custom_connector::Spec {
        config_schema,
        resource_config_schema,
        oauth2,
    } = resolve_spec(project.spec);

    let schema_json = |schema: Option<models::Schema>| {
        schema
            .expect("resolved by resolve_spec")
            .get()
            .to_string()
            .into()
    };

    derive::response::Spec {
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

fn validate_derivation(
    mut validate: derive::request::Validate,
) -> anyhow::Result<derive::response::Validated> {
    let ProjectConfig { project, config } = parse_config(&validate.config_json)?;

    // User code sees only its own configuration, without the sentinel.
    if let Some(derivation) = validate
        .last_collection
        .as_mut()
        .and_then(|collection| collection.derivation.as_mut())
    {
        models::custom_connector::strip_sentinel(
            &mut derivation.config_json,
            python_connector::SENTINEL,
        );
    }
    validate.config_json = serde_json::to_vec(&config).unwrap().into();

    let derive::request::Validate {
        collection,
        project_root,
        ..
    } = &validate;

    let collection = collection.as_ref().unwrap();
    let project_root = project_root.trim_end_matches('/');

    if validate
        .transforms
        .iter()
        .any(|transform| !transform.shuffle_lambda_config_json.is_empty())
    {
        anyhow::bail!("computed shuffles are not supported yet");
    }
    let transforms = resolve_transforms(
        validate
            .resolved_transforms()
            .map(|(transform, resolved)| (transform.name.as_str(), resolved)),
    )?;

    let types = codegen::types_py(collection, &transforms, &project.spec)?;
    let mut generated_files: BTreeMap<String, String> =
        python_connector::module_files(&collection.name, types.clone())
            .into_iter()
            .map(|(path, content)| (format!("{project_root}/{path}"), content))
            .collect();

    // A project having listed files which don't exist yet can't be run.
    // They're given starters (other than a lock, which the user creates), and
    // there's no code to decide whether its transforms are read-only. Its
    // missing files are load errors, and it can't be published.
    let missing = project.missing();
    if !missing.is_empty() {
        for path in missing {
            if let Some(starter) = starter(collection, &transforms, path) {
                generated_files.insert(format!("{project_root}/{path}"), starter);
            }
        }
        return Ok(derive::response::Validated {
            transforms: vec![Default::default(); transforms.len()],
            generated_files,
        });
    }

    let staged = stage(
        &project,
        collection,
        &types,
        &transforms,
        Install::of_request(true, project.has_lock()),
    )?;

    staged.check_types()?;

    // The derivation's own `validate` decides whether each transform is
    // read-only, and may fail validation outright.
    let validated = staged.run(
        &["python", ENTRY, "validate"],
        &serde_json::to_vec(&validate).unwrap(),
    )?;
    let mut validated: derive::response::Validated = serde_json::from_slice(&validated)
        .context("failed to parse the derivation's Validated response")?;

    if validated.transforms.len() != transforms.len() {
        anyhow::bail!(
            "derivation `validate` returned {} transforms, but the derivation has {}",
            validated.transforms.len(),
            transforms.len(),
        );
    }
    validated.generated_files = generated_files;

    tracing::info!(collection_name = %collection.name, "validation successful");

    Ok(validated)
}

/// Starter content of a listed file at `path` which doesn't exist yet:
/// a working derivation as its entry, a project manifest, none of a lock,
/// or else empty.
fn starter(
    collection: &flow::CollectionSpec,
    transforms: &[(&str, &flow::CollectionSpec)],
    path: &str,
) -> Option<String> {
    let dir = custom_connector::task_dir(&collection.name);

    if path == python_connector::entry(dir) {
        Some(codegen::starter_py(collection, transforms))
    } else if path == python_connector::MANIFEST {
        Some(python_connector::starter_manifest(dir))
    } else if path == python_connector::LOCK {
        None
    } else {
        Some(String::new())
    }
}

/// Resolve transforms into their names and source collections.
fn resolve_transforms<'a>(
    transforms: impl Iterator<Item = (&'a str, Option<proto_flow::linked::Resolved<'a>>)>,
) -> anyhow::Result<Vec<(&'a str, &'a flow::CollectionSpec)>> {
    transforms
        .map(|(name, resolved)| {
            let (source, _identity) = resolved.context("transform missing source collection")?;
            Ok((name, source))
        })
        .collect()
}

/// Stage the project of a derivation with its generated `types` and entry
/// point, and install its dependencies.
fn stage(
    project: &Project,
    collection: &flow::CollectionSpec,
    types: &str,
    transforms: &[(&str, &flow::CollectionSpec)],
    install: Install,
) -> anyhow::Result<Staged> {
    let mut generated = python_connector::module_files(&collection.name, types.to_string());
    generated.push((
        ENTRY.to_string(),
        codegen::main_py(
            collection,
            transforms,
            custom_connector::task_dir(&collection.name),
        ),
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

    tracing::debug!(temp_dir = ?staged.root(), ?install, "staged Python derivation");

    Ok(staged)
}

#[cfg(test)]
mod test {
    use super::{is_project, parse_config, spec_response};
    use serde_json::json;

    #[test]
    fn projects_are_distinguished_by_their_sentinel() {
        let spec = |config: serde_json::Value| {
            serde_json::from_value(json!({"spec": {"connectorType": "IMAGE", "config": config}}))
                .unwrap()
        };
        let open = |config: serde_json::Value| {
            serde_json::from_value(json!({"open": {"collection": {
                "name": "acmeCo/orders",
                "derivation": {"connectorType": "IMAGE", "config": config},
            }}}))
            .unwrap()
        };

        assert!(is_project(&spec(json!({"_python": {}}))));
        assert!(is_project(&open(json!({"module": "user", "_python": {}}))));

        // A legacy module, or the `{}` of a bare image Spec, isn't a project.
        assert!(!is_project(&spec(
            json!({"module": "class Derivation: pass\n"})
        )));
        assert!(!is_project(&open(
            json!({"module": "class Derivation: pass\n"})
        )));
        assert!(!is_project(&spec(json!({}))));
    }

    #[test]
    fn configurations_are_parsed() {
        let current = br#"{
            "region": "north",
            "_python": {
                "files": {
                    "pyproject.toml": "[project]\n",
                    "orders/__init__.py": "class Derivation: pass\n",
                    "orders/geo.py": "def region_for(doc):\n    return doc\n",
                    "orders/missing.py": null
                },
                "spec": {"configSchema": {"type": "object"}}
            }
        }"#;
        let parse = |config: &[u8]| parse_config(config).map_err(|err| format!("{err:#}"));
        let current = parse(current).unwrap();

        insta::assert_debug_snapshot!((
            &current,
            parse(br#"{"_python": {"files": {"a.json": {"not": "text"}}}}"#),
            parse(b"{}"),
            parse(b""),
        ));
    }

    #[test]
    fn specs_are_answered_from_the_sentinel() {
        let declared = serde_json::json!({
            "apiKey": "hunter2",
            "_python": {
                "spec": {
                    "configSchema": {
                        "type": "object",
                        "properties": {"apiKey": {"type": "string", "secret": true}},
                    },
                    "resourceConfigSchema": {
                        "type": "object",
                        "properties": {"window": {"type": "string"}},
                    },
                    "oauth2": {
                        "provider": "acme",
                        "authUrlTemplate": "https://acme.example/authorize",
                        "accessTokenUrlTemplate": "https://acme.example/token",
                        "accessTokenResponseMap": {"access_token": "/access_token"},
                    },
                },
            },
        });

        let responses = serde_json::to_value([
            spec_response(declared.to_string().as_bytes()),
            // A sentinel which declares nothing has the connector's defaults.
            spec_response(br#"{"_python": {}}"#),
            // An invalid configuration, which Validate reports, has the
            // response of images which predate ProjectConfig.
            spec_response(br#"{"_python": {"files": []}}"#),
        ])
        .unwrap();
        insta::assert_json_snapshot!(responses);
    }
}
