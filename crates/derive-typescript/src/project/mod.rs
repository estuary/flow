//! A derivation which is a project of `files` (a `ProjectConfig`).

use anyhow::Context;
use models::custom_connector;
use proto_flow::{derive, flow};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};
use typescript_connector::{ESTUARY_PATH, ESTUARY_TS, Project, ProjectConfig, Staged};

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
        .is_ok_and(|config| config.contains_key(typescript_connector::SENTINEL))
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
        &collection.name,
        &codegen::types_ts(&collection, &transforms, &project.spec)?,
        &transforms,
    )?;

    // User code sees only its own configuration, without the sentinel.
    derivation.config_json = serde_json::to_vec(&config).unwrap().into();
    collection.derivation = Some(derivation);
    open.collection = Some(collection);

    let open = derive::Request {
        kind: Some(derive::request::Kind::Open(open)),
        ..Default::default()
    };

    tracing::debug!(temp_dir = ?staged.root(), "starting TypeScript derivation");
    staged.hand_off(DENO_PERMISSIONS, &open, requests)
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

/// Answer a Spec from the spec declared by a ProjectConfig, without loading
/// its module. An invalid configuration, which Validate reports, has the
/// response of images which predate ProjectConfig, whose schemas allow
/// anything.
fn spec_response(config_json: &[u8]) -> derive::response::Spec {
    let Ok(ProjectConfig { project, .. }) = serde_json::from_slice(config_json) else {
        return derive::response::Spec {
            protocol: typescript_connector::PROTOCOL,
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
        protocol: typescript_connector::PROTOCOL,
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
            typescript_connector::SENTINEL,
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

    let types_content = codegen::types_ts(collection, &transforms, &project.spec)?;
    tracing::debug!(%types_content, "generated TS types");

    let mut generated_files: BTreeMap<String, String> = [
        (
            format!("{project_root}/{}", types_path(&collection.name)),
            types_content.clone(),
        ),
        (
            format!("{project_root}/{ESTUARY_PATH}"),
            ESTUARY_TS.to_string(),
        ),
        (
            format!("{project_root}/{DERIVE_PATH}"),
            DERIVE_TS.to_string(),
        ),
    ]
    .into();

    // A project having listed files which don't exist yet can't be run.
    // They're given starters (other than a lock, which the user creates), and
    // there's no code to decide whether its transforms are read-only. Its
    // missing files are load errors, and it can't be published.
    let entry = typescript_connector::entry(custom_connector::task_dir(&collection.name));
    let missing = project.missing();
    if !missing.is_empty() {
        for path in missing {
            let content = if path == entry {
                codegen::starter_ts(collection, &transforms)
            } else if path == typescript_connector::MANIFEST {
                typescript_connector::starter_manifest()
            } else if path == typescript_connector::LOCK {
                continue;
            } else {
                String::new()
            };
            generated_files.insert(format!("{project_root}/{path}"), content);
        }
        return Ok(derive::response::Validated {
            transforms: vec![Default::default(); transforms.len()],
            generated_files,
        });
    }

    let staged = stage(&project, &collection.name, &types_content, &transforms)?;

    tracing::debug!(temp_dir = ?staged.root(), "validating TypeScript derivation");

    staged.check(&entry)?;

    // The derivation's own `validate` decides whether each transform is
    // read-only, and may fail validation outright.
    let validated = staged.run(
        DENO_PERMISSIONS,
        &["validate"],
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

    Ok(validated)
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

/// Path of the generated types of a derived `collection`, which its module
/// imports as `flow/{collection}.ts` through the project's `deno.json`.
fn types_path(collection: &str) -> String {
    format!("{}/{collection}.ts", typescript_connector::GENERATED_PREFIX)
}

/// Stage a Deno project of the derivation's `files`, its generated `types`,
/// and its generated entry point, which imports the derivation's `mod.ts`.
/// It's frozen if it lists a lock.
fn stage(
    project: &Project,
    collection: &str,
    types: &str,
    transforms: &[(&str, &flow::CollectionSpec)],
) -> anyhow::Result<Staged> {
    let entry = format!(
        "../{}",
        typescript_connector::entry(custom_connector::task_dir(collection))
    );
    let main = codegen::main_ts(transforms, &entry);
    let types_path = types_path(collection);

    Staged::stage(
        project
            .files
            .iter()
            .filter_map(|(path, content)| Some((path.as_str(), content.as_deref()?)))
            .chain([
                (types_path.as_str(), types),
                (ESTUARY_PATH, ESTUARY_TS),
                (DERIVE_PATH, DERIVE_TS),
                (typescript_connector::ENTRY, main.as_str()),
            ]),
        project.has_lock(),
    )
}

#[cfg(test)]
mod test {
    use super::*;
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

        assert!(is_project(&spec(json!({"_typescript": {}}))));
        assert!(is_project(&open(
            json!({"module": "user", "_typescript": {}})
        )));

        // A legacy module, or the `{}` of a bare image Spec, isn't a project.
        assert!(!is_project(&spec(
            json!({"module": "export class Derivation {}"})
        )));
        assert!(!is_project(&open(
            json!({"module": "export class Derivation {}"})
        )));
        assert!(!is_project(&spec(json!({}))));
    }

    #[test]
    fn config_shapes() {
        let parse = |config: serde_json::Value| {
            parse_config(config.to_string().as_bytes()).map_err(|err| format!("{err:#}"))
        };

        insta::assert_debug_snapshot!([
            // A ProjectConfig, with user configuration beside the sentinel.
            parse(json!({
                "apiKey": "hunter2",
                "module": "a user property",
                "_typescript": {
                    "files": {"deno.json": "{}", "orders/mod.ts": "export class Derivation {}", "orders/missing.ts": null},
                    "spec": {"configSchema": {"type": "object"}},
                },
            })),
            // Errors.
            parse(json!({"apiKey": "hunter2"})),
        ]);
    }

    #[test]
    fn specs_are_answered_from_the_sentinel() {
        let declared = json!({
            "apiKey": "hunter2",
            "_typescript": {
                "spec": {
                    "configSchema": {
                        "type": "object",
                        "properties": {"apiKey": {"type": "string", "secret": true}},
                    },
                    "resourceConfigSchema": {
                        "type": "object",
                        "properties": {"window": {"type": "string"}},
                    },
                },
            },
        });
        let responses = serde_json::to_value([
            spec_response(declared.to_string().as_bytes()),
            // A sentinel which declares nothing has the connector's defaults.
            spec_response(br#"{"_typescript": {}}"#),
            // An invalid configuration, which Validate reports, has the
            // response of images which predate ProjectConfig.
            spec_response(br#"{"_typescript": {"files": []}}"#),
        ])
        .unwrap();

        insta::assert_snapshot!(serde_json::to_string_pretty(&responses).unwrap());
    }

    #[test]
    fn generated_sources() {
        let source = flow::CollectionSpec {
            name: "acmeCo/source".to_string(),
            ..Default::default()
        };
        let derived = flow::CollectionSpec {
            name: "acmeCo/orders".to_string(),
            ..Default::default()
        };
        let transforms = [("fromOrders", &source), ("from-refunds", &source)];

        insta::assert_snapshot!("main", codegen::main_ts(&transforms, "../orders/mod.ts"));
        insta::assert_snapshot!("starter", codegen::starter_ts(&derived, &transforms));

        // Types of documents and of the declared spec.
        let source = flow::CollectionSpec {
            name: "acmeCo/source".to_string(),
            write_schema_json: json!({
                "type": "object",
                "properties": {"id": {"type": "string"}},
                "required": ["id"],
            })
            .to_string()
            .into(),
            ..Default::default()
        };
        let derived = flow::CollectionSpec {
            name: "acmeCo/orders".to_string(),
            write_schema_json: json!({
                "type": "object",
                "properties": {"id": {"type": "string"}, "limit": {"type": "integer"}},
                "required": ["id", "limit"],
            })
            .to_string()
            .into(),
            ..Default::default()
        };
        let spec = resolve_spec(
            serde_json::from_value(json!({
                "configSchema": {
                    "type": "object",
                    "properties": {
                        "apiKey": {"type": "string", "secret": true},
                        "limit": {"type": "integer", "default": 3},
                    },
                    "required": ["apiKey"],
                },
            }))
            .unwrap(),
        );
        insta::assert_snapshot!(
            "types",
            codegen::types_ts(&derived, &[("fromOrders", &source)], &spec).unwrap()
        );
    }

    // Tests below run Deno, and are skipped where it's not installed (as in CI).
    // Those of locks also fetch a package from JSR.
    fn has_deno() -> bool {
        let found = std::process::Command::new("deno")
            .arg("--version")
            .output()
            .is_ok();
        if !found {
            eprintln!("skipping test because `deno` isn't installed");
        }
        found
    }

    const MODULE: &str = r#"
import { IDerivation, Document, EndpointConfig, Open, Opened, Read, SourceFromOrders, Validate, Validated } from 'flow/acmeCo/orders.ts';
import { limitOf } from './helpers.ts';

export class Derivation extends IDerivation {
    constructor(readonly config: EndpointConfig) {
        super();
    }
    // deno-lint-ignore require-await
    static override async open(open: Open): Promise<[Derivation, Opened]> {
        return [new Derivation(open.collection.derivation.config), {}];
    }
    static override async validate(validate: Validate, validated: Validated): Promise<void> {
        if (limitOf(validate.config) > 100) {
            throw new Error("limit is too large");
        }
        if (validate.transforms[0].collection.name != "acmeCo/source") {
            throw new Error("transform isn't linked to its source");
        }
        await super.validate(validate, validated);
    }
    fromOrders(read: Read<SourceFromOrders>): Document[] {
        return [{ id: read.doc.id, limit: limitOf(this.config) }];
    }
}
"#;

    const HELPERS: &str = r#"
import { EndpointConfig } from 'flow/acmeCo/orders.ts';

export function limitOf(config: EndpointConfig): number {
    return config.limit ?? 3;
}
"#;

    fn validate_request(
        files: serde_json::Value,
        user: serde_json::Value,
    ) -> derive::request::Validate {
        let collection = |name: &str, schema: serde_json::Value| {
            json!({
                "name": name,
                "writeSchema": schema,
                "key": ["/id"],
                "uuidPtr": "/_meta/uuid",
            })
        };
        let mut config = user;
        config[typescript_connector::SENTINEL] = json!({
            "files": files,
            "spec": {
                "configSchema": {
                    "type": "object",
                    "properties": {
                        "apiKey": {"type": "string", "secret": true},
                        "limit": {"type": "integer", "default": 3},
                    },
                    "required": ["apiKey"],
                },
            },
        });
        // Parse from text, as raw JSON fields don't deserialize from a Value.
        serde_json::from_str(
            &json!({
                "connectorType": "TYPESCRIPT",
                "config": config,
                "collection": collection("acmeCo/orders", json!({
                    "type": "object",
                    "properties": {"id": {"type": "string"}, "limit": {"type": "integer"}},
                    "required": ["id", "limit"],
                })),
                "transforms": [{
                    "name": "fromOrders",
                    "collection": collection("acmeCo/source", json!({
                        "type": "object",
                        "properties": {"id": {"type": "string"}},
                        "required": ["id"],
                    })),
                    "lambdaConfig": {"readOnly": true},
                }],
                "projectRoot": "file:///project",
            })
            .to_string(),
        )
        .unwrap()
    }

    fn project(module: &str) -> serde_json::Value {
        json!({
            "deno.json": typescript_connector::starter_manifest(),
            "orders/mod.ts": module,
            "orders/helpers.ts": HELPERS,
        })
    }

    #[test]
    fn missing_files_are_given_starters() {
        // A missing lock has no starter.
        let request = validate_request(
            json!({"deno.json": null, "deno.lock": null, "orders/mod.ts": null, "orders/helpers.ts": null}),
            json!({"apiKey": "k"}),
        );
        let validated = validate_derivation(request).unwrap();

        insta::assert_debug_snapshot!(validated.generated_files.keys().collect::<Vec<_>>());

        if !has_deno() {
            return;
        }
        // The starters are a working derivation.
        let files: serde_json::Map<String, serde_json::Value> = validated
            .generated_files
            .into_iter()
            .map(|(url, content)| {
                let path = url.strip_prefix("file:///project/").unwrap().to_string();
                (path, json!(content))
            })
            .collect();
        let validated = validate_derivation(validate_request(
            serde_json::Value::Object(files),
            json!({"apiKey": "k"}),
        ))
        .unwrap();
        assert_eq!(validated.transforms.len(), 1);
    }

    #[test]
    fn validate_checks_types_and_runs_the_derivation() {
        if !has_deno() {
            return;
        }
        let request = |user: serde_json::Value| validate_request(project(MODULE), user);

        let validated = validate_derivation(request(json!({"apiKey": "hunter2"}))).unwrap();
        assert_eq!(validated.transforms.len(), 1);
        assert!(validated.transforms[0].read_only);

        // The derivation's own error is logged to its inherited stderr.
        let err =
            validate_derivation(request(json!({"apiKey": "hunter2", "limit": 500}))).unwrap_err();
        assert!(
            err.downcast_ref::<typescript_connector::Exited>().is_some(),
            "{err:#}"
        );

        // A type error is reported at its path within the project.
        let err = validate_derivation(validate_request(
            project(&MODULE.replace("limitOf(this.config)", "\"not a number\"")),
            json!({"apiKey": "hunter2"}),
        ))
        .unwrap_err();
        assert!(format!("{err:#}").contains("orders/mod.ts"), "{err:#}");
    }

    #[test]
    fn locks_are_used_as_listed() {
        if !has_deno() {
            return;
        }
        let lock_name = typescript_connector::LOCK;
        let lock_url = format!("file:///project/{lock_name}");
        let mut files = project(MODULE);
        files["orders/helpers.ts"] = json!(HELPERS.replace(
            "export function",
            "import { assert } from 'jsr:@std/assert@1.0.10';\nassert(true);\nexport function",
        ));
        let request = |lock: Option<&str>| {
            let mut files = files.clone();
            if let Some(lock) = lock {
                files[lock_name] = json!(lock);
            }
            validate_request(files, json!({"apiKey": "k"}))
        };

        // A project which doesn't list a lock resolves its imports,
        // and no lock is generated.
        let validated = validate_derivation(request(None)).unwrap();
        assert!(!validated.generated_files.contains_key(&lock_url));

        // A listed lock which doesn't pin every import fails validation.
        const STALE: &str = r#"{"version": "5"}"#;
        let err = validate_derivation(request(Some(STALE))).unwrap_err();
        assert!(
            format!("{err:#}").contains(
                "deno.lock is out of date with its imports: run `deno install --entrypoint orders/mod.ts`"
            ),
            "{err:#}"
        );

        // In the user's own project, with its generated files, the command
        // creates a lock or updates a stale one. Validate then uses it as-is.
        for existing in [None, Some(STALE)] {
            let dir = tempfile::TempDir::new().unwrap();
            let user_files = files
                .as_object()
                .unwrap()
                .iter()
                .map(|(path, content)| (path.clone(), content.as_str().unwrap().to_string()));
            let generated = validated.generated_files.iter().map(|(url, content)| {
                let path = url.strip_prefix("file:///project/").unwrap();
                (path.to_string(), content.clone())
            });
            for (path, content) in user_files
                .chain(generated)
                .chain(existing.map(|lock| (lock_name.to_string(), lock.to_string())))
            {
                let path = dir.path().join(path);
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, content).unwrap();
            }
            let output = std::process::Command::new("deno")
                .current_dir(dir.path())
                .args(["install", "--entrypoint", "orders/mod.ts"])
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");

            let lock = std::fs::read_to_string(dir.path().join(lock_name)).unwrap();
            assert!(lock.contains("jsr:@std/assert@1.0.10"), "{lock}");

            let validated = validate_derivation(request(Some(&lock))).unwrap();
            assert!(!validated.generated_files.contains_key(&lock_url));
        }
    }
}

// Permissions of every `deno run` of the module, so that it loads alike
// whether validating or running.
const DENO_PERMISSIONS: &[&str] = &["--allow-net=api.openai.com"];
// Protocol types of derivations, beside the platform's `estuary.ts`.
const DERIVE_PATH: &str = "flow_generated/typescript/derive.ts";
const DERIVE_TS: &str = include_str!("derive.ts");
