//! Built configurations of a TypeScript connector, and the layout of its project.
//!
//! Validation builds a TypeScript task into one of two configuration shapes.
//! A `ProjectConfig` is the user's `config` plus the `SENTINEL` property,
//! which holds the task's `Project`. A `ModuleConfig` is the frozen shape of
//! a derivation having a legacy `module`, which the derivation connector
//! serves as it did before `ProjectConfig`.

use models::custom_connector::Spec;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Property of a `ProjectConfig` which holds its `Project`.
pub const SENTINEL: &str = "_typescript";

/// Manifest of a project, at its root.
pub const MANIFEST: &str = "deno.json";

/// Lock of a project's dependencies, at its root. It's the user's to list in
/// `files`, and a project which doesn't resolves its imports anew as it runs.
/// A listed lock which doesn't exist yet has no starter: the user creates it
/// with `deno install`.
pub const LOCK: &str = "deno.lock";

/// Directories reserved within a project. Generated files are written under
/// `flow_generated/`.
pub const RESERVED: &[&str] = &["flow_generated"];

/// Entry file of a task, within its directory `dir`.
pub fn entry(dir: &str) -> String {
    format!("{dir}/mod.ts")
}

/// Starter manifest of a project. It maps `flow/` to the generated types,
/// and resolves packages under a one-day cooldown. The user owns it once
/// their `files` list it.
pub fn starter_manifest() -> String {
    include_str!("deno.json").to_string()
}

/// Built configuration of a task's project.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct ProjectConfig {
    #[serde(rename = "_typescript")]
    pub project: Project,
    /// The user's own configuration, which the connector hands to user code.
    #[serde(flatten)]
    pub config: BTreeMap<String, serde_json::Value>,
}

/// Project of a task: its files, and its declared spec.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Project {
    /// Contents of the task's files, keyed on their path relative to the
    /// specification. A listed file which couldn't be fetched is `None`.
    #[serde(default)]
    pub files: BTreeMap<String, Option<String>>,
    /// Specification declared by the task's model.
    #[serde(default)]
    pub spec: Spec,
}

/// Built configuration of a derivation having a legacy `module`.
/// Its shape is frozen: it's that of models which predate `files`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ModuleConfig {
    /// Content of the derivation's module.
    pub module: String,
}

impl Project {
    /// Listed files which failed to load (as they don't exist yet).
    pub fn missing(&self) -> Vec<&str> {
        self.files
            .iter()
            .filter(|(_, content)| content.is_none())
            .map(|(path, _)| path.as_str())
            .collect()
    }

    /// Does the project list a lock which exists?
    pub fn has_lock(&self) -> bool {
        matches!(self.files.get(LOCK), Some(Some(_)))
    }
}

#[cfg(test)]
mod test {
    use super::{ModuleConfig, ProjectConfig};

    #[test]
    fn configurations_are_parsed() {
        let current = br#"{
            "apiKey": "hunter2",
            "module": "a user property",
            "_typescript": {
                "files": {"deno.json": "{}", "orders/mod.ts": "export class Derivation {}", "orders/missing.ts": null, "deno.lock": null},
                "spec": {"configSchema": {"type": "object"}}
            }
        }"#;
        let current: ProjectConfig = serde_json::from_slice(current).unwrap();

        let project = |config: &[u8]| {
            serde_json::from_slice::<ProjectConfig>(config).map_err(|err| err.to_string())
        };
        let module = |config: &[u8]| {
            serde_json::from_slice::<ModuleConfig>(config).map_err(|err| err.to_string())
        };

        insta::assert_debug_snapshot!((
            current.project.missing(),
            current.project.has_lock(),
            serde_json::to_string(&current).unwrap(),
            &current,
            // A master-era shape.
            module(br#"{"module": "MODULE"}"#),
            // Errors.
            module(br#"{"module": "MODULE", "other": true}"#),
            project(br#"{"_typescript": {"files": {}, "spec": {"unknown": true}}}"#),
            project(br#"{"apiKey": "hunter2"}"#),
        ));
    }
}
