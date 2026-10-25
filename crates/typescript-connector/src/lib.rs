//! Shared machinery of connectors which run user-authored TypeScript projects
//! under Deno: derive-typescript, and (in time) capture-typescript and
//! materialize-typescript.

mod config;
pub mod ts_types;

pub use config::{
    LOCK, MANIFEST, ModuleConfig, Project, ProjectConfig, RESERVED, SENTINEL, entry,
    starter_manifest,
};
