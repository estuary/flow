//! Shared machinery of connectors which run user-authored Python projects:
//! derive-python, and (in time) capture-python and materialize-python.

mod config;
pub mod pydantic;

pub use config::{
    CDK_DEPENDENCY, LOCK, MANIFEST, ModuleConfig, Project, ProjectConfig, RESERVED, SENTINEL,
    entry, starter_manifest,
};
