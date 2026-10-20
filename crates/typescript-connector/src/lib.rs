//! Shared machinery of connectors which run user-authored TypeScript projects
//! under Deno: derive-typescript, and (in time) capture-typescript and
//! materialize-typescript.

mod config;
mod config_types;
#[cfg(feature = "staged")]
mod staged;
pub mod ts_types;

pub use config::{
    LOCK, MANIFEST, ModuleConfig, Project, ProjectConfig, RESERVED, SENTINEL, entry,
    starter_manifest,
};
pub use config_types::config_types_ts;
#[cfg(feature = "staged")]
pub use staged::{DENO_MISSING, ENTRY, Exited, GENERATED_PREFIX, Staged};

/// Path of the platform's protocol types within every project, beside its
/// generated types. A connector's own protocol messages import them.
pub const ESTUARY_PATH: &str = "flow_generated/typescript/estuary.ts";
pub const ESTUARY_TS: &str = include_str!("estuary.ts");

/// Protocol version of a connector's Spec responses.
pub const PROTOCOL: u32 = 3032023;
