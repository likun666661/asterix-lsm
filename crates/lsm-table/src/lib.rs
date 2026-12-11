//! Structured tweets and SQL access backed by partitioned LSM trees.

mod datafusion_provider;
mod dataset;
mod query;
mod record;
mod repair;
pub mod schemaless_sql;

pub use datafusion_provider::{
    AsterixFullScanExec, AsterixRangeFilterScanExec, AsterixSecondaryIndexExec,
    AsterixTableProvider,
};
pub use dataset::{Dataset, DatasetConfig, DatasetMetrics, MaintenanceStrategy, RepairMode};
pub use query::{Bounds, Navigation, QueryStats, ValidationMode};
pub use record::Tweet;
pub use repair::RepairStats;

pub use schemaless_sql::{
    CodegenMode, JitConfig, JitFusionRule, JsonPathPushdownRule, LiveSchemalessTableProvider,
    SchemalessScanExec, SchemalessTableProvider, create_schemaless_jit_session,
    create_schemaless_session, create_schemaless_session_with_dictionary,
    create_unoptimized_schemaless_session, register_schemaless_udfs,
};
