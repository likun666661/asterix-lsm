//! Immutable, schema-on-flush AMAX components for JSON documents on Unix.
//!
//! Publish a completed table into the caller's manifest only after its writer
//! returns. Compaction retains tombstones so older components cannot resurrect
//! deleted keys. Each opened table has an independent cache namespace.

mod assemble;
pub mod blob;
mod codec;
mod distinct;
mod execute;
mod format;
pub mod index;
pub mod inverted;
mod json;
mod leaf_filters;
pub use leaf_filters::{LeafFilterKind, TableLeafFilters};
pub(crate) mod key_seq;
mod merge;
mod mow;
mod overflow;
mod parallel;
mod projection;
mod reconcile;
mod schema;
pub(crate) mod shared;
mod shred;
mod snapshot;
mod typed;
mod wire;

pub use mow::{
    LeafMask, MowRunLayout, TableBitmap, load_mow_bitmaps_from_bytes, serialize_mow_bitmaps,
};
pub use projection::{PageZeroTypeSummary, TypedPath, TypedProjection};
pub use typed::{CellRef, DictBytes, FlatBytes, TypedColumn, TypedValues};

pub use assemble::{Projection, ScalarProjection};
pub use blob::{BlobStore, LocalFsBlobStore, NvmeCachePolicy, NvmeCacheStats, NvmeColumnCache};
pub use codec::{Encoding, LevelEncoding, ValueEncoding};
pub use distinct::ExactStringSet;
pub use format::{
    CloudReadOptions, CoalesceMode, ColumnMeta, DEFAULT_MAX_LEAF_ROWS, Leaf, LookupHit,
    MAX_LEAF_ROWS_LIMIT, MutableBitmap, PackingOptions, PageZero, RowMeta, SharedBucketMeta, Table,
    TableOptions, TableWriter, extract_meta_bundle,
};
pub use inverted::{
    LeafHits, SchemalessInvertedIndex, inverted_sidecar_path, split_hits_by_leaf,
    tokenize_ascii_alnum, tokenize_json_path,
};
pub use json::{JsonTextOperations, JsonValue, json_text_operations};
pub use key_seq::RESTART_INTERVAL;
pub use leaf_filters::{
    ElasticFilterBundle, ElasticLeafFilterController, LeafFilterInputs, LeafFilterProbeStats,
    LeafFilterSpec, PersistentFilterKind, SlicedLeafBloom, TableFilterBundle,
    build_filter_bundle_for_table, filter_sidecar_path, monkey_flt_bits_for_leaves,
    monkey_flt_bits_for_stack,
};
pub use merge::{compact, compact_reassemble, compact_with_options, compact_with_policy};
pub use reconcile::{
    ComponentStack, LiveLeafRows, LiveSelections, MemComponent, ReconcileMode, ReconcileStats,
    retain_ordinals,
};
pub use schema::{
    ColumnId, ColumnMapping, ColumnPath, DEFAULT_MAX_DYNAMIC_PATHS, NodeId, PathPolicy, PathStep,
    SchemaNode, SchemaTree, VariantTag, merge_schemas,
};
pub use shared::SHARED_BUCKETS;
pub use shred::{Cell, Column, Document};
pub use snapshot::{
    ComponentSnapshot, LiveComponentStack, SchemalessCompactionPolicy, SnapshotMode, SnapshotStore,
    SnapshotStoreStats,
};

#[cfg(test)]
mod inverted_tests;
#[cfg(test)]
mod leaf_filter_tests;
#[cfg(test)]
mod tests;

const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Table>();
    assert_send_sync::<Leaf>();
    assert_send_sync::<ComponentStack<'static>>();
};
