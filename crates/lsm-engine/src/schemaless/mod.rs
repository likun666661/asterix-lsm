//! Immutable, schema-on-flush AMAX components for JSON documents on Unix.
//!
//! Publish a completed table into the caller's manifest only after its writer
//! returns. Compaction retains tombstones so older components cannot resurrect
//! deleted keys. Each opened table has an independent cache namespace.

mod assemble;
mod codec;
mod format;
mod json;
mod merge;
mod overflow;
mod schema;
mod shred;
mod wire;

pub use assemble::{Projection, ScalarProjection};
pub use codec::Encoding;
pub use format::{
    ColumnMeta, Leaf, MAX_LEAF_ROWS, MutableBitmap, PageZero, RowMeta, Table, TableWriter,
};
pub use json::JsonValue;
pub use merge::{compact, compact_reassemble};
pub use schema::{
    ColumnId, ColumnMapping, ColumnPath, DEFAULT_MAX_DYNAMIC_PATHS, NodeId, PathStep, SchemaNode,
    SchemaTree, VariantTag, merge_schemas,
};
pub use shred::{Cell, Column, Document};

#[cfg(test)]
mod tests;
