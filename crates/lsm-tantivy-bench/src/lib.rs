mod queries;
mod tantivy_index;

pub use queries::{
    Aggregate, QUERIES, Query, Reference, lsm_aggregate, lsm_reference, sql_aggregate, sql_context,
    sql_reference,
};
pub use tantivy_index::{BlueskyTokenizer, TantivyIndex};

use lsm_engine::{DictLayout, InvertedIndexConfig, PostingPolicy};
use lsm_jsonbench::bluesky_inverted_config;

pub fn inverted_config(layout: DictLayout) -> InvertedIndexConfig {
    InvertedIndexConfig {
        layout,
        policy: PostingPolicy::Hybrid3Tier,
        roaring_threshold: 2048,
        ..bluesky_inverted_config()
    }
}
