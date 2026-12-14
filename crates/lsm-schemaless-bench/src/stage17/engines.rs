use std::{path::Path, sync::Arc, time::Instant};

use datafusion::{
    physical_plan::{ExecutionPlan, displayable},
    prelude::SessionContext,
};
use lsm_engine::schemaless::{
    Encoding, PersistentFilterKind, Table, ValueEncoding, VariantTag, filter_sidecar_path,
    inverted_sidecar_path,
};
use lsm_table::{
    CodegenMode, JitConfig, SchemalessTableProvider, create_schemaless_jit_session,
    create_schemaless_session,
};
use serde_json::json;
use tantivy::{
    Searcher,
    collector::Count,
    query::{AllQuery, Query as Search},
};
use tokio::runtime::Runtime;

use super::{compute::Compute, workload::Matrix};
use crate::{
    Result, cache,
    query::Answer,
    stage8::execute_sql,
    stage11::{
        engines,
        tantivy::{self as text, TextIndex},
        workload::{Corpus, Field},
    },
    stage16::e2e::plan,
    stage612::disk_bytes,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Engine {
    Legacy,
    Jit,
    Tantivy,
}

impl Engine {
    pub fn name(self) -> &'static str {
        match self {
            Self::Legacy => "ASTRSC05-Legacy-SQL",
            Self::Jit => "ASTRSC06-TPDE-JIT-SQL",
            Self::Tantivy => "Tantivy-0.27.0-MultiSeg",
        }
    }

    pub fn build(
        self,
        run: &Path,
        path: &Path,
        matrix: &Matrix,
        leaf_rows: usize,
        csv: &mut csv::Writer<std::fs::File>,
    ) -> Result<()> {
        let Matrix { corpus, rows, .. } = *matrix;
        let start = Instant::now();
        match self {
            Self::Legacy => engines::build_amax(run, path, corpus, rows, leaf_rows)?,
            Self::Jit => {
                let mut options = engines::options(corpus, leaf_rows);
                options.value_encoding = ValueEncoding::FastLanes;
                engines::build_amax_with_options(run, path, corpus, rows, options)?;
            }
            Self::Tantivy => {
                let index = TextIndex::create_with_raw_text(path, corpus, corpus == Corpus::Bgl)?;
                if text::build_index(run, index, rows, false)? < 2 {
                    return Err("expected multiple Tantivy segments".into());
                }
            }
        }
        let seconds = start.elapsed().as_secs_f64();
        let mb = |p: &Path| -> Result<f64> { Ok(disk_bytes(p)? as f64 / 1e6) };
        let base = mb(path)?;
        let (amax, inv, flt) = if self == Self::Tantivy {
            (0., 0., 0.)
        } else {
            (
                base,
                mb(&inverted_sidecar_path(path))?,
                mb(&filter_sidecar_path(path))?,
            )
        };
        let name = self.name().trim_end_matches("-SQL");
        csv.serialize((
            corpus.name(),
            rows,
            name,
            amax,
            inv,
            flt,
            base + inv + flt,
            seconds,
            rows as f64 / seconds,
        ))?;
        Ok(())
    }

    pub fn open(
        self,
        path: &Path,
        matrix: &Matrix,
        threads: usize,
        warm: bool,
        rt: &Runtime,
    ) -> Result<Reader> {
        if self == Self::Tantivy {
            let index = TextIndex::open(path, matrix.corpus, threads)?;
            return Ok(Reader::Text(
                index.reader()?.searcher(),
                matrix.searches(&index),
                matrix.corpus,
            ));
        }
        let table = Table::open(path, warm.then(cache))?;
        let point = Field::Point.steps(matrix.corpus);
        if !table.leaf_filters().is_some_and(|f| {
            f.specs().any(|s| {
                s.kind == PersistentFilterKind::BlockedBloom
                    && s.path == point
                    && s.value_type == VariantTag::Str
            })
        }) {
            return Err("missing point BlockedBloom sidecar".into());
        }
        let jit = self == Self::Jit;
        let session = if jit {
            audit_codecs(&table, matrix)?;
            create_schemaless_jit_session(
                threads,
                true,
                JitConfig {
                    mode: CodegenMode::NeonSimd,
                    ..Default::default()
                },
            )
            .0
        } else {
            create_schemaless_session(threads, true)
        };
        session.register_table(
            "events",
            Arc::new(SchemalessTableProvider::new(Arc::new(table))),
        )?;
        let mut plans = vec![];
        for (i, q) in matrix.queries.iter().enumerate() {
            let p = rt.block_on(plan(&session, &q.sql, threads))?;
            let explain = displayable(p.as_ref()).indent(false).to_string();
            let required: &[&str] = match i {
                0 => &["StrEq", "leaf_filters=true"],
                1 => &["TextMatch", "inverted_index=true"],
                2 => &["StrPrefix"],
                _ if jit => &["JitFusedFilterAggExec"],
                _ => &[],
            };
            if explain.contains("materialize_doc=true")
                || required.iter().any(|s| !explain.contains(s))
            {
                return Err(
                    format!("{} {} expected {required:?}:\n{explain}", self.name(), q.id).into(),
                );
            }
            plans.push(p);
        }
        Ok(Reader::Sql(session, plans, matrix.corpus))
    }
}

// The encoder chooses DICT_FSST12 per leaf (<=55% distinct), otherwise
// FSST12 with German prefixes. Don't force a dictionary on unique messages.
fn audit_codecs(table: &Table, matrix: &Matrix) -> Result<()> {
    for (field, point_lookup) in [(Field::Point, true), (matrix.prefix_field, false)] {
        let path = field.steps(matrix.corpus);
        let mut dict = 0;
        for (i, leaf) in table.leaves().iter().enumerate() {
            if point_lookup && !table.may_contain_str_leaf(i, &path, &matrix.point) {
                continue;
            }
            for (kind, id) in leaf.zero.schema.variants(&path) {
                if kind == VariantTag::Str && leaf.zero.columns[id].present_count > 0 {
                    match leaf.zero.columns[id].encoding {
                        Encoding::DictFsst12 => dict += 1,
                        Encoding::Fsst12Strings => (),
                        other => return Err(format!("unexpected string encoding {other:?}").into()),
                    }
                }
            }
        }
        if dict == 0 {
            return Err(format!("no DICT_FSST12 leaf for {field:?}").into());
        }
    }
    Ok(())
}

pub(super) enum Reader {
    Sql(SessionContext, Vec<Arc<dyn ExecutionPlan>>, Corpus),
    Text(Searcher, [Box<dyn Search>; 3], Corpus),
}

impl Reader {
    pub fn execute(&self, rt: &Runtime, i: usize) -> Result<Answer> {
        match self {
            Self::Sql(session, plans, corpus) => {
                // Stage 8 calls reset_plan_states and creates a fresh task context
                // on EVERY invocation, including overlapping client requests.
                let (answer, stats, _) = rt.block_on(execute_sql(session, &plans[i]))?;
                if i == 0 && *corpus == Corpus::Bluesky && stats.filter_pruned_leaves == 0 {
                    return Err("Bluesky point lookup did not prune any leaves via .flt".into());
                }
                if i == 1 && stats.inv_bytes_read == 0 {
                    return Err("rare-token scan did not read the inverted index".into());
                }
                Ok(answer)
            }
            Self::Text(searcher, plans, corpus) => {
                if let Some(query) = plans.get(i) {
                    Ok(vec![vec![json!(searcher.search(query.as_ref(), &Count)?)]])
                } else {
                    let query = Compute {
                        corpus: *corpus,
                        rollup: i == 3,
                    };
                    Ok(query.answer(searcher.search(&AllQuery, &query)?))
                }
            }
        }
    }
}
