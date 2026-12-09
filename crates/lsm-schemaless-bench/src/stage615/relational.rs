use std::path::Path;
use std::time::Instant;

use serde::Serialize;

use crate::{
    Result, elapsed,
    query::THRESHOLD,
    stage614::{Corpus, answer, context, explain, runtime},
};

use super::{CLIENTS, RELATIONAL};

pub(crate) const COLLECTIONS: [(&str, &str, i64); 15] = [
    ("app.bsky.actor.profile", "profile", 4),
    ("app.bsky.feed.generator", "social", 2),
    ("app.bsky.feed.like", "engagement", 1),
    ("app.bsky.feed.post", "social", 5),
    ("app.bsky.feed.postgate", "moderation", 3),
    ("app.bsky.feed.repost", "engagement", 2),
    ("app.bsky.feed.threadgate", "moderation", 3),
    ("app.bsky.graph.block", "moderation", 4),
    ("app.bsky.graph.follow", "social", 2),
    ("app.bsky.graph.list", "social", 3),
    ("app.bsky.graph.listblock", "moderation", 4),
    ("app.bsky.graph.listitem", "social", 1),
    ("app.bsky.graph.starterpack", "social", 3),
    ("app.bsky.labeler.service", "other", 1),
    ("app.bsky.notification.declaration", "other", 1),
];
const SEVERITY: &str = "
    ('INFO', 1, 'routine'), ('WARNING', 2, 'routine'), ('ERROR', 3, 'high'),
    ('SEVERE', 4, 'high'), ('FATAL', 5, 'critical'), ('FAILURE', 6, 'critical')";

#[derive(Clone, Copy)]
pub(crate) enum Layout {
    Amax,
    DuckStruct,
    DuckJson,
}

impl Layout {
    fn field(self, path: &str, numeric: bool) -> String {
        match self {
            Self::Amax => format!(
                "{}(_doc, '$.{path}')",
                if numeric {
                    "json_get_i64"
                } else {
                    "json_get_str"
                }
            ),
            Self::DuckStruct => path
                .split('.')
                .map(|part| format!("\"{part}\""))
                .collect::<Vec<_>>()
                .join("."),
            Self::DuckJson => {
                let value = format!("json_extract_string(doc, '$.{path}')");
                if numeric {
                    format!("CAST({value} AS BIGINT)")
                } else {
                    value
                }
            }
        }
    }

    pub(crate) fn queries(self) -> [String; 4] {
        let collection = self.field("commit.collection", false);
        let time = self.field("time_us", true);
        let did = self.field("did", false);
        let ip = self.field("clientip", false);
        let size = self.field("size", true);
        let level = self.field("level", false);
        let node = self.field("node", false);
        let component = self.field("component", false);
        let pk = if matches!(self, Self::Amax) {
            "_pk"
        } else {
            "pk"
        };
        let collections = COLLECTIONS
            .map(|(name, category, weight)| format!("('{name}', '{category}', BIGINT '{weight}')"))
            .join(", ");
        [
            format!("WITH collections_dim(collection, category, weight) AS (VALUES {collections}),
                projected AS (SELECT {collection} AS collection FROM events WHERE {time} >= {THRESHOLD})
                SELECT category, COUNT(*) AS events_count, SUM(weight) AS total_weight
                FROM projected JOIN collections_dim USING (collection)
                GROUP BY category ORDER BY total_weight DESC, category ASC"),
            format!("WITH projected AS (SELECT {collection} AS collection, {time} AS time_us, {did} AS did, {pk} FROM events),
                ranked AS (SELECT collection, time_us, did, ROW_NUMBER() OVER (PARTITION BY collection ORDER BY time_us DESC NULLS LAST, {pk} ASC) AS rn FROM projected)
                SELECT collection, rn, time_us, did FROM ranked WHERE rn <= 3 ORDER BY collection ASC NULLS LAST, rn"),
            format!("SELECT {ip} AS clientip, COUNT(*) AS reqs, SUM({size}) AS total_bytes
                FROM events GROUP BY 1 HAVING SUM({size}) > 10000000
                ORDER BY total_bytes DESC, clientip ASC LIMIT 20"),
            format!("WITH severity_dim(level, severity_rank, alert_tier) AS (VALUES {SEVERITY}),
                projected AS (SELECT {level} AS level, {node} AS node, {component} AS component FROM events)
                SELECT alert_tier, component, COUNT(*) AS cnt, COUNT(DISTINCT node) AS distinct_nodes
                FROM projected JOIN severity_dim USING (level) WHERE severity_rank >= 3
                GROUP BY alert_tier, component HAVING COUNT(*) >= 100
                ORDER BY cnt DESC, component ASC, alert_tier ASC"),
        ]
    }

    pub(crate) fn sq8(self) -> String {
        let collection = self.field("commit.collection", false);
        let time = self.field("time_us", true);
        let did = self.field("did", false);
        format!("SELECT {did} AS did, count(*) AS cnt FROM events WHERE {time} >= {THRESHOLD}
            AND {collection} = 'app.bsky.feed.post' GROUP BY 1 ORDER BY 2 DESC, 1 ASC NULLS LAST LIMIT 10")
    }
}

#[derive(Serialize)]
struct Sample<'a> {
    corpus: &'a str,
    engine: &'a str,
    query: &'a str,
    threads: usize,
    pair: usize,
    cache: &'a str,
    elapsed_ms: f64,
    exact_result_json: &'a str,
}

pub(super) fn run(corpora: &[Corpus], run: &Path) -> Result<()> {
    let mut output = csv::Writer::from_path(run.join(RELATIONAL))?;
    let mut manifest = serde_json::Map::new();
    for (index, sql) in Layout::Amax.queries().iter().enumerate() {
        let id = format!("RQ{}", index + 1);
        let corpus = &corpora[index.saturating_sub(1)];
        let mut expected = None;
        for threads in CLIENTS {
            let rt = runtime(threads)?;
            let (session, table) = context(corpus, threads, true, true)?;
            if threads == 8 {
                let plan = rt.block_on(explain(&session, sql))?;
                let operator = [
                    "HashJoinExec",
                    "WindowAggExec",
                    "AggregateExec",
                    "HashJoinExec",
                ][index];
                assert!(
                    plan.contains(operator) && plan.contains("materialize_doc=false"),
                    "{id}: {plan}"
                );
                std::fs::write(run.join(format!("{id}.plan")), plan)?;
            }
            for pair in 1..=3 {
                table.clear_cache();
                for cache in ["cold", "warm"] {
                    let start = Instant::now();
                    let result = rt.block_on(answer(&session, sql))?;
                    let elapsed_ms = elapsed(start);
                    assert!(!result.is_empty(), "{id}");
                    let exact = expected.get_or_insert_with(|| result.clone());
                    assert_eq!(exact, &result, "{id} {threads}T pair {pair} {cache}");
                    output.serialize(Sample {
                        corpus: corpus.name,
                        engine: "ASTRSC05-15K + DataFusion 56.0",
                        query: &id,
                        threads,
                        pair,
                        cache,
                        elapsed_ms,
                        exact_result_json: &serde_json::to_string(&result)?,
                    })?;
                }
            }
        }
        manifest.insert(
            id.clone(),
            serde_json::json!({
                "corpus": corpus.name,
                "Struct": Layout::DuckStruct.queries()[index],
                "JSON": Layout::DuckJson.queries()[index],
                "answer": expected.unwrap(),
            }),
        );
        output.flush()?;
        println!("{id}: relational DataFusion samples verified");
    }
    manifest.insert(
        "SQ8".into(),
        serde_json::json!({
            "corpus": "bluesky",
            "Struct": Layout::DuckStruct.sq8(),
            "JSON": Layout::DuckJson.sq8(),
            "answer": corpora[0].answers["SQ8"],
        }),
    );
    std::fs::write(
        run.join("duckdb-queries.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    Ok(())
}
