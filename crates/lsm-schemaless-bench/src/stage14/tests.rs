use std::collections::HashSet;
use std::fs::File;
use std::io::{BufWriter, Write};

use serde_json::json;

use super::{Corpus, Outputs, Profile, Scratch, endurance, filters, parse, workload};
use crate::Result;
use crate::stage11::engines;
use crate::stage11::workload::{Anchors, InputRow, Kind, line};
use crate::stage614::runtime;

fn anchors() -> Anchors {
    Anchors {
        hit: "did:plc:0".into(),
        rare: "rare".into(),
        low: 1_000,
        audit: None,
    }
}

#[test]
fn cli_requires_two_paths_and_defaults_to_full() -> Result<()> {
    let full = ["source".into(), "work".into()];
    assert!(!parse(&full)?.2.quick);
    let quick = ["source".into(), "--quick".into(), "work".into()];
    assert!(parse(&quick)?.2.quick);
    let invalid = ["source".into(), "--unrecognized".into(), "work".into()];
    assert!(parse(&invalid).is_err());
    Ok(())
}

#[test]
fn matrix_preserves_five_distinct_archetypes_and_the_point_pair() {
    for (corpus, prefix) in Corpus::ALL.into_iter().zip(["B", "H", "L"]) {
        let queries = workload::queries(corpus, &anchors());
        assert_eq!(queries.len(), 5);
        for (i, query) in queries.iter().enumerate() {
            assert_eq!(query.id, format!("{prefix}{}", i + 1));
        }
        assert_eq!(queries[0].statements.len(), 2);
        assert!(queries[1].statements[0].filter.is_some());
        assert!(queries[1].statements[0].terms.is_empty());
        assert!(!queries[2].statements[0].terms.is_empty());
        assert!(queries[3].statements[0].group.is_some());
        assert!(queries[4].statements[0].group.is_some());
        assert!(queries[4].statements[0].terms.is_empty());
    }
}

#[test]
fn repeated_zipf_updates_preserve_oracle_parity_across_all_engines() -> Result<()> {
    let root = Scratch::new(&std::env::temp_dir())?;
    let corpus = Corpus::Bluesky;
    let profile = Profile::new(true);
    let mut input = BufWriter::new(File::create(root.0.join(corpus.ndjson()))?);
    for i in 0..profile.rows(corpus) {
        line(
            &mut input,
            &InputRow {
                pk: format!("{i:06}"),
                doc: json!({"did": format!("did:plc:{}", i % 33), "time_us": 1_427,
                "commit": {"collection": "post", "record": {"text": "rare thank you"}}}),
            },
        )?;
    }
    input.flush()?;
    let anchors = anchors();
    let queries = workload::queries(corpus, &anchors);
    let replay = workload::prepare(&root.0, corpus, profile, &anchors, &queries)?;
    let mut updates = HashSet::new();
    let mut repeats = 0;
    let mut logical_bytes = 0;
    for (i, batch) in replay.batches.iter().enumerate() {
        assert_eq!(i + 1, batch.generation);
        let mut keys = HashSet::new();
        let mut counts = [0; 3];
        for op in &batch.ops {
            assert!(keys.insert(&op.pk));
            let slot = match op.op {
                Kind::Update => {
                    repeats += usize::from(!updates.insert(&op.pk));
                    0
                }
                Kind::Insert => 1,
                Kind::Delete => 2,
            };
            counts[slot] += 1;
            logical_bytes += op.pk.len() + op.doc.as_ref().map_or(0, |doc| doc.to_string().len());
        }
        assert_eq!(counts, [12, 6, 2]);
    }
    assert!(repeats >= 12);
    assert_eq!(replay.generations.len(), profile.commits + 1);
    assert_eq!(
        replay.final_rows,
        profile.rows(corpus) + profile.commits * 4
    );
    assert_eq!(logical_bytes, replay.logical_bytes);
    for (generation, answers) in replay.generations.iter().enumerate() {
        let rows = profile.rows(corpus) + generation * 4;
        // Every fixture document carries the rare token. This checks the
        // oracle's signed update, delete and insert accounting independently.
        assert_eq!(answers[2][0], vec![vec![json!(rows)]]);
    }

    engines::build_amax(
        &root.0,
        &root.0.join("base.amax"),
        corpus,
        profile.rows(corpus),
        profile.leaf_rows(),
    )?;
    let mut csv = Outputs::open(&root.0)?;
    endurance::run(
        &root.0,
        corpus,
        profile,
        &queries,
        &replay,
        &runtime(8)?,
        &mut csv,
    )?;
    csv.flush()?;
    let live = csv::Reader::from_path(root.0.join(super::FILES[0]))?
        .into_records()
        .collect::<csv::Result<Vec<_>>>()?;
    assert_eq!(live.len(), 4);
    assert!(
        live.iter()
            .all(|row| row.iter().rev().take(3).eq(["true", "true", "0"]))
    );
    let serving = csv::Reader::from_path(root.0.join(super::FILES[1]))?
        .into_records()
        .collect::<csv::Result<Vec<_>>>()?;
    assert_eq!(serving.len(), 30);
    assert!(
        serving
            .iter()
            .all(|row| row.iter().next_back() == Some("true"))
    );
    Ok(())
}

#[test]
fn bloom_line_budget_is_shared_without_allocating_empty_leaves() {
    let keys = [vec![1024, 2048], vec![0, 1024]];
    let lines = filters::bloom_lines(&keys, &[4.0, 4.0], 2048);
    assert_eq!(lines, [8, 16, 0, 8]);
}
