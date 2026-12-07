use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;

use flate2::bufread::MultiGzDecoder;
use lsm_jsonbench::BlueskyRow;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::Result;

const EVENTS: usize = 1_000_000;
const EDITS: usize = 37_500;
const DELETES: usize = 12_500;
const WINDOW_US: i64 = 30_000_000;

#[derive(Deserialize)]
struct Envelope<'a> {
    did: &'a str,
    kind: &'a str,
    time_us: i64,
    #[serde(borrow)]
    commit: Option<Commit<'a>>,
}

#[derive(Deserialize)]
struct Commit<'a> {
    operation: &'a str,
    collection: &'a str,
    rkey: &'a str,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Manifest {
    pub(crate) events: usize,
    pub(crate) raw_bytes: u64,
    pub(crate) native_live: usize,
    pub(crate) live: usize,
    pub(crate) historical_edits: usize,
    pub(crate) historical_deletes: usize,
    pub(crate) native_min_us: i64,
    pub(crate) native_max_us: i64,
    pub(crate) timestamp_inversions: usize,
    pub(crate) native_operations: BTreeMap<String, u64>,
    pub(crate) native_updates_deletes_after_create: u64,
    pub(crate) native_updates_deletes_on_live_key: u64,
    pub(crate) target_did: String,
    pub(crate) target_count: u64,
    pub(crate) queries: Vec<Query>,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Query {
    pub(crate) id: String,
    pub(crate) sql: String,
    pub(crate) exact_sql: String,
}

pub(crate) fn prepare(source: &Path, root: &Path) -> Result<()> {
    // A fresh directory prevents accidentally timing a replay over old state.
    fs::create_dir(root)?;
    let mut input = BufReader::new(MultiGzDecoder::new(BufReader::new(File::open(source)?)));
    let mut events = Vec::with_capacity(EVENTS);
    let mut raw_bytes = 0;
    loop {
        let mut raw = String::new();
        let bytes = input.read_line(&mut raw)?;
        if bytes == 0 {
            break;
        }
        raw_bytes += bytes as u64;
        if raw.ends_with('\n') {
            raw.pop();
            if raw.ends_with('\r') {
                raw.pop();
            }
        }
        events.push(
            parse(raw).map_err(|error| format!("source line {}: {error}", events.len() + 1))?,
        );
    }
    if events.len() != EVENTS {
        return Err(format!("expected {EVENTS} events, found {}", events.len()).into());
    }
    let timestamp_inversions = events
        .windows(2)
        .filter(|rows| rows[0].time_us > rows[1].time_us)
        .count();
    events.sort_by_key(|row| row.time_us);
    let min = events[0].time_us;
    let max = events[EVENTS - 1].time_us;

    let mut native = csv::Writer::from_path(root.join("native.csv"))?;
    let mut live = HashMap::with_capacity(EVENTS);
    let mut all_creates = HashSet::new();
    let mut historical_creates = HashSet::new();
    let mut native_operations = BTreeMap::new();
    let mut after_create = 0;
    let mut on_live_key = 0;
    for (index, row) in events.iter().enumerate() {
        let key = row.pk.as_str();
        let label = if row.kind == "identity" {
            "identity"
        } else {
            &row.operation
        };
        *native_operations.entry(label.to_owned()).or_insert(0) += 1;
        match row.operation.as_str() {
            "create" => {
                all_creates.insert(key);
                if index < EVENTS / 2 {
                    historical_creates.insert(key);
                }
            }
            "update" | "delete" => {
                after_create += u64::from(all_creates.contains(key));
                on_live_key += u64::from(live.contains_key(key));
            }
            _ => (),
        }
        if row.operation == "delete" {
            live.remove(key);
        } else {
            live.insert(key, index);
        }
        native.serialize(row)?;
    }
    native.flush()?;
    let native_live = live.len();
    let mut edits = Vec::new();
    let mut deletes = Vec::new();
    for (&pk, &index) in &live {
        if historical_creates.contains(pk) {
            match events[index].collection.as_str() {
                "app.bsky.feed.post" => {
                    edits.push(index);
                    deletes.push(index);
                }
                "app.bsky.actor.profile" => edits.push(index),
                "app.bsky.feed.like" => deletes.push(index),
                _ => (),
            }
        }
    }
    let mut rng = SplitMix64(0x9102_586b_227c_affe);
    sample_order(&mut edits, &mut rng);
    edits.truncate(EDITS);
    let edited: HashSet<_> = edits.iter().copied().collect();
    deletes.retain(|index| !edited.contains(index));
    sample_order(&mut deletes, &mut rng);
    deletes.truncate(DELETES);
    if edits.len() != EDITS || deletes.len() != DELETES {
        return Err(format!(
            "insufficient live historical targets: {} edits, {} deletes",
            edits.len(),
            deletes.len()
        )
        .into());
    }
    edits.extend(deletes);
    sample_order(&mut edits, &mut rng);
    let mut mutations = csv::Writer::from_path(root.join("churn.csv"))?;
    let mut replacements = HashMap::with_capacity(EDITS);
    for (offset, index) in edits.into_iter().enumerate() {
        let old = &events[index];
        let mut row = old.clone();
        row.time_us = max + offset as i64 + 1;
        let mut value: Value = serde_json::from_str(&old.raw_json)?;
        value["time_us"] = row.time_us.into();
        let op = if edited.contains(&index) {
            let record = &mut value["commit"]["record"];
            let path = if old.collection == "app.bsky.feed.post" {
                "text"
            } else {
                "description"
            };
            let previous = record[path].as_str().unwrap_or("");
            record[path] = format!("{previous} [jsonbench edit {offset:05}]").into();
            "update"
        } else {
            let commit = value["commit"]
                .as_object_mut()
                .ok_or("delete target lacks a commit")?;
            commit.remove("record");
            commit.remove("cid");
            live.remove(old.pk.as_str());
            "delete"
        };
        value["commit"]["operation"] = op.into();
        row.operation = op.into();
        row.raw_json = serde_json::to_string(&value)?;
        mutations.serialize(&row)?;
        if op == "update" {
            replacements.insert(index, row);
        }
    }
    mutations.flush()?;

    // The independently replayed, ordered model validates every live field
    // after timing. Verification can stream it without holding a second DB.
    let mut ordered: Vec<_> = live.into_iter().collect();
    ordered.sort_unstable_by_key(|(pk, _)| *pk);
    let mut model = csv::Writer::from_path(root.join("live-model.csv"))?;
    let mut users = BTreeMap::<_, u64>::new();
    for (_, index) in &ordered {
        let row = replacements.get(index).unwrap_or(&events[*index]);
        model.serialize(row)?;
        *users.entry(row.did.as_str()).or_default() += 1;
    }
    model.flush()?;
    let (did, count) = users
        .into_iter()
        .min_by_key(|(did, count)| (count.abs_diff(150), *did))
        .ok_or("empty live model")?;
    let manifest = Manifest {
        events: EVENTS,
        raw_bytes,
        native_live,
        live: ordered.len(),
        historical_edits: EDITS,
        historical_deletes: DELETES,
        native_min_us: min,
        native_max_us: max,
        timestamp_inversions,
        native_operations,
        native_updates_deletes_after_create: after_create,
        native_updates_deletes_on_live_key: on_live_key,
        target_did: did.to_owned(),
        target_count: count,
        queries: queries(did, min, max),
    };
    write_json(&root.join("manifest.json"), &manifest)?;
    eprintln!(
        "Prepared {} live rows after {} native events and {} historical mutations",
        manifest.live,
        EVENTS,
        EDITS + DELETES
    );
    Ok(())
}

fn parse(raw_json: String) -> Result<BlueskyRow> {
    let event: Envelope<'_> = serde_json::from_str(&raw_json)?;
    let (pk, collection, operation) = match (event.kind, event.commit) {
        ("commit", Some(commit)) if matches!(commit.operation, "create" | "update" | "delete") => (
            format!("{}/{}/{}", event.did, commit.collection, commit.rkey),
            commit.collection,
            commit.operation,
        ),
        ("identity", None) => (
            format!("{}/__identity__/{}", event.did, event.time_us),
            "",
            "",
        ),
        _ => return Err(format!("unsupported Bluesky envelope kind {}", event.kind).into()),
    };
    Ok(BlueskyRow {
        pk,
        did: event.did.to_owned(),
        collection: collection.to_owned(),
        kind: event.kind.to_owned(),
        operation: operation.to_owned(),
        time_us: event.time_us,
        raw_json,
    })
}

pub(crate) fn queries(did: &str, min: i64, max: i64) -> Vec<Query> {
    let did = did.replace('\'', "''");
    let early = min + WINDOW_US;
    let recent = max - WINDOW_US;
    let order = "ORDER BY cnt DESC, collection ASC";
    let recent_posts =
        format!("FROM bluesky WHERE time_us >= {recent} AND collection = 'app.bsky.feed.post'");
    [
        ("JQ1", format!("SELECT collection, COUNT(*) AS cnt FROM bluesky GROUP BY collection {order} LIMIT 10")),
        ("JQ2", format!("SELECT collection, COUNT(*) AS cnt, COUNT(DISTINCT did) AS users FROM bluesky WHERE kind = 'commit' AND operation = 'create' GROUP BY collection {order} LIMIT 10")),
        ("JQ3", format!("SELECT COUNT(*), AVG(LENGTH(raw_json)), MIN(time_us), MAX(time_us) FROM bluesky WHERE did = '{did}'")),
        ("JQ4", format!("SELECT COUNT(pk) FROM bluesky WHERE did = '{did}'")),
        ("JQ5", format!("SELECT collection, COUNT(*) AS cnt, AVG(LENGTH(raw_json)) AS avg_len FROM bluesky WHERE time_us < {early} GROUP BY collection {order}")),
        ("JQ6", format!("SELECT COUNT(*), AVG(LENGTH(raw_json)) {recent_posts}")),
        ("JQ6-json", format!("SELECT COUNT(*), AVG(LENGTH(raw_json)) {recent_posts} AND json_get_str(raw_json, '$.commit.record.text') <> ''")),
    ]
    .into_iter()
    .map(|(id, sql)| Query {
        id: id.into(),
        exact_sql: sql.replace("AVG(LENGTH(raw_json))", "SUM(LENGTH(raw_json))"),
        sql,
    })
    .collect()
}

fn sample_order(indices: &mut [usize], rng: &mut SplitMix64) {
    indices.sort_unstable();
    for i in (1..indices.len()).rev() {
        indices.swap(i, (rng.next() % (i as u64 + 1)) as usize);
    }
}

struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let z = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

pub(crate) fn write_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let mut output = std::io::BufWriter::new(File::create(path)?);
    serde_json::to_writer_pretty(&mut output, value)?;
    output.write_all(b"\n")?;
    output.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retains_native_json_and_handles_identity_and_delete() {
        let raw =
            r#"{"did":"did:plc:p","time_us":3,"kind":"identity","identity":{"handle":"p.test"}}"#;
        let row = parse(raw.into()).unwrap();
        assert_eq!(row.pk, "did:plc:p/__identity__/3");
        assert_eq!(
            (&*row.collection, &*row.operation, &*row.raw_json),
            ("", "", raw)
        );
        let raw = r#"{"did":"did:plc:p","time_us":4,"kind":"commit","commit":{"collection":"app.bsky.feed.post","rkey":"abc","operation":"delete"}}"#;
        let row = parse(raw.into()).unwrap();
        assert_eq!(row.pk, "did:plc:p/app.bsky.feed.post/abc");
        assert_eq!(row.operation, "delete");
        assert_eq!(row.raw_json, raw);
    }
}
