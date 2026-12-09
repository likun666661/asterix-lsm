use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;

use serde_json::{Value, json};

use crate::{
    DELETES, EDITS, LIVE, NATIVE, Result,
    query::{Answer, THRESHOLD},
    rows,
};

pub(super) type Groups = BTreeMap<Option<String>, i64>;

#[derive(Debug)]
pub(crate) struct Row {
    pub pk: String,
    pub raw: String,
}

pub(crate) struct Corpus {
    pub live: Vec<Row>,
    pub edits: Vec<Row>,
    pub deletable: Vec<usize>,
    pub answers: [Answer; 7],
    pub indexed_subject: bool,
}

impl Corpus {
    pub fn load(source: &Path) -> Result<Self> {
        let mut model = HashMap::with_capacity(NATIVE);
        let mut native = 0;
        let mut edits = Vec::with_capacity(EDITS);
        let mut deletes = 0;
        for row in rows(source, "native.csv")? {
            let row = row?;
            native += 1;
            if row.operation == "delete" {
                model.remove(&row.pk);
            } else {
                model.insert(row.pk, row.raw_json);
            }
        }
        for row in rows(source, "churn.csv")? {
            let row = row?;
            match row.operation.as_str() {
                "update" => {
                    model.insert(row.pk.clone(), row.raw_json.clone());
                    edits.push(Row {
                        pk: row.pk,
                        raw: row.raw_json,
                    });
                }
                "delete" => {
                    model.remove(&row.pk);
                    deletes += 1;
                }
                op => return Err(format!("unexpected churn operation {op}").into()),
            }
        }
        assert_eq!(
            (native, edits.len(), deletes, model.len()),
            (NATIVE, EDITS, DELETES, LIVE)
        );
        let mut unique = HashSet::new();
        edits.retain(|row| model.contains_key(&row.pk) && unique.insert(row.pk.clone()));
        assert!(!edits.is_empty());
        let edit_keys: HashSet<_> = edits.iter().map(|row| row.pk.as_str()).collect();
        let mut live = Vec::with_capacity(LIVE);
        let mut counts = [(); 7].map(|_| Groups::new());
        let mut dids = HashSet::new();
        let mut indexed_subject = true;
        let mut deletable = Vec::new();
        for row in rows(source, "live-model.csv")? {
            let row = row?;
            let raw = model.remove(&row.pk).ok_or("unknown live-model key")?;
            assert_eq!(raw, row.raw_json, "replay mismatch at {}", row.pk);
            assert!(
                live.last()
                    .is_none_or(|previous: &Row| previous.pk < row.pk)
            );
            let doc: Value = serde_json::from_str(&raw)?;
            let record = &doc["commit"]["record"];
            if let Some(did) = doc["did"].as_str() {
                dids.insert(did.to_owned());
            }
            if let Some(subject) = record["subject"].as_object() {
                // Tantivy flattens JSON object paths and drops object nodes.
                // A single scalar URI distinguishes all of this corpus's objects.
                indexed_subject &= subject.get("uri").is_some_and(Value::is_string);
            }
            if !edit_keys.contains(row.pk.as_str()) {
                deletable.push(live.len());
            }
            contribute(&mut counts, &doc, 1);
            live.push(Row { pk: row.pk, raw });
        }
        assert!(model.is_empty());
        let mut random = 0x6178_3b29_ed67_91ab;
        for index in (1..deletable.len()).rev() {
            deletable.swap(index, super::random_index(&mut random, index + 1));
        }
        let mut answers = counts.each_ref().map(groups_answer);
        answers[1] = vec![vec![json!(dids.len())]];
        answers[2] = scalar(&counts[2]);
        answers[3] = scalar(&counts[3]);
        assert_eq!(answers, crate::stage68::bluesky_answers()?);
        Ok(Self {
            live,
            edits,
            deletable,
            indexed_subject,
            answers,
        })
    }
}

pub(super) fn contribute(counts: &mut [Groups; 7], doc: &Value, sign: i64) {
    let record = &doc["commit"]["record"];
    add(&mut counts[0], doc["commit"]["collection"].as_str(), sign);
    if doc["time_us"].as_i64().is_some_and(|v| v >= THRESHOLD)
        && record["text"].as_str().is_some_and(|v| !v.is_empty())
    {
        add(&mut counts[2], None, sign);
    }
    if array(&record["langs"]).any(|v| v.as_str() == Some("en")) {
        add(&mut counts[3], None, sign);
    }
    if let Some(tag) = record["embed"]["$type"].as_str() {
        add(&mut counts[4], Some(tag), sign);
    }
    for feature in array(&record["facets"]).flat_map(|facet| array(&facet["features"])) {
        if let Some(tag) = feature["$type"].as_str() {
            add(&mut counts[5], Some(tag), sign);
        }
    }
    if let Some(tag) = subject_type(&record["subject"]) {
        add(&mut counts[6], Some(tag), sign);
    }
}

fn array(value: &Value) -> impl Iterator<Item = &Value> {
    value.as_array().into_iter().flatten()
}

pub(super) fn subject_type(value: &Value) -> Option<&'static str> {
    match value {
        Value::String(_) => Some("str"),
        Value::Object(_) => Some("object"),
        _ => None,
    }
}

pub(super) fn add(groups: &mut Groups, key: Option<&str>, count: i64) {
    if count != 0 {
        *groups.entry(key.map(str::to_owned)).or_default() += count;
    }
}

pub(super) fn groups_answer(groups: &Groups) -> Answer {
    groups
        .iter()
        .filter(|(_, n)| **n != 0)
        .map(|(key, n)| vec![json!(key), json!(n)])
        .collect()
}

pub(super) fn scalar(groups: &Groups) -> Answer {
    vec![vec![json!(groups.get(&None).copied().unwrap_or(0))]]
}

pub(super) fn accumulate_answer(groups: &mut Groups, answer: Answer) {
    for row in answer {
        let [key, count] = row.as_slice() else {
            unreachable!()
        };
        add(groups, key.as_str(), count.as_i64().unwrap());
    }
}
