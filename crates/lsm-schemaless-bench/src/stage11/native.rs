use std::thread;

use lsm_engine::inverted::{InvertedIndexStats, InvertedQuery};
use lsm_engine::schemaless::{
    CellRef, ComponentSnapshot, Leaf, LiveLeafRows, PathStep, Table, VariantTag, tokenize_json_path,
};

use super::workload::{Aggregate, Corpus, Field, Filter, Key, Statement};
use crate::{Result, query::Answer};

pub(super) struct Plan {
    corpus: Corpus,
    stmt: Statement,
    terms: Option<InvertedQuery>,
    text: Vec<PathStep>,
    filter: Vec<PathStep>,
    group: Option<Vec<PathStep>>,
    sum: Option<Vec<PathStep>>,
}

impl Plan {
    pub fn new(corpus: Corpus, stmt: &Statement) -> Self {
        let terms = match stmt.terms.as_slice() {
            [] => None,
            [term] => Some(InvertedQuery::Term(term.clone())),
            terms => Some(InvertedQuery::All(terms.to_vec())),
        };
        let filter = match &stmt.filter {
            Some(Filter::Eq { field, .. } | Filter::Range { field, .. }) => field.steps(corpus),
            None => Vec::new(),
        };
        Self {
            corpus,
            stmt: stmt.clone(),
            terms,
            text: Field::Text.steps(corpus),
            filter,
            group: stmt.group.map(|field| field.steps(corpus)),
            sum: stmt.sum.map(|field| field.steps(corpus)),
        }
    }
}

fn may_match(plan: &Plan, table: &Table, index: usize) -> bool {
    match &plan.stmt.filter {
        Some(Filter::Eq { value, .. }) => table.may_contain_str_leaf(index, &plan.filter, value),
        Some(Filter::Range { lo, hi, .. }) => {
            table.may_contain_int_leaf(index, &plan.filter, Some(*lo), Some(hi.unwrap_or(i64::MAX)))
        }
        None => true,
    }
}

fn scan(
    leaf: &Leaf,
    live: Option<&[u16]>,
    plan: &Plan,
    bypass: Option<&InvertedQuery>,
    total: &mut Aggregate,
) -> Result<()> {
    let stmt = &plan.stmt;
    let filtered = match &stmt.filter {
        Some(Filter::Eq { value, .. }) => {
            Some(leaf.filter_str_eq_selected(&plan.filter, value, live)?)
        }
        Some(Filter::Range { lo, hi, .. }) => {
            Some(leaf.filter_int64_selected(&plan.filter, Some(*lo), *hi, live)?)
        }
        None => None,
    };
    let mut selection = filtered.as_deref().or(live);
    let text_rows;
    if let Some(terms) = bypass {
        text_rows = leaf.filter_text_selected(&plan.text, terms, selection)?;
        selection = Some(&text_rows);
    }
    if selection.is_some_and(<[u16]>::is_empty) {
        return Ok(());
    }
    if stmt.group.is_none() && stmt.sum.is_none() {
        total.count(selection.map_or(leaf.zero.live_rows, <[u16]>::len));
        return Ok(());
    }
    if let Some((group, path)) = stmt.group.zip(plan.group.as_deref())
        && group.is_str()
        && stmt.sum.is_none()
    {
        leaf.aggregate_str_counts(path, true, selection, &mut |group, count| {
            total.add(
                group.map_or(Key::Null, |group| Key::Str(group.into())),
                count as i64,
                0,
                0,
            );
        })?;
        return Ok(());
    }
    let paths: Vec<_> = plan
        .group
        .iter()
        .chain(&plan.sum)
        .map(Vec::as_slice)
        .collect();
    let mut typed = leaf.typed_projection(leaf.column_ids_for_paths(&paths))?;
    let tag = |field: Field| {
        if field.is_str() || field == Field::Length {
            VariantTag::Str
        } else {
            VariantTag::Int64
        }
    };
    let group = stmt
        .group
        .zip(plan.group.as_deref())
        .map(|(field, path)| typed.variant(path, tag(field)))
        .transpose()?;
    let sum = stmt
        .sum
        .zip(plan.sum.as_deref())
        .map(|(field, path)| typed.variant(path, tag(field)))
        .transpose()?;
    for row in ordinals(leaf, selection) {
        let mut key = Key::Null;
        let mut value = 0;
        let mut present = 0;
        if let Some(group) = &group {
            group.visit_row(row.into(), |_, cell| {
                key = match cell {
                    CellRef::Str(text) => Key::Str(text.into()),
                    CellRef::Int64(number) => Key::Int(number),
                    _ => Key::Null,
                };
            })?;
        }
        if let Some(sum) = &sum {
            sum.visit_row(row.into(), |_, cell| match cell {
                CellRef::Str(text) => {
                    value = text.chars().count() as i128;
                    present = 1;
                }
                CellRef::Int64(number) => {
                    value = i128::from(number);
                    present = 1;
                }
                _ => {}
            })?;
        }
        total.add(key, 1, value, present);
    }
    Ok(())
}

fn ordinals<'a>(leaf: &'a Leaf, selected: Option<&'a [u16]>) -> impl Iterator<Item = u16> + 'a {
    selected.into_iter().flatten().copied().chain(
        (0..if selected.is_none() {
            leaf.zero.row_count
        } else {
            0
        })
            .filter(|&row| leaf.is_live(row))
            .map(|row| row as u16),
    )
}

pub(super) fn execute(snapshot: &ComponentSnapshot, plan: &Plan, threads: usize) -> Result<Answer> {
    let stmt = &plan.stmt;
    let mut stats = InvertedIndexStats::default();
    let mut total = Aggregate::default();
    if let Some(terms) = &plan.terms
        && stmt.filter.is_none()
        && stmt.group.is_none()
        && stmt.sum.is_none()
    {
        total.count(
            snapshot.with_stack(|stack| stack.count_inverted(&plan.text, terms, &mut stats))?,
        );
        return Ok(total.answer(stmt));
    }
    let bypass = plan.terms.as_ref().filter(|_| {
        stmt.filter.is_some()
            && snapshot
                .tables
                .iter()
                .flat_map(|table| {
                    (0..table.leaves().len()).filter(|&index| may_match(plan, table, index))
                })
                .take(3)
                .count()
                <= 2
    });
    let postings = plan
        .terms
        .as_ref()
        .filter(|_| bypass.is_none())
        .map(|terms| {
            snapshot.with_stack(|stack| stack.eval_inverted(&plan.text, terms, &mut stats))
        })
        .transpose()?;
    if let Some(mem) = &snapshot.mem {
        let rows = postings.as_ref().map(|live| live.mem.as_slice());
        let ordinals = rows.into_iter().flatten().copied().chain(
            0..if rows.is_none() {
                mem.documents().len()
            } else {
                0
            },
        );
        for row in ordinals {
            let Some(doc) = &mem.documents()[row].value else {
                continue;
            };
            if stmt
                .filter
                .as_ref()
                .is_some_and(|filter| !filter.matches(|field| field.mem(plan.corpus, doc)))
            {
                continue;
            }
            if bypass.is_some_and(|query| {
                !query.matches(|emit| tokenize_json_path(doc, &plan.text, emit))
            }) {
                continue;
            }
            total.row(stmt, |field| field.mem(plan.corpus, doc), 1);
        }
    }
    let bitmaps = snapshot
        .mow_bitmaps
        .as_ref()
        .ok_or("expected a pinned MOW snapshot")?;
    let mut jobs = Vec::new();
    for (run, (table, bitmap)) in snapshot.tables.iter().zip(bitmaps).enumerate() {
        for (index, leaf) in table.leaves().iter().enumerate() {
            if !may_match(plan, table, index) {
                continue;
            }
            let selection = if let Some(live) = &postings {
                match &live.disk[run][index] {
                    LiveLeafRows::Selected(rows) => Some(rows.as_slice()),
                    LiveLeafRows::Shadowed => continue,
                    LiveLeafRows::Whole => None,
                }
            } else {
                match bitmap.leaf(index) {
                    Some(mask) if mask.live_rows() != 0 => Some(mask.live_ordinals(leaf)),
                    None if leaf.zero.live_rows != 0 => None,
                    _ => continue,
                }
            };
            jobs.push((leaf, selection));
        }
    }
    if threads == 1 || jobs.len() <= 1 {
        for (leaf, rows) in jobs {
            scan(leaf, rows, plan, bypass, &mut total)?;
        }
    } else {
        let results = thread::scope(|scope| {
            let workers: Vec<_> = jobs
                .chunks(jobs.len().div_ceil(threads))
                .map(|chunk| {
                    scope.spawn(move || {
                        let mut subtotal = Aggregate::default();
                        for &(leaf, rows) in chunk {
                            scan(leaf, rows, plan, bypass, &mut subtotal)
                                .map_err(|error| error.to_string())?;
                        }
                        Ok::<_, String>(subtotal)
                    })
                })
                .collect();
            workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .collect::<std::result::Result<Vec<_>, _>>()
        })?;
        for result in results {
            total.merge(result);
        }
    }
    Ok(total.answer(stmt))
}
