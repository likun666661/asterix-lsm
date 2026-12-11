use std::time::{Duration, Instant};

use tokio::runtime::Runtime;

use super::{CLIENTS, Corpus};
use crate::stage11::engines::{Engine, Reader, Source};
use crate::stage11::workload::{Answers, Query};
use crate::stage612::{percentiles, workers};
use crate::{Result, elapsed};

pub(super) fn prepare(
    engine: Engine,
    source: &Source,
    corpus: Corpus,
    queries: &[Query],
    rt: &Runtime,
) -> Result<Reader> {
    Reader::prepare(engine, source.clone(), corpus, queries, 1, rt)
}

pub(super) fn check(
    reader: &Reader,
    index: usize,
    query: &Query,
    generations: &[Answers],
    rt: &Runtime,
) -> Result<usize> {
    let (generation, actual) = reader.execute(index, query, rt)?;
    if generations
        .get(generation)
        .and_then(|answers| answers.get(index))
        != Some(&actual)
    {
        return Err(format!("Stage 14 {} exact parity failed at generation {generation}: actual {actual:?}, expected {:?}",
            query.id, generations.get(generation).and_then(|answers| answers.get(index))).into());
    }
    Ok(generation)
}

pub(super) fn verify(
    reader: &Reader,
    queries: &[Query],
    generations: &[Answers],
    final_generation: usize,
    rt: &Runtime,
) -> Result<()> {
    for (i, query) in queries.iter().enumerate() {
        if check(reader, i, query, generations, rt)? != final_generation {
            return Err(format!(
                "Stage 14 {} did not see generation {final_generation}",
                query.id
            )
            .into());
        }
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct Samples(pub Vec<f64>);

impl Samples {
    pub fn qps(&self, seconds: f64) -> f64 {
        self.0.len() as f64 / seconds
    }

    pub fn percentiles(&mut self) -> [f64; 3] {
        percentiles(&mut self.0)
    }
}

pub(super) fn timed(
    duration: Duration,
    query_count: usize,
    request: impl Fn(usize, usize, &mut u64) -> Result<usize> + Sync,
) -> Result<Vec<Samples>> {
    let clients = workers(CLIENTS, duration, |client, deadline| {
        let mut sequence = client;
        let mut seed = 1400 + client as u64;
        let mut samples: Vec<Samples> = (0..query_count).map(|_| Samples::default()).collect();
        while Instant::now() < deadline {
            let start = Instant::now();
            let query = request(client, sequence, &mut seed)?;
            let ms = elapsed(start);
            samples[query].0.push(ms);
            sequence += 1;
        }
        Ok(samples)
    })?;
    let mut merged: Vec<Samples> = (0..query_count).map(|_| Samples::default()).collect();
    for samples in clients {
        for (all, mut sample) in merged.iter_mut().zip(samples) {
            all.0.append(&mut sample.0);
        }
    }
    Ok(merged)
}
