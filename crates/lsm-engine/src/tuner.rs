use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use crate::{BlockCache, Error, Result, TreeMemoryStats, TunerReadWindow, WriteMemoryPool};

#[derive(Clone, Debug)]
pub struct TunerConfig {
    pub total_memory_bytes: usize,
    pub min_write_memory_bytes: usize,
    pub min_cache_bytes: usize,
    pub write_weight: f64,
    pub read_weight: f64,
    pub history_window: usize,
    pub fallback_step_frac: f64,
    pub max_shrink_frac: f64,
    pub min_step_bytes: usize,
    pub min_cost_reduction_frac: f64,
    pub page_bytes: usize,
}

impl Default for TunerConfig {
    fn default() -> Self {
        Self {
            total_memory_bytes: 64 << 20,
            min_write_memory_bytes: 1 << 20,
            min_cache_bytes: 1 << 20,
            write_weight: 1.0,
            read_weight: 1.0,
            history_window: 3,
            fallback_step_frac: 0.05,
            max_shrink_frac: 0.10,
            min_step_bytes: 256 << 10,
            min_cost_reduction_frac: 0.001,
            page_bytes: 4096,
        }
    }
}

impl TunerConfig {
    fn validate(&self) -> Result<()> {
        if self.min_write_memory_bytes == 0
            || self.min_cache_bytes == 0
            || self
                .min_write_memory_bytes
                .saturating_add(self.min_cache_bytes)
                > self.total_memory_bytes
            || self.history_window < 2
            || self.page_bytes == 0
            || !self.write_weight.is_finite()
            || !self.read_weight.is_finite()
            || self.write_weight < 0.0
            || self.read_weight < 0.0
            || (self.write_weight == 0.0 && self.read_weight == 0.0)
            || !(0.0..=1.0).contains(&self.min_cost_reduction_frac)
            || !(0.0..=1.0).contains(&self.fallback_step_frac)
            || !(0.0..=1.0).contains(&self.max_shrink_frac)
            || self.fallback_step_frac == 0.0
            || self.max_shrink_frac == 0.0
        {
            return Err(Error::InvalidConfig("invalid memory tuner configuration"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub struct TreeCost {
    pub tree_id: u64,
    pub write_share: f64,
    pub last_level_bytes: u64,
    pub merge_pages_per_op: f64,
    pub flush_mem_bytes: u64,
    pub flush_log_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Derivatives {
    pub write: f64,
    pub read: f64,
    pub weighted: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TuningReason {
    Newton,
    FixedStep,
    NoOperations,
    NoGradient,
    BudgetLimit,
    SmallStep,
    SmallReduction,
}

#[derive(Debug)]
pub struct TuningDecision {
    pub operations: u64,
    pub old_write_bytes: usize,
    pub old_cache_bytes: usize,
    pub new_write_bytes: usize,
    pub new_cache_bytes: usize,
    pub simulated_cache_bytes: usize,
    pub trees: Vec<TreeCost>,
    pub reads: TunerReadWindow,
    pub derivatives: Derivatives,
    pub write_pages_per_op: f64,
    pub merge_read_pages_per_op: f64,
    pub query_read_pages_per_op: f64,
    pub weighted_pages_per_op: f64,
    pub fit_slope: Option<f64>,
    pub proposed_delta_bytes: f64,
    pub predicted_reduction_frac: f64,
    pub reason: TuningReason,
}

/// Caller-driven online controller. Use one tuner per pool and shared cache.
/// Supply operation counts for disjoint windows and tune after in-flight I/O
/// has settled if exact attribution to workload phase boundaries is needed.
pub struct MemoryTuner {
    pool: Arc<WriteMemoryPool>,
    cache: Arc<BlockCache>,
    config: TunerConfig,
    prior: BTreeMap<u64, TreeMemoryStats>,
    history: VecDeque<(f64, f64)>,
}

impl MemoryTuner {
    pub fn new(
        pool: Arc<WriteMemoryPool>,
        cache: Arc<BlockCache>,
        config: TunerConfig,
    ) -> Result<Self> {
        config.validate()?;
        let _allocation = pool.allocation.lock();
        Self::validate_split(&config, pool.write_memory_budget(), cache.capacity_bytes())?;
        let prior = pool
            .tree_stats()
            .into_iter()
            .map(|stats| (stats.instance_id, stats))
            .collect();
        cache.take_tuner_read_window();
        drop(_allocation);
        Ok(Self {
            pool,
            cache,
            config,
            prior,
            history: VecDeque::new(),
        })
    }

    fn validate_split(config: &TunerConfig, write: usize, cache: usize) -> Result<()> {
        if write < config.min_write_memory_bytes
            || cache < config.min_cache_bytes
            || write.checked_add(cache) != Some(config.total_memory_bytes)
        {
            return Err(Error::InvalidConfig(
                "pool and cache must match the tuner total and floors",
            ));
        }
        Ok(())
    }

    /// Luo Eq. 6.5 in page-equivalents per operation per added byte.
    pub fn write_derivative(write_bytes: usize, trees: &[TreeCost]) -> f64 {
        if write_bytes == 0 {
            return 0.0;
        }
        let x = write_bytes as f64;
        trees
            .iter()
            .map(|tree| {
                let log = (tree.last_level_bytes as f64 / (tree.write_share * x).max(1.0))
                    .max(std::f64::consts::E)
                    .ln();
                let flushed = tree.flush_mem_bytes as f64 + tree.flush_log_bytes as f64;
                let scale = if flushed > 0.0 {
                    tree.flush_mem_bytes as f64 / flushed
                } else {
                    1.0
                };
                -tree.merge_pages_per_op / (x * log) * scale
            })
            .sum()
    }

    /// Luo Eq. 6.6. All rates use the same page-equivalent normalization.
    pub fn read_derivative(
        simulated_cache_bytes: usize,
        saved_q: f64,
        saved_m: f64,
        write_derivative: f64,
        merge_read_pages_per_op: f64,
        merge_write_pages_per_op: f64,
    ) -> f64 {
        let cache_cost = if simulated_cache_bytes > 0 {
            (saved_q + saved_m) / simulated_cache_bytes as f64
        } else {
            0.0
        };
        let merge_cost = if merge_write_pages_per_op > 0.0 {
            write_derivative * merge_read_pages_per_op / merge_write_pages_per_op.max(f64::EPSILON)
        } else {
            0.0
        };
        cache_cost + merge_cost
    }

    /// Record a window and, if warranted, transfer bytes from the shrinking
    /// region first. Pool budget setters serialize against the transfer.
    pub fn tune(&mut self, operations: u64) -> Result<TuningDecision> {
        let pool = Arc::clone(&self.pool);
        let allocation = pool.allocation.lock();
        let old_write_bytes = pool.write_memory_budget();
        let old_cache_bytes = self.cache.capacity_bytes();
        Self::validate_split(&self.config, old_write_bytes, old_cache_bytes)?;

        let mut decision = TuningDecision {
            operations,
            old_write_bytes,
            old_cache_bytes,
            new_write_bytes: old_write_bytes,
            new_cache_bytes: old_cache_bytes,
            simulated_cache_bytes: self.cache.ghost_capacity_bytes(),
            trees: Vec::new(),
            reads: TunerReadWindow::default(),
            derivatives: Derivatives::default(),
            write_pages_per_op: 0.0,
            merge_read_pages_per_op: 0.0,
            query_read_pages_per_op: 0.0,
            weighted_pages_per_op: 0.0,
            fit_slope: None,
            proposed_delta_bytes: 0.0,
            predicted_reduction_frac: 0.0,
            reason: TuningReason::NoOperations,
        };
        if operations == 0 {
            return Ok(decision);
        }

        let scale = operations as f64 * self.config.page_bytes as f64;
        let mut flush_bytes = 0_u64;
        let mut current = BTreeMap::new();
        let stats = pool.tree_stats();
        let tree_count = stats.len();
        let window_write_bytes = stats.iter().map(|tree| tree.window_write_bytes).sum();
        for stats in stats {
            let prior = self
                .prior
                .get(&stats.instance_id)
                .cloned()
                .unwrap_or_default();
            flush_bytes += stats
                .flush_write_bytes
                .saturating_sub(prior.flush_write_bytes);
            decision.trees.push(TreeCost {
                tree_id: stats.tree_id,
                write_share: pool.write_share(&stats, tree_count, window_write_bytes),
                last_level_bytes: stats.last_level_bytes,
                merge_pages_per_op: stats
                    .merge_write_bytes
                    .saturating_sub(prior.merge_write_bytes)
                    as f64
                    / scale,
                flush_mem_bytes: stats.flush_mem_bytes.saturating_sub(prior.flush_mem_bytes),
                flush_log_bytes: stats.flush_log_bytes.saturating_sub(prior.flush_log_bytes),
            });
            current.insert(stats.instance_id, stats);
        }
        self.prior = current;
        decision.reads = self.cache.take_tuner_read_window();
        let merge: f64 = decision
            .trees
            .iter()
            .map(|tree| tree.merge_pages_per_op)
            .sum();
        decision.write_pages_per_op = merge + flush_bytes as f64 / scale;
        decision.query_read_pages_per_op = decision.reads.query.disk_bytes as f64 / scale;
        decision.merge_read_pages_per_op = decision.reads.merge.disk_bytes as f64 / scale;
        let write = Self::write_derivative(old_write_bytes, &decision.trees);
        let read = Self::read_derivative(
            decision.simulated_cache_bytes,
            decision.reads.query.ghost_saved_bytes as f64 / scale,
            decision.reads.merge.ghost_saved_bytes as f64 / scale,
            write,
            decision.merge_read_pages_per_op,
            merge,
        );
        decision.derivatives = Derivatives {
            write,
            read,
            weighted: self.weighted(write, read),
        };
        decision.weighted_pages_per_op = self.weighted(
            decision.write_pages_per_op,
            decision.query_read_pages_per_op + decision.merge_read_pages_per_op,
        );

        self.propose(&mut decision);
        if decision.new_write_bytes == old_write_bytes {
            return Ok(decision);
        }
        if decision.new_write_bytes > old_write_bytes {
            self.cache.resize(decision.new_cache_bytes);
            pool.publish_budget(decision.new_write_bytes);
        } else {
            pool.publish_budget(decision.new_write_bytes);
            self.cache.resize(decision.new_cache_bytes);
        }
        drop(allocation);
        pool.refresh_targets();
        pool.enforce()?;
        Ok(decision)
    }

    fn weighted(&self, write: f64, read: f64) -> f64 {
        self.config.write_weight * write + self.config.read_weight * read
    }

    fn propose(&mut self, decision: &mut TuningDecision) {
        let x = decision.old_write_bytes as f64;
        let gradient = decision.derivatives.weighted;
        if !gradient.is_finite() {
            decision.reason = TuningReason::NoGradient;
            return;
        }
        if self.history.len() == self.config.history_window {
            self.history.pop_front();
        }
        self.history.push_back((x, gradient));
        decision.fit_slope = linear_slope(&self.history);
        if gradient == 0.0 {
            decision.reason = TuningReason::NoGradient;
            return;
        }

        let newton = decision
            .fit_slope
            .filter(|slope| *slope > 0.0)
            .map(|slope| -gradient / slope)
            .filter(|delta| delta.is_finite() && delta.signum() == -gradient.signum());
        let total = self.config.total_memory_bytes;
        let delta =
            newton.unwrap_or(-gradient.signum() * self.config.fallback_step_frac * total as f64);
        decision.proposed_delta_bytes = delta;
        let shrinking = if delta < 0.0 {
            decision.old_write_bytes
        } else {
            decision.old_cache_bytes
        };
        let magnitude = delta
            .abs()
            .min(self.config.max_shrink_frac * shrinking as f64) as usize;
        let candidate = if delta < 0.0 {
            decision.old_write_bytes.saturating_sub(magnitude)
        } else {
            decision.old_write_bytes.saturating_add(magnitude)
        }
        .clamp(
            self.config.min_write_memory_bytes,
            total - self.config.min_cache_bytes,
        );
        let step = candidate.abs_diff(decision.old_write_bytes);
        if decision.weighted_pages_per_op > 0.0 {
            decision.predicted_reduction_frac =
                gradient.abs() * step as f64 / decision.weighted_pages_per_op;
        }
        decision.reason = if step == 0 {
            TuningReason::BudgetLimit
        } else if step < self.config.min_step_bytes {
            TuningReason::SmallStep
        } else if decision.predicted_reduction_frac < self.config.min_cost_reduction_frac {
            TuningReason::SmallReduction
        } else {
            decision.new_write_bytes = candidate;
            decision.new_cache_bytes = total - candidate;
            if newton.is_some() {
                TuningReason::Newton
            } else {
                TuningReason::FixedStep
            }
        };
    }
}

fn linear_slope(points: &VecDeque<(f64, f64)>) -> Option<f64> {
    let count = points.len() as f64;
    let x_mean = points.iter().map(|&(x, _)| x).sum::<f64>() / count;
    let y_mean = points.iter().map(|&(_, y)| y).sum::<f64>() / count;
    let variance: f64 = points.iter().map(|&(x, _)| (x - x_mean).powi(2)).sum();
    (variance > 0.0).then(|| {
        points
            .iter()
            .map(|&(x, y)| (x - x_mean) * (y - y_mean))
            .sum::<f64>()
            / variance
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_tuner_equations_match_luo_examples_5_1_and_5_2() {
        let hot = TreeCost {
            tree_id: 0,
            write_share: 0.8,
            last_level_bytes: 100 << 30,
            merge_pages_per_op: 1.0,
            flush_mem_bytes: 1,
            flush_log_bytes: 0,
        };
        let cold = TreeCost {
            tree_id: 1,
            write_share: 0.2,
            last_level_bytes: 50 << 30,
            merge_pages_per_op: 0.8,
            ..hot
        };
        let x = 128 << 20;
        assert!((MemoryTuner::write_derivative(x, &[hot]) / -1.08e-9 - 1.0).abs() < 0.02);
        assert!((MemoryTuner::write_derivative(x, &[cold]) / -0.78e-9 - 1.0).abs() < 0.02);
        let write = MemoryTuner::write_derivative(x, &[hot, cold]);
        assert!((write / -1.86e-9 - 1.0).abs() < 0.02);
        let read = MemoryTuner::read_derivative(32 << 20, 0.01, 0.008, write, 2.4, 1.8);
        assert!((read / -1.94e-9 - 1.0).abs() < 0.02);
    }
}
