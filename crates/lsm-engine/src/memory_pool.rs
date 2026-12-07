use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Weak};

use parking_lot::{Condvar, Mutex};

use crate::db::Inner;
use crate::{Error, Result};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FlushPolicy {
    Static,
    MaxMemory,
    MinLsn,
    #[default]
    Optimal,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum FlushReason {
    #[default]
    Explicit,
    Memory,
    Log,
}

#[derive(Clone, Debug, Default)]
pub struct TreeMemoryStats {
    pub tree_id: u64,
    pub(crate) instance_id: u64,
    pub active_mem_bytes: usize,
    pub imm_mem_bytes: usize,
    pub min_unflushed_lsn: Option<u64>,
    pub unflushed_log_bytes: usize,
    pub window_write_bytes: usize,
    pub last_level_bytes: u64,
    pub l1_target_bytes: u64,
    pub disk_levels: usize,
    pub merge_write_bytes: u64,
    pub merge_write_pages: u64,
    pub flush_write_bytes: u64,
    pub flush_mem_bytes: u64,
    pub flush_log_bytes: u64,
    pub flush_mem_count: u64,
    pub flush_log_count: u64,
}

impl TreeMemoryStats {
    pub fn write_memory_bytes(&self) -> usize {
        self.active_mem_bytes + self.imm_mem_bytes
    }
}

struct TreeHandle {
    tree: Weak<Inner>,
    stats: TreeMemoryStats,
}

#[derive(Default)]
struct Registry {
    trees: BTreeMap<u64, TreeHandle>,
    // Each entry covers a consecutive run of committed WAL bytes from one
    // tree. Byte-exact trimming also handles batches larger than the window.
    writes: VecDeque<(u64, usize)>,
    window_bytes: usize,
}

impl Registry {
    fn trim(&mut self, max: usize) {
        while self.window_bytes > max {
            let (id, bytes) = self.writes.front_mut().unwrap();
            let removed = (*bytes).min(self.window_bytes - max);
            self.window_bytes -= removed;
            if let Some(handle) = self.trees.get_mut(id) {
                handle.stats.window_write_bytes -= removed;
            }
            *bytes -= removed;
            if *bytes == 0 {
                self.writes.pop_front();
            }
        }
    }
}

/// Coordinates live trees in a process. Attach all participating databases
/// before starting writes so recovery can seed the LSN from every tree's WAL
/// and durable watermark. Existing SSTable and WAL encodings are unchanged.
#[derive(Debug)]
pub struct WriteMemoryPool {
    policy: FlushPolicy,
    lsn: AtomicU64,
    write_memory_budget: AtomicUsize,
    max_log_bytes: AtomicUsize,
    registry: Mutex<Registry>,
    enforcing: Mutex<bool>,
    idle: Condvar,
    pub(crate) allocation: Mutex<()>,
}

impl std::fmt::Debug for Registry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Registry")
            .field("trees", &self.trees.len())
            .field("window_bytes", &self.window_bytes)
            .finish()
    }
}

impl WriteMemoryPool {
    pub fn new(
        write_memory_budget: usize,
        max_log_bytes: usize,
        policy: FlushPolicy,
    ) -> Result<Self> {
        if write_memory_budget == 0 || max_log_bytes == 0 {
            return Err(Error::InvalidConfig("pool budgets must be positive"));
        }
        Ok(Self {
            policy,
            lsn: AtomicU64::new(0),
            write_memory_budget: AtomicUsize::new(write_memory_budget),
            max_log_bytes: AtomicUsize::new(max_log_bytes),
            registry: Mutex::default(),
            enforcing: Mutex::default(),
            idle: Condvar::new(),
            allocation: Mutex::default(),
        })
    }

    pub fn next_lsn(&self) -> Result<u64> {
        self.reserve_lsns(1)
    }

    pub(crate) fn reserve_lsns(&self, count: u64) -> Result<u64> {
        increment_lsn(&self.lsn, count)
    }

    pub(crate) fn attach(
        &self,
        tree: Weak<Inner>,
        stats: TreeMemoryStats,
        last_lsn: u64,
    ) -> Result<()> {
        let mut registry = self.registry.lock();
        if registry.trees.contains_key(&stats.tree_id) {
            return Err(Error::InvalidConfig("duplicate write pool tree ID"));
        }
        self.lsn.fetch_max(last_lsn, Relaxed);
        registry
            .trees
            .insert(stats.tree_id, TreeHandle { tree, stats });
        Ok(())
    }

    pub(crate) fn detach(&self, id: u64) {
        let mut registry = self.registry.lock();
        registry.trees.remove(&id);
        let mut removed = 0;
        registry.writes.retain(|&(tree_id, bytes)| {
            if tree_id == id {
                removed += bytes;
                false
            } else {
                true
            }
        });
        registry.window_bytes -= removed;
    }

    pub(crate) fn publish(&self, mut stats: TreeMemoryStats, log_bytes: usize) {
        let mut registry = self.registry.lock();
        let id = stats.tree_id;
        let Some(handle) = registry.trees.get_mut(&id) else {
            return;
        };
        stats.window_write_bytes = handle.stats.window_write_bytes + log_bytes;
        handle.stats = stats;
        if log_bytes != 0 {
            if let Some((_, bytes)) = registry.writes.back_mut().filter(|(last, _)| *last == id) {
                *bytes += log_bytes;
            } else {
                registry.writes.push_back((id, log_bytes));
            }
            registry.window_bytes += log_bytes;
            registry.trim(self.max_log_bytes());
        }
    }

    pub fn write_memory_budget(&self) -> usize {
        self.write_memory_budget.load(Relaxed)
    }

    pub fn max_log_bytes(&self) -> usize {
        self.max_log_bytes.load(Relaxed)
    }

    pub fn set_max_log_bytes(&self, bytes: usize) -> Result<()> {
        if bytes == 0 {
            return Err(Error::InvalidConfig("WAL budget must be positive"));
        }
        {
            let mut registry = self.registry.lock();
            self.max_log_bytes.store(bytes, Relaxed);
            registry.trim(bytes);
        }
        self.enforce()
    }

    pub fn set_write_memory_budget(&self, bytes: usize) -> Result<()> {
        if bytes == 0 {
            return Err(Error::InvalidConfig("write budget must be positive"));
        }
        {
            let _allocation = self.allocation.lock();
            self.publish_budget(bytes);
        }
        self.refresh_targets();
        self.enforce()
    }

    pub(crate) fn publish_budget(&self, bytes: usize) {
        self.write_memory_budget.store(bytes, Relaxed);
    }

    pub fn tree_stats(&self) -> Vec<TreeMemoryStats> {
        self.registry
            .lock()
            .trees
            .values()
            .map(|tree| tree.stats.clone())
            .collect()
    }

    pub fn min_unflushed_lsn(&self) -> Option<u64> {
        self.registry
            .lock()
            .trees
            .values()
            .filter_map(|tree| tree.stats.min_unflushed_lsn)
            .min()
    }

    pub(crate) fn static_cap_reached(&self, tree_id: u64) -> bool {
        if self.policy != FlushPolicy::Static {
            return false;
        }
        let registry = self.registry.lock();
        let cap = (self.write_memory_budget() / registry.trees.len().max(1)).max(1);
        registry
            .trees
            .get(&tree_id)
            .is_some_and(|tree| tree.stats.write_memory_bytes() >= cap)
    }

    pub(crate) fn write_share(&self, stats: &TreeMemoryStats, count: usize, total: usize) -> f64 {
        if self.policy == FlushPolicy::Static || total == 0 {
            1.0 / count.max(1) as f64
        } else {
            stats.window_write_bytes as f64 / total as f64
        }
    }

    pub(crate) fn effective_write_memory(&self, tree_id: u64) -> usize {
        let registry = self.registry.lock();
        let budget = self.write_memory_budget();
        let count = registry.trees.len().max(1);
        let total: usize = registry
            .trees
            .values()
            .map(|tree| tree.stats.window_write_bytes)
            .sum();
        let tree_bytes = registry
            .trees
            .get(&tree_id)
            .map_or(0, |tree| tree.stats.window_write_bytes);
        if self.policy == FlushPolicy::Static || total == 0 {
            (budget / count).max(1)
        } else {
            ((budget as u128 * tree_bytes as u128 / total as u128) as usize).max(1)
        }
    }

    // Only one caller drives the flush loop. The mutex used to claim that
    // role is released before selection and before entering any DB.
    pub(crate) fn refresh_targets(&self) {
        let trees: Vec<_> = self
            .registry
            .lock()
            .trees
            .values()
            .filter_map(|handle| handle.tree.upgrade())
            .collect();
        for tree in trees {
            tree.refresh_pool_targets();
        }
    }

    pub(crate) fn enforce(&self) -> Result<()> {
        {
            let mut running = self.enforcing.lock();
            while *running {
                self.idle.wait(&mut running);
            }
            *running = true;
        }
        let _permit = FlushPermit(self);
        while let Some((tree, reason, oldest)) = self.select() {
            match tree.flush_for_pool(reason, oldest) {
                Ok(()) | Err(Error::Closed) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn select(&self) -> Option<(Arc<Inner>, FlushReason, Option<u64>)> {
        let registry = self.registry.lock();
        let trees = &registry.trees;
        let total_mem: usize = trees
            .values()
            .map(|tree| tree.stats.write_memory_bytes())
            .sum();
        let log_pressure = matches!(self.policy, FlushPolicy::MinLsn | FlushPolicy::Optimal)
            && trees
                .values()
                .map(|tree| tree.stats.unflushed_log_bytes)
                .sum::<usize>()
                >= self.max_log_bytes();
        let active = || {
            trees
                .values()
                .filter(|tree| tree.stats.active_mem_bytes > 0)
        };
        let largest = |a: &&TreeHandle, b: &&TreeHandle| {
            a.stats.active_mem_bytes.cmp(&b.stats.active_mem_bytes)
        };
        let reason = if log_pressure {
            FlushReason::Log
        } else {
            FlushReason::Memory
        };
        let tree = if log_pressure {
            trees
                .values()
                .filter_map(|tree| Some((tree.stats.min_unflushed_lsn?, tree)))
                .min_by_key(|(lsn, _)| *lsn)?
                .1
        } else if self.policy == FlushPolicy::Static {
            let cap = (self.write_memory_budget() / trees.len().max(1)).max(1);
            trees
                .values()
                .filter(|tree| tree.stats.write_memory_bytes() >= cap)
                .max_by_key(|tree| tree.stats.write_memory_bytes())?
        } else if total_mem < self.write_memory_budget() {
            return None;
        } else if let Some(tree) = trees.values().find(|tree| tree.stats.imm_mem_bytes > 0) {
            // Let an already scheduled flush release memory before freezing
            // another WAL. This also bounds memory during manual flushes.
            tree
        } else {
            match self.policy {
                FlushPolicy::MaxMemory => active().max_by(largest)?,
                FlushPolicy::MinLsn => active().min_by_key(|tree| tree.stats.min_unflushed_lsn)?,
                FlushPolicy::Optimal => {
                    let total_written = registry.window_bytes.max(1) as u128;
                    let excess = |tree: &TreeHandle| {
                        let memory = tree.stats.write_memory_bytes() as u128 * total_written;
                        let rate = tree.stats.window_write_bytes as u128 * total_mem as u128;
                        // Compare signed differences without rounding and use
                        // the largest memtable for mathematically equal shares.
                        if memory < rate {
                            (false, u128::MAX - (rate - memory))
                        } else {
                            (true, memory - rate)
                        }
                    };
                    active().max_by(|a, b| excess(a).cmp(&excess(b)).then_with(|| largest(a, b)))?
                }
                FlushPolicy::Static => unreachable!(),
            }
        };
        Some((tree.tree.upgrade()?, reason, tree.stats.min_unflushed_lsn))
    }
}

struct FlushPermit<'a>(&'a WriteMemoryPool);

impl Drop for FlushPermit<'_> {
    fn drop(&mut self) {
        *self.0.enforcing.lock() = false;
        self.0.idle.notify_all();
    }
}

pub(crate) fn increment_lsn(counter: &AtomicU64, count: u64) -> Result<u64> {
    let mut old = counter.load(Relaxed);
    loop {
        let next = old.checked_add(count).ok_or(Error::Exhausted)?;
        match counter.compare_exchange_weak(old, next, Relaxed, Relaxed) {
            Ok(_) => return Ok(old + 1),
            Err(current) => old = current,
        }
    }
}
