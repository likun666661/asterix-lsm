use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::thread;

use super::{Leaf, Table};
use crate::Result;

impl Table {
    /// Map all leaves using up to `threads` workers, including the caller.
    /// Work is dynamically assigned. Results retain their original leaf order.
    pub fn par_for_each_leaf<T: Send>(
        &self,
        threads: usize,
        map: impl Fn(&Leaf) -> Result<T> + Sync,
    ) -> Result<Vec<T>> {
        parallel_map(self.leaves(), threads, map)
    }
}

pub(super) fn parallel_map<I: Sync, T: Send>(
    items: &[I],
    threads: usize,
    map: impl Fn(&I) -> Result<T> + Sync,
) -> Result<Vec<T>> {
    let workers = threads.min(items.len());
    if workers <= 1 {
        return items.iter().map(map).collect();
    }

    let cursor = AtomicUsize::new(0);
    let work = || {
        let mut results = Vec::new();
        loop {
            let index = cursor.fetch_add(1, Relaxed);
            let Some(item) = items.get(index) else { break };
            results.push((index, map(item)));
        }
        results
    };
    let mut results = thread::scope(|scope| {
        let handles: Vec<_> = (1..workers).map(|_| scope.spawn(work)).collect();
        let mut results = work();
        for handle in handles {
            results.extend(thread::Result::unwrap(handle.join()));
        }
        results
    });
    results.sort_unstable_by_key(|(index, _)| *index);
    results.into_iter().map(|(_, result)| result).collect()
}
