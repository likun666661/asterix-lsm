use std::sync::atomic::{AtomicPtr, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use super::{ComponentStack, MemComponent, Table};

/// Owned sources for a reconciled query, pinned independently of publication.
pub struct ComponentSnapshot {
    /// Caller-assigned version of this immutable view.
    pub generation: usize,
    pub mem: Option<Arc<MemComponent>>,
    pub tables: Vec<Arc<Table>>,
}

impl ComponentSnapshot {
    pub fn with_stack<T>(&self, query: impl FnOnce(&ComponentStack<'_>) -> T) -> T {
        let tables: Vec<_> = self.tables.iter().map(Arc::as_ref).collect();
        query(&ComponentStack::new(self.mem.as_deref(), &tables))
    }
}

/// Atomic snapshot publication. Readers hold an Arc through execution. The
/// writer retains superseded snapshots while a reader is acquiring its Arc.
pub struct LiveComponentStack {
    current: AtomicPtr<ComponentSnapshot>,
    acquiring: AtomicUsize,
    retired: Mutex<Vec<Arc<ComponentSnapshot>>>,
}

impl LiveComponentStack {
    pub fn new(snapshot: Arc<ComponentSnapshot>) -> Self {
        Self {
            current: AtomicPtr::new(Arc::into_raw(snapshot).cast_mut()),
            acquiring: AtomicUsize::new(0),
            retired: Mutex::new(Vec::new()),
        }
    }

    pub fn snapshot(&self) -> Arc<ComponentSnapshot> {
        self.acquiring.fetch_add(1, SeqCst);
        let ptr = self.current.load(SeqCst);
        // SAFETY: The publisher keeps a strong reference for every replaced
        // pointer until there are no acquisitions in progress. In the SeqCst
        // order, a reader that can see an old pointer incremented acquiring
        // before the swap, and keeps it incremented until it owns its Arc.
        let snapshot = unsafe {
            Arc::increment_strong_count(ptr);
            Arc::from_raw(ptr)
        };
        self.acquiring.fetch_sub(1, SeqCst);
        snapshot
    }

    pub fn publish(&self, snapshot: Arc<ComponentSnapshot>) {
        let mut retired = self.retired.lock().unwrap();
        let old = self
            .current
            .swap(Arc::into_raw(snapshot).cast_mut(), SeqCst);
        // SAFETY: swap transfers ownership of the strong reference installed
        // by new or the previous publish.
        retired.push(unsafe { Arc::from_raw(old) });
        if self.acquiring.load(SeqCst) == 0 {
            retired.clear();
        }
    }
}

impl Drop for LiveComponentStack {
    fn drop(&mut self) {
        // SAFETY: Exclusive access precludes acquisitions and publication.
        // current still owns one reference created by Arc::into_raw.
        drop(unsafe { Arc::from_raw(*self.current.get_mut()) });
    }
}
