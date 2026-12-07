//! Keeps appends and the drops of this server apart: a drop waits for the appends to its table
//! that are under way, and the appends to the table that come during the drop wait for it to end
//! and then look for the table again. So a request is never acknowledged into a table that a
//! drop through this server took away before the acknowledgement.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use lakeserve_catalog::manager::drops::DroppedName;
use tokio::sync::Notify;

/// A name that a drop takes, as lower-case parts: the catalog, the levels of the database and
/// the table, or for a whole database, without the table.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Dropped {
    parts: Vec<String>,
    database: bool,
}

impl Dropped {
    fn new(name: &DroppedName) -> Self {
        let mut parts = Vec::with_capacity(name.database.len() + 2);
        parts.push(name.catalog.to_lowercase());
        parts.extend(name.database.iter().map(|level| level.to_lowercase()));
        if let Some(table) = &name.table {
            parts.push(table.to_lowercase());
        }
        Self {
            parts,
            database: name.table.is_none(),
        }
    }

    /// Whether the drop takes the table of `key` (its lower-case name), including tables in nested
    /// namespaces under a dropped database.
    fn covers(&self, key: &[String]) -> bool {
        if self.database {
            key.len() > self.parts.len() && key.starts_with(&self.parts)
        } else {
            key == self.parts.as_slice()
        }
    }
}

#[derive(Default)]
struct State {
    /// Moves when a drop starts and when it ends: an append whose table was looked up before
    /// it moved looks again.
    generation: u64,
    dropping: Vec<Dropped>,
    /// The appends under way, by the lower-case name of their table.
    appending: HashMap<Vec<String>, usize>,
}

#[derive(Default)]
pub(crate) struct DropFence {
    state: Mutex<State>,
    changed: Notify,
    dropped_notify: Notify,
}

/// An append under way, until it is dropped.
pub(crate) struct Appending {
    fence: Arc<DropFence>,
    key: Vec<String>,
}

/// A drop under way, until it is dropped.
pub(crate) struct Dropping {
    fence: Arc<DropFence>,
    dropped: Dropped,
}

fn key(table: &[String]) -> Vec<String> {
    table.iter().map(|part| part.to_lowercase()).collect()
}

impl DropFence {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What tells whether a table that is looked up now is still the table when its append
    /// starts.
    pub(crate) fn generation(&self) -> u64 {
        self.lock().generation
    }

    /// Starts an append to `table` (the catalog, the levels of the database and the table),
    /// which was looked up at `generation`. `None` if a drop started since: the table is to be
    /// looked up again once [`Self::settled`].
    pub(crate) fn enter(self: &Arc<Self>, table: &[String], generation: u64) -> Option<Appending> {
        let key = key(table);
        let mut state = self.lock();
        if state.generation != generation || state.dropping.iter().any(|d| d.covers(&key)) {
            return None;
        }
        *state.appending.entry(key.clone()).or_default() += 1;
        Some(Appending {
            fence: Arc::clone(self),
            key,
        })
    }

    /// Waits until no drop of `table` is under way.
    pub(crate) async fn settled(&self, table: &[String]) {
        let key = key(table);
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !self.lock().dropping.iter().any(|d| d.covers(&key)) {
                return;
            }
            changed.await;
        }
    }

    /// Notified whenever a server-initiated drop finishes so the journal reaper can run promptly.
    pub(crate) async fn wait_drop_finished(&self) {
        self.dropped_notify.notified().await;
    }

    /// Starts the drop of `name` once the appends to its tables that are under way are over.
    /// Appends to them wait until what this returns is dropped.
    pub(crate) async fn dropping(self: &Arc<Self>, name: &DroppedName) -> Dropping {
        let dropped = Dropped::new(name);
        {
            let mut state = self.lock();
            state.generation += 1;
            state.dropping.push(dropped.clone());
        }
        let dropping = Dropping {
            fence: Arc::clone(self),
            dropped,
        };
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let busy = self
                .lock()
                .appending
                .keys()
                .any(|key| dropping.dropped.covers(key));
            if !busy {
                return dropping;
            }
            changed.await;
        }
    }
}

impl Drop for Appending {
    fn drop(&mut self) {
        let mut state = self.fence.lock();
        if let Some(count) = state.appending.get_mut(&self.key) {
            *count -= 1;
            if *count == 0 {
                state.appending.remove(&self.key);
            }
        }
        drop(state);
        self.fence.changed.notify_waiters();
        self.fence.dropped_notify.notify_one();
    }
}

impl Drop for Dropping {
    fn drop(&mut self) {
        let mut state = self.fence.lock();
        if let Some(index) = state.dropping.iter().position(|d| *d == self.dropped) {
            state.dropping.swap_remove(index);
        }
        state.generation += 1;
        drop(state);
        self.fence.changed.notify_waiters();
        self.fence.dropped_notify.notify_one();
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn name(table: Option<&str>) -> DroppedName {
        DroppedName {
            catalog: "local".to_string(),
            database: vec!["Default".to_string()],
            table: table.map(str::to_string),
        }
    }

    fn table(name: &str) -> Vec<String> {
        vec!["local".to_string(), "default".to_string(), name.to_string()]
    }

    #[tokio::test]
    async fn a_drop_waits_for_the_appends_under_way_and_holds_back_new_ones() {
        let fence = Arc::new(DropFence::default());
        let generation = fence.generation();
        let appending = fence.enter(&table("t"), generation).unwrap();
        let other = fence.enter(&table("u"), generation).unwrap();
        let drop_started = tokio::spawn({
            let fence = Arc::clone(&fence);
            async move { fence.dropping(&name(Some("T"))).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!drop_started.is_finished());
        // An append whose table was looked up before the drop started looks again.
        assert!(fence.enter(&table("u"), generation).is_none());
        drop(appending);
        let dropping = drop_started.await.unwrap();
        // The drop does not wait for the appends to other tables.
        drop(other);
        let generation = fence.generation();
        assert!(fence.enter(&table("t"), generation).is_none());
        assert!(fence.enter(&table("u"), generation).is_some());
        let settled = tokio::spawn({
            let fence = Arc::clone(&fence);
            async move { fence.settled(&table("t")).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!settled.is_finished());
        drop(dropping);
        settled.await.unwrap();
        assert!(fence.enter(&table("t"), generation).is_none());
        assert!(fence.enter(&table("t"), fence.generation()).is_some());
    }

    #[tokio::test]
    async fn a_dropped_database_covers_its_tables() {
        let fence = Arc::new(DropFence::default());
        let dropping = fence.dropping(&name(None)).await;
        let generation = fence.generation();
        assert!(fence.enter(&table("t"), generation).is_none());
        let elsewhere = vec!["local".to_string(), "other".to_string(), "t".to_string()];
        assert!(fence.enter(&elsewhere, generation).is_some());
        drop(dropping);
        assert!(fence.enter(&table("t"), fence.generation()).is_some());
    }
}
