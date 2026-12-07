//! Tells the rest of the server of the commits that this process makes to Iceberg tables.
//!
//! Every session of a server carries the server's [`CommitObservers`] on its configuration.
//! A write's commit and a procedure that commits call it once their commit is in the table, so
//! that what follows commits, such as the scheduler of table maintenance, learns of them
//! without reading the table.

use std::fmt;
use std::sync::{Arc, PoisonError, RwLock, Weak};

use datafusion::prelude::SessionConfig;
use lakeserve_catalog::manager::CatalogManager;

/// What a commit was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableCommitKind {
    /// A write of rows: an `INSERT`, `UPDATE`, `DELETE` or `MERGE`, or the first snapshot of
    /// a new table.
    Write,
    /// `rewrite_data_files`: the same rows in other files.
    Rewrite,
    /// A procedure that changed the table's metadata and no data file: snapshot expiry, a
    /// manifest rewrite, a rollback, statistics.
    Metadata,
}

/// A commit that this process made to an Iceberg table.
#[derive(Debug, Clone, Copy)]
pub struct TableCommit<'a> {
    /// The table as its catalog names it: the catalog, the levels of its database and the
    /// table. `None` for a table that is written by its path.
    pub table: Option<&'a [String]>,
    /// The table's location.
    pub location: &'a str,
    pub kind: TableCommitKind,
    /// The data files the commit added, and their bytes.
    pub added_data_files: u64,
    pub added_data_bytes: u64,
    /// The delete files the commit added.
    pub added_delete_files: u64,
    /// The session that made the commit.
    pub session_id: &'a str,
}

/// Learns of the commits of a server. It is called on the task that committed, after the commit:
/// it must return quickly and must not block.
pub trait CommitObserver: Send + Sync {
    fn committed(&self, commit: &TableCommit<'_>);
}

/// The observers of a server's commits: an extension of the configuration of each of its
/// sessions. An observer is held weakly and is forgotten once it is dropped.
#[derive(Default)]
pub struct CommitObservers {
    observers: RwLock<Vec<Weak<dyn CommitObserver>>>,
}

impl fmt::Debug for CommitObservers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let observers = self
            .observers
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .len();
        f.debug_struct("CommitObservers")
            .field("observers", &observers)
            .finish()
    }
}

impl CommitObservers {
    /// The observers of the session `config`, if its server has any.
    pub fn of(config: &SessionConfig) -> Option<Arc<Self>> {
        config.get_extension::<Self>()
    }

    /// Adds an observer of every later commit, for as long as the caller keeps it.
    pub fn add(&self, observer: &Arc<dyn CommitObserver>) {
        let mut observers = self
            .observers
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        observers.retain(|known| known.strong_count() > 0);
        observers.push(Arc::downgrade(observer));
    }

    /// Tells the observers of a commit.
    pub fn committed(&self, commit: &TableCommit<'_>) {
        let observers = self
            .observers
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        for observer in observers.iter().filter_map(Weak::upgrade) {
            observer.committed(commit);
        }
    }

    /// Tells the observers of the session `config`, if any, of a commit.
    pub(crate) fn notify(config: &SessionConfig, commit: &TableCommit<'_>) {
        if let Some(observers) = Self::of(config) {
            observers.committed(commit);
        }
    }
}

/// `table`, which a statement of the session names as it likes, with its catalog and its
/// database: the session resolves it as it does to commit. The name as it is given where the
/// session cannot tell.
pub(crate) fn qualified(config: &SessionConfig, table: &[String]) -> Vec<String> {
    let resolve = || {
        let manager = config.get_extension::<CatalogManager>()?;
        let catalog = manager.default_catalog().ok()?;
        let reference = manager
            .resolve_table_reference_with_default_catalog(&catalog, table)
            .ok()?;
        Some(reference.name())
    };
    resolve().unwrap_or_else(|| table.to_vec())
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    /// A commit as an observer saw it: the table, the kind, the files and bytes it added.
    type Told = (Option<Vec<String>>, TableCommitKind, u64, u64);

    #[derive(Default)]
    struct Seen(Mutex<Vec<Told>>);

    impl CommitObserver for Seen {
        fn committed(&self, commit: &TableCommit<'_>) {
            self.0.lock().unwrap_or_else(PoisonError::into_inner).push((
                commit.table.map(<[String]>::to_vec),
                commit.kind,
                commit.added_data_files,
                commit.added_data_bytes,
            ));
        }
    }

    #[test]
    fn observers_of_a_session_are_told_until_they_are_dropped() {
        let observers = Arc::new(CommitObservers::default());
        let config = SessionConfig::new().with_extension(Arc::clone(&observers));
        let seen = Arc::new(Seen::default());
        let observer: Arc<dyn CommitObserver> = seen.clone();
        observers.add(&observer);
        let table = ["local".to_string(), "db".to_string(), "t".to_string()];
        let commit = TableCommit {
            table: Some(&table),
            location: "file:///warehouse/db/t",
            kind: TableCommitKind::Write,
            added_data_files: 2,
            added_data_bytes: 300,
            added_delete_files: 0,
            session_id: "s",
        };
        CommitObservers::notify(&config, &commit);
        CommitObservers::notify(&SessionConfig::new(), &commit);
        let told = |seen: &Seen| {
            seen.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        };
        assert_eq!(
            told(&seen),
            vec![(Some(table.to_vec()), TableCommitKind::Write, 2, 300)]
        );

        drop(observer);
        drop(seen);
        CommitObservers::notify(&config, &commit);
        let other = Arc::new(Seen::default());
        let observer: Arc<dyn CommitObserver> = other.clone();
        observers.add(&observer);
        assert_eq!(format!("{observers:?}"), "CommitObservers { observers: 1 }");
        CommitObservers::notify(&config, &commit);
        assert_eq!(told(&other).len(), 1);
    }
}
