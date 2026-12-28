//! The memory grants of the coordinators' queries on this worker, and what the worker reports of
//! its memory to each coordinator.
//!
//! Each coordinator numbers its own grants, so two can send the same id. The worker's pool holds
//! each grant under an id of the worker's, and the worker keeps which coordinator's grant each is:
//! a coordinator is told only of the grants of its own queries, held or ended, while what is free
//! counts every coordinator's. Report available memory from the first heartbeat so an idle
//! worker can compete with workers already known to fit a grant.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use lakeserve_common_datafusion::session::policy::Grant;
use lakeserve_execution::memory_pool::{Ended, ServerMemoryPool};
use lakeserve_mesh::proto::{EndedGrant, WorkerMemory};

/// The ended grants the worker keeps for each coordinator until its next report; the oldest are
/// forgotten first, as for a coordinator that does not take them.
const KEPT_ENDED: usize = 4096;

/// A report's memory moved enough to send at once when what is free or the room changed by more
/// than this share of the budget.
const MOVED_DIVISOR: u64 = 64;

/// The grants of the coordinators' queries that the worker's pool holds or held.
pub(super) struct WorkerGrants {
    /// The worker's pool, if it has one.
    server: Option<Arc<ServerMemoryPool>>,
    book: Mutex<Book>,
}

#[derive(Default)]
struct Book {
    /// The worker's id of the last grant it holds.
    last: u64,
    /// The coordinator of each grant the pool holds, and the coordinator's id of it, by the
    /// worker's.
    owners: HashMap<u64, (Arc<str>, u64)>,
    /// The grants that ended, by coordinator, with the coordinator's ids, until reported.
    ended: HashMap<Arc<str>, VecDeque<Ended>>,
}

impl WorkerGrants {
    pub(super) fn new(server: Option<Arc<ServerMemoryPool>>) -> Self {
        Self {
            server,
            book: Mutex::default(),
        }
    }

    fn book(&self) -> MutexGuard<'_, Book> {
        self.book.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The grant that the worker's pool holds for `coordinator`'s `grant`, under an id of the
    /// worker's; `None` if the worker's memory has no budget to charge it to.
    pub(super) fn register(&self, coordinator: &str, grant: Grant) -> Option<Grant> {
        self.server.as_ref()?.budget()?;
        let mut book = self.book();
        book.last += 1;
        let id = book.last;
        let coordinator: Arc<str> = Arc::from(coordinator);
        book.owners.insert(id, (coordinator, grant.id));
        Some(Grant {
            id,
            bytes: grant.bytes,
        })
    }

    /// Forgets `grant`, which [`Self::register`] returned, whose query's pool was never created.
    pub(super) fn forget(&self, grant: Grant) {
        self.book().owners.remove(&grant.id);
    }

    /// Whether the worker's memory has a budget to report.
    pub(super) fn budgeted(&self) -> bool {
        self.server
            .as_ref()
            .and_then(|server| server.budget())
            .is_some()
    }

    /// The worker's memory as `coordinator` is told of it, with the grants of its queries that
    /// ended and that it was not told of yet ([`Self::told`]); `None` if the worker's memory has
    /// no budget. Read held grants before free memory. A grant that starts between the two
    /// counts against free memory at most twice and never goes uncounted.
    pub(super) fn report(&self, coordinator: &str) -> Option<WorkerMemory> {
        let server = self.server.as_ref()?;
        let budget = server.budget()?;
        let held = server.grants();
        let free = server.free()?;
        let room = server.room()?.max(free);
        let mut book = self.book();
        let book = &mut *book;
        for ended in server.take_ended() {
            let Some((owner, id)) = book.owners.remove(&ended.id) else {
                continue;
            };
            let kept = book.ended.entry(owner).or_default();
            if kept.len() >= KEPT_ENDED {
                kept.pop_front();
            }
            kept.push_back(Ended { id, ..ended });
        }
        let mut grants: Vec<u64> = held
            .iter()
            .filter_map(|grant| book.owners.get(&grant.id))
            .filter(|(owner, _)| **owner == *coordinator)
            .map(|(_, id)| *id)
            .collect();
        grants.sort_unstable();
        let ended = book.ended.get(coordinator).cloned().unwrap_or_default();
        let ended = ended.into_iter().map(|ended| EndedGrant {
            id: ended.id,
            peak: ended.peak as u64,
            clean: ended.clean,
        });
        Some(WorkerMemory {
            free: free as u64,
            room: room as u64,
            budget: budget as u64,
            query_floor: server.query_floor() as u64,
            light_bytes: server.light_bytes() as u64,
            grants,
            ended: ended.collect(),
        })
    }
}

impl WorkerGrants {
    /// Forgets the first `count` ended grants of `coordinator`'s queries, which a report it was
    /// sent told it of.
    pub(super) fn told(&self, coordinator: &str, count: usize) {
        let mut book = self.book();
        if let Some(ended) = book.ended.get_mut(coordinator) {
            ended.drain(..count.min(ended.len()));
            if ended.is_empty() {
                book.ended.remove(coordinator);
            }
        }
    }
}

/// Whether the memory a coordinator was last told of, `last`, moved enough by `now` to tell it at
/// once: a grant of its queries started or ended, or what is free or the room changed by more than
/// a 64th of the budget. A smaller change waits for the report a second brings.
pub(super) fn moved(last: &WorkerMemory, now: &WorkerMemory) -> bool {
    let step = now.budget / MOVED_DIVISOR;
    !now.ended.is_empty()
        || now.grants != last.grants
        || now.free.abs_diff(last.free) > step
        || now.room.abs_diff(last.room) > step
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};
    use lakeserve_execution::memory_pool::QueryMemoryPool;
    use lakeserve_memory::QueryMemory;

    use super::*;
    use crate::test::server_pool as server;

    /// The pool of a query of `server` that holds `grant` and has reserved `bytes`.
    fn query(server: &Arc<ServerMemoryPool>, grant: Grant, bytes: usize) -> Arc<dyn MemoryPool> {
        let pool: Arc<dyn MemoryPool> =
            QueryMemoryPool::granted(Arc::clone(server), QueryMemory::new(), grant);
        let reservation = MemoryConsumer::new("aggregate").register(&pool);
        reservation.try_grow(bytes).unwrap();
        // The query's peak stays once its reservation is freed.
        drop(reservation);
        pool
    }

    #[test]
    fn each_coordinator_is_told_of_the_grants_of_its_own_queries() {
        let server = server(1000);
        let grants = WorkerGrants::new(Some(Arc::clone(&server)));
        let idle = grants.report("c").unwrap();
        assert_eq!((idle.free, idle.budget), (1000, 1000));
        assert!(idle.grants.is_empty() && idle.ended.is_empty());
        // Both coordinators number their grants from one.
        let grant = |bytes| Grant { id: 1, bytes };
        let a = grants.register("a", grant(300)).unwrap();
        let b = grants.register("b", grant(200)).unwrap();
        assert_ne!(a.id, b.id);
        let of_a = query(&server, a, 100);
        let of_b = query(&server, b, 150);
        let report = grants.report("a").unwrap();
        // Free counts what both coordinators' grants have yet to take beyond what their queries
        // held at most, 200 and 50; each is told of its own.
        assert_eq!((report.free, report.budget), (750, 1000));
        assert_eq!(report.grants, [1]);
        assert_eq!(grants.report("b").unwrap().grants, [1]);
        // A new coordinator sees available capacity but no other coordinator's grants.
        let fresh = grants.report("c").unwrap();
        assert_eq!(fresh.free, report.free);
        assert!(fresh.grants.is_empty() && fresh.ended.is_empty());

        drop(of_b);
        // Coordinator a is not told of b's grant, which b is told of once.
        let report = grants.report("a").unwrap();
        assert_eq!((report.grants, report.ended), (vec![1], vec![]));
        let ended = EndedGrant {
            id: 1,
            peak: 150,
            clean: true,
        };
        // Until a report that was sent told b of it, every report does.
        let report = grants.report("b").unwrap();
        assert_eq!((report.grants, report.ended.clone()), (vec![], vec![ended]));
        assert_eq!(grants.report("b").unwrap().ended, [ended]);
        grants.told("b", report.ended.len());
        assert!(grants.report("b").unwrap().ended.is_empty());
        drop(of_a);
        let report = grants.report("a").unwrap();
        assert_eq!(report.ended, [EndedGrant { peak: 100, ..ended }]);
        assert_eq!(report.free, 1000);
    }

    #[test]
    fn a_worker_without_a_budget_holds_no_grant_and_reports_no_memory() {
        let unbounded = Arc::new(ServerMemoryPool::new(
            Arc::new(UnboundedMemoryPool::default()),
            1 << 20,
            None,
        ));
        for grants in [WorkerGrants::new(None), WorkerGrants::new(Some(unbounded))] {
            assert!(grants.register("a", Grant { id: 1, bytes: 1 }).is_none());
            assert!(grants.report("a").is_none());
        }
    }

    #[test]
    fn a_report_goes_at_once_when_grants_start_or_end_or_memory_moves_a_64th_of_the_budget() {
        let last = WorkerMemory {
            free: 6400,
            room: 6400,
            budget: 6400,
            grants: vec![1],
            ..WorkerMemory::default()
        };
        assert!(!moved(&last, &last));
        let now = |change: fn(&mut WorkerMemory)| {
            let mut now = last.clone();
            change(&mut now);
            moved(&last, &now)
        };
        assert!(!now(|m| m.free -= 100));
        assert!(now(|m| m.free -= 101));
        assert!(!now(|m| m.room += 100));
        assert!(now(|m| m.room -= 101));
        assert!(now(|m| m.grants.push(2)));
        assert!(now(|m| m.grants.clear()));
        assert!(now(|m| {
            m.ended.push(EndedGrant {
                id: 1,
                ..EndedGrant::default()
            })
        }));
    }
}
