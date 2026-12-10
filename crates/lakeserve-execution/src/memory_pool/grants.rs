//! The memory that queries were admitted with, as the server's pool charges it.
//!
//! A query admitted on memory holds a [`Grant`] in its pool: what it is expected to hold at its
//! peak, in bytes as the allocator counts them. Until the query held its grant at some point, the
//! server counts it as holding its grant: [`ServerMemoryPool::free`] is what the budget leaves
//! beyond what the process uses and beyond what granted queries have yet to grow into, so that a
//! query that starts does not see as free the memory that those that run are about to take. A
//! query's peak can come long after it starts, as a hash table grows while its input is read.
//! Once a query held its grant, it counts as what it holds, as the memory shows it: queries hold
//! their peaks for a small part of their runs and rarely all at once, so charging each its grant
//! until it ends would leave idle what it gave back, which others could run in. A query that
//! never holds its grant, as one whose need was too large, keeps the rest counted until it ends,
//! and its plan's need falls with each such run.
//!
//! What the process holds beyond the allocator's count, its slack, counts as used in the room
//! already, and it grows with what queries allocate: the allocator keeps memory beside each byte
//! it counts, more as more threads allocate at once. So what is free is in bytes a new query may
//! allocate, with the slack it would bring in the proportion the allocator keeps beside all it
//! counts, at most as much again: a need, in bytes as the allocator counts them, compares with it
//! as it is. That proportion rises at once and falls by half every [`SLACK_HALF_LIFE`]: it drops
//! for a moment as a large query frees what it held and the next ones have yet to allocate, and
//! queries that start in that moment would find the slack back as they grow together.
//!
//! A query that runs again here, as after losing a worker, holds the same grant in the pool of
//! each run: while both pools live, the grant counts once, against what both hold. Once the last
//! pool of a grant ends, the server leaves an [`Ended`] with what each held at most, for whoever
//! admitted the query to take ([`ServerMemoryPool::take_ended`]). What free memory, the grants
//! held and the grants ended are, is plain data that a process can send to the one that admits
//! its queries.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use datafusion::execution::memory_pool::MemoryLimit;
use lakeserve_common_datafusion::session::policy::Grant;

use super::{QueryMemoryPool, ServerMemoryPool};

/// The ended grants a pool keeps for whoever takes them; the oldest are forgotten first.
const KEPT_ENDED: usize = 4096;
/// How long the proportion of slack that [`ServerMemoryPool::free`] counts takes to fall by half
/// once the allocator keeps less.
pub const SLACK_HALF_LIFE: Duration = Duration::from_secs(10);

/// A query that held a grant ended in this process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ended {
    /// The grant's identity.
    pub id: u64,
    /// The most the query held here at once: what it allocated or what its pool reserved,
    /// whichever was more.
    pub peak: usize,
    /// Whether the query held all it would have: it was not refused memory, as its operators
    /// spill or fail for, asked to give memory back for others, or cancelled for memory. A peak
    /// that is not clean is less than what the query would have held.
    pub clean: bool,
}

/// The grants that pools hold, and those that ended that no one took yet.
#[derive(Debug, Default)]
pub(super) struct Book {
    /// By grant: how many pools hold it, and what those that ended held.
    live: HashMap<u64, (usize, Ended)>,
    /// Oldest first.
    ended: VecDeque<Ended>,
    /// The proportion of slack beside each byte the allocator counts that [`ServerMemoryPool::free`]
    /// last counted, and when.
    slack: Option<(f64, Instant)>,
}

impl ServerMemoryPool {
    /// What the budget leaves for queries to start with: what of its room a query may allocate
    /// with the slack it brings, less what each grant has yet to grow into beyond the most its
    /// pools held, which brings its slack too; `None` without a budget.
    pub fn free(&self) -> Option<usize> {
        let room = self.room()?;
        // By grant: its bytes, what its pools hold now and the most one of them held.
        let mut grants: HashMap<u64, (usize, usize, usize)> = HashMap::new();
        for query in self.running_queries() {
            let Some(grant) = query.grant else {
                continue;
            };
            let bytes = usize::try_from(grant.bytes).unwrap_or(usize::MAX);
            let (_, held, peak) = grants.entry(grant.id).or_insert((bytes, 0, 0));
            *held = held.saturating_add(query.held());
            *peak = (*peak).max(query.memory.peak());
        }
        let outstanding = grants
            .into_values()
            .map(|(grant, held, peak)| grant.saturating_sub(held.max(peak)))
            .fold(0, usize::saturating_add);
        let ratio = self.slack_ratio(Instant::now());
        Some(without_slack(room, ratio).saturating_sub(outstanding))
    }

    /// The grants of the queries that run, each once.
    pub fn grants(&self) -> Vec<Grant> {
        let mut grants: Vec<Grant> = self
            .running_queries()
            .iter()
            .filter_map(|query| query.grant)
            .collect();
        grants.sort_unstable_by_key(|grant| grant.id);
        grants.dedup_by_key(|grant| grant.id);
        grants
    }

    /// What queries may hold together, if it is bounded.
    #[expect(
        clippy::disallowed_methods,
        reason = "a pool reads the limit of the pool it wraps"
    )]
    pub fn budget(&self) -> Option<usize> {
        match self.inner.memory_limit() {
            MemoryLimit::Finite(total) => Some(total),
            _ => None,
        }
    }

    /// The grants that ended since they were last taken, oldest first.
    pub fn take_ended(&self) -> Vec<Ended> {
        self.book().ended.drain(..).collect()
    }

    fn book(&self) -> std::sync::MutexGuard<'_, Book> {
        self.grants.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Notes that a pool holds the grant `id`.
    pub(super) fn grant_started(&self, id: u64) {
        let clean = Ended {
            id,
            peak: 0,
            clean: true,
        };
        self.book().live.entry(id).or_insert((0, clean)).0 += 1;
    }

    /// Notes that a pool of the grant `pool.id` ended, which held `pool`: the grant ends with the
    /// last of its pools.
    fn grant_ended(&self, pool: Ended) {
        let mut book = self.book();
        let Some((pools, ended)) = book.live.get_mut(&pool.id) else {
            return;
        };
        ended.peak = ended.peak.max(pool.peak);
        ended.clean &= pool.clean;
        *pools = pools.saturating_sub(1);
        if *pools > 0 {
            return;
        }
        let ended = *ended;
        book.live.remove(&pool.id);
        if book.ended.len() >= KEPT_ENDED {
            book.ended.pop_front();
        }
        book.ended.push_back(ended);
    }
}

impl ServerMemoryPool {
    /// The proportion of slack beside each byte the allocator counts that what is free counts at
    /// `now`: the proportion now, or the one counted last if more, less half for each
    /// [`SLACK_HALF_LIFE`] since.
    fn slack_ratio(&self, now: Instant) -> f64 {
        let current = ratio_of(self.slack());
        let mut book = self.book();
        let decayed = book.slack.map_or(0.0, |(ratio, at)| {
            let halves =
                now.saturating_duration_since(at).as_secs_f64() / SLACK_HALF_LIFE.as_secs_f64();
            ratio * 0.5f64.powf(halves)
        });
        let ratio = current.max(decayed);
        book.slack = Some((ratio, now));
        ratio
    }
}

/// The slack beside each byte the allocator counts, of what it keeps beside all it counts, at
/// most one.
fn ratio_of((slack, allocated): (usize, usize)) -> f64 {
    let allocated = allocated.max(1);
    slack.min(allocated) as f64 / allocated as f64
}

/// What of `bytes` a query may allocate, with `ratio` of slack beside each byte it allocates.
fn without_slack(bytes: usize, ratio: f64) -> usize {
    (bytes as f64 / (1.0 + ratio)) as usize
}

impl QueryMemoryPool {
    /// Leaves what the query held, if it holds a grant, as it ends.
    pub(super) fn end_grant(&self) {
        let Some(grant) = self.grant else {
            return;
        };
        self.server.grant_ended(Ended {
            id: grant.id,
            peak: self.memory.peak(),
            clean: !self.short.load(Ordering::Relaxed) && !self.memory.is_cancelled(),
        });
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
    use lakeserve_memory::QueryMemory;

    use super::*;
    use crate::memory_pool::{Held, MemoryArbiter};

    /// A budget of `budget` bytes of which the process uses what queries reserve and `slack`
    /// beyond them.
    struct Budget {
        budget: usize,
        slack: AtomicUsize,
    }

    impl MemoryArbiter for Arc<Budget> {
        fn admit(&self, held: Held, additional: usize, _can_spill: bool) -> bool {
            held.reserved + additional <= self.budget
        }

        fn light_allowance(&self) -> usize {
            0
        }

        fn room(&self, held: Held) -> Option<usize> {
            let used = held.reserved + self.slack.load(Ordering::Relaxed);
            Some(self.budget.saturating_sub(used))
        }
    }

    fn server(budget: usize) -> (Arc<ServerMemoryPool>, Arc<Budget>) {
        let arbiter = Arc::new(Budget {
            budget,
            slack: AtomicUsize::new(0),
        });
        let server = Arc::new(ServerMemoryPool::new(
            Arc::new(GreedyMemoryPool::new(budget)),
            budget / 4,
            Some(Box::new(Arc::clone(&arbiter))),
        ));
        (server, arbiter)
    }

    fn granted(server: &Arc<ServerMemoryPool>, id: u64, bytes: u64) -> Arc<dyn MemoryPool> {
        QueryMemoryPool::granted(Arc::clone(server), QueryMemory::new(), Grant { id, bytes })
    }

    #[test]
    fn a_granted_query_counts_as_holding_its_grant_until_it_held_it() {
        let (server, _) = server(1000);
        assert_eq!(server.free(), Some(1000));
        let pool = granted(&server, 1, 400);
        let operator = MemoryConsumer::new("join").register(&pool);
        // A query that has yet to reach its peak keeps its grant counted.
        assert_eq!(server.free(), Some(600));
        operator.try_grow(100).unwrap();
        assert_eq!(server.free(), Some(600));
        operator.try_grow(300).unwrap();
        assert_eq!(server.free(), Some(600));
        // Beyond its grant, what it holds counts.
        operator.try_grow(200).unwrap();
        assert_eq!(server.free(), Some(400));
        // Once it held its grant, what it gives back is free: its peak passed.
        operator.shrink(500);
        assert_eq!(server.free(), Some(900));
        operator.try_grow(500).unwrap();
        // A query without a grant counts as what it holds.
        let ungranted = QueryMemoryPool::new(Arc::clone(&server), QueryMemory::new());
        let other = MemoryConsumer::new("sort").register(&(ungranted as Arc<dyn MemoryPool>));
        other.try_grow(100).unwrap();
        assert_eq!(server.free(), Some(300));
        assert_eq!(server.grants(), [Grant { id: 1, bytes: 400 }]);
        drop((operator, pool));
        assert!(server.grants().is_empty());
        assert_eq!(server.free(), Some(900));
    }

    #[test]
    fn what_is_free_leaves_room_for_the_slack_a_query_brings_at_most_as_much_again() {
        // No slack: all of it.
        assert_eq!(without_slack(900, ratio_of((0, 1000))), 900);
        // Half a byte beside each the allocator counts: two thirds of it.
        assert_eq!(without_slack(900, ratio_of((500, 1000))), 600);
        // More slack than the allocator counts: half of it.
        assert_eq!(without_slack(900, ratio_of((5000, 1000))), 450);
    }

    #[test]
    fn the_slack_counted_rises_at_once_and_falls_by_half_each_half_life() {
        /// An allocator that keeps what its `AtomicUsize` holds beside the 1000 bytes it counts.
        struct Keeps(Arc<AtomicUsize>);

        impl MemoryArbiter for Keeps {
            fn admit(&self, _: Held, _: usize, _: bool) -> bool {
                true
            }

            fn light_allowance(&self) -> usize {
                0
            }

            fn room(&self, _: Held) -> Option<usize> {
                Some(900)
            }

            fn slack(&self) -> (usize, usize) {
                (self.0.load(Ordering::Relaxed), 1000)
            }
        }

        let kept = Arc::new(AtomicUsize::new(1000));
        let server = ServerMemoryPool::new(
            Arc::new(GreedyMemoryPool::new(1000)),
            250,
            Some(Box::new(Keeps(Arc::clone(&kept)))),
        );
        let now = Instant::now();
        assert_eq!(server.slack_ratio(now), 1.0);
        // A large query freed what it held: the slack it leaves counts still, then half of it.
        kept.store(0, Ordering::Relaxed);
        assert_eq!(server.slack_ratio(now), 1.0);
        assert_eq!(server.slack_ratio(now + SLACK_HALF_LIFE), 0.5);
        // More slack counts at once.
        kept.store(800, Ordering::Relaxed);
        assert_eq!(server.slack_ratio(now + SLACK_HALF_LIFE), 0.8);
    }

    #[test]
    fn the_slack_the_room_counts_is_not_counted_again_in_a_grant() {
        let (server, budget) = server(1000);
        // The process holds 200 beyond what the allocator counts.
        budget.slack.store(200, Ordering::Relaxed);
        assert_eq!(server.free(), Some(800));
        let pool = granted(&server, 1, 400);
        let operator = MemoryConsumer::new("aggregate").register(&pool);
        operator.try_grow(100).unwrap();
        // The room shows the 100 it holds and the slack; the grant adds the 300 it has yet to take.
        assert_eq!(server.free(), Some(1000 - 200 - 100 - 300));
        operator.try_grow(300).unwrap();
        assert_eq!(server.free(), Some(400));
    }

    #[test]
    fn a_grant_not_yet_held_brings_its_slack_as_a_new_query_does() {
        let server = Arc::new(ServerMemoryPool::new(
            Arc::new(GreedyMemoryPool::new(1000)),
            250,
            Some(Box::new(Slack)),
        ));
        // Half a byte beside each the allocator counts: of a room of 900, 600 is free.
        assert_eq!(server.free(), Some(600));
        // A grant of 200 that holds nothing yet takes 200 of it, and its slack with it.
        let _pool = granted(&server, 1, 200);
        assert_eq!(server.free(), Some(400));
    }

    /// A room of 900, with half a byte of slack beside each the allocator counts.
    struct Slack;

    impl MemoryArbiter for Slack {
        fn admit(&self, _: Held, _: usize, _: bool) -> bool {
            true
        }

        fn light_allowance(&self) -> usize {
            0
        }

        fn room(&self, _: Held) -> Option<usize> {
            Some(900)
        }

        fn slack(&self) -> (usize, usize) {
            (500, 1000)
        }
    }

    #[test]
    fn a_grant_held_by_two_pools_counts_once_and_ends_with_the_last() {
        let (server, _) = server(1000);
        // A query runs again here while the pool of its first run lives.
        let first = granted(&server, 1, 400);
        let second = granted(&server, 1, 400);
        let a = MemoryConsumer::new("join").register(&first);
        let b = MemoryConsumer::new("join").register(&second);
        a.try_grow(100).unwrap();
        b.try_grow(200).unwrap();
        // The grant has 100 to take beyond what both hold.
        assert_eq!(server.free(), Some(1000 - 300 - 100));
        assert_eq!(server.grants(), [Grant { id: 1, bytes: 400 }]);
        drop((a, first));
        assert!(server.take_ended().is_empty());
        drop((b, second));
        assert_eq!(
            server.take_ended(),
            [Ended {
                id: 1,
                peak: 200,
                clean: true
            }]
        );
    }

    #[test]
    fn an_ended_grant_reports_its_peak_and_whether_it_held_all_it_would_have() {
        let (server, _) = server(1000);
        let pool = granted(&server, 1, 100);
        let operator = MemoryConsumer::new("aggregate").register(&pool);
        operator.try_grow(300).unwrap();
        operator.shrink(200);
        drop((operator, pool));
        // A pool without a grant leaves nothing.
        drop(QueryMemoryPool::new(
            Arc::clone(&server),
            QueryMemory::new(),
        ));
        assert_eq!(
            server.take_ended(),
            [Ended {
                id: 1,
                peak: 300,
                clean: true
            }]
        );
        assert!(server.take_ended().is_empty());

        // A query refused memory spilled or failed for it: what it held is less than it needs.
        let pool = granted(&server, 2, 100);
        let operator = MemoryConsumer::new("sort")
            .with_can_spill(true)
            .register(&pool);
        operator.try_grow(900).unwrap();
        assert!(operator.try_grow(200).is_err());
        drop((operator, pool));
        // So is one the server cancelled.
        let memory = QueryMemory::new();
        let pool = QueryMemoryPool::granted(
            Arc::clone(&server),
            Arc::clone(&memory),
            Grant { id: 3, bytes: 100 },
        );
        assert!(memory.cancel());
        drop(pool);
        let ended = server.take_ended();
        assert_eq!(
            ended.iter().map(|e| (e.id, e.clean)).collect::<Vec<_>>(),
            [(2, false), (3, false)]
        );
    }
}
