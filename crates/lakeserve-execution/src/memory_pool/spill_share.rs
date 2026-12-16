//! The pool that bounds a server's queries: what the operators of all queries hold stays within
//! its size, and an operator that can spill and would take it past is refused, which makes it
//! spill. Operators that can spill do not keep one that cannot out: it is refused only once those
//! that cannot spill hold the pool, and those that can are refused on their next request, and
//! spill. Fairness between queries is the query pools': each heavy query is bounded to its share
//! (see [`QueryMemoryPool`](super::QueryMemoryPool)), and within the pool an operator at work, an
//! aggregation or a join's build, may take whatever is free, unlike DataFusion's
//! `FairSpillPool`, which gives every operator that can spill an equal part of the room, whether
//! it holds memory or not.
//!
//! Every operator of every query grows and shrinks here, often once a batch, so the pool has no
//! lock of its own: what all reservations hold is an atomic, from which growth takes its bytes
//! with a compare-and-swap, so that the pool never holds more than its size but by
//! [`MemoryPool::grow`], which cannot fail. What each consumer holds, through all its
//! reservations, is kept in a shard of a registry under that shard's lock, for the reports of
//! what holds the pool.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use datafusion::common::{DataFusionError, Result, resources_datafusion_err};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, human_readable_size,
};

/// A pool of `size` bytes that operators that can spill take from until the queries hold all of it,
/// and that operators that cannot spill take from until they hold all of it.
#[derive(Debug)]
pub struct SpillSharePool {
    size: usize,
    /// What all reservations hold.
    used: Padded<AtomicUsize>,
    /// What the reservations of operators that cannot spill hold.
    unspillable: Padded<AtomicUsize>,
    /// The consumers that can spill and hold memory.
    holders: Padded<AtomicUsize>,
    /// What each consumer holds, by its id; a power of two of shards.
    shards: Box<[Shard]>,
}

/// A shard of the registry of what consumers hold.
type Shard = Padded<Mutex<HashMap<usize, Held>>>;

/// A value on a cache line of its own.
#[derive(Debug, Default)]
#[repr(align(128))]
struct Padded<T>(T);

#[derive(Debug)]
struct Held {
    name: String,
    can_spill: bool,
    bytes: usize,
}

impl Held {
    fn of(consumer: &MemoryConsumer) -> Self {
        Self {
            name: consumer.name().to_string(),
            can_spill: consumer.can_spill(),
            bytes: 0,
        }
    }
}

impl SpillSharePool {
    #[expect(
        clippy::disallowed_methods,
        reason = "spill space is shared among the cores of this process"
    )]
    pub fn new(size: usize) -> Self {
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        Self::with_shards(size, 4 * cores)
    }

    fn with_shards(size: usize, shards: usize) -> Self {
        Self {
            size,
            used: Padded::default(),
            unspillable: Padded::default(),
            holders: Padded::default(),
            shards: (0..shards.next_power_of_two())
                .map(|_| Padded::default())
                .collect(),
        }
    }

    fn shard(&self, id: usize) -> MutexGuard<'_, HashMap<usize, Held>> {
        lock(&self.shards[id & (self.shards.len() - 1)].0)
    }

    /// Counts `additional` bytes more for `held`, which the caller holds the shard's lock of, and
    /// whose bytes `used` counts already.
    fn count(&self, held: &mut Held, additional: usize) {
        if held.can_spill {
            if held.bytes == 0 && additional > 0 {
                self.holders.0.fetch_add(1, Ordering::Relaxed);
            }
        } else {
            self.unspillable.0.fetch_add(additional, Ordering::Relaxed);
        }
        held.bytes = held.bytes.saturating_add(additional);
    }

    fn refusal(
        &self,
        consumer: &MemoryConsumer,
        before: usize,
        additional: usize,
        used: usize,
    ) -> DataFusionError {
        if consumer.can_spill() {
            let unspillable = self.unspillable.0.load(Ordering::Relaxed).min(used);
            resources_datafusion_err!(
                "Failed to allocate additional {} for {} with {} already allocated for this \
                 reservation - operators that can spill hold {} of the {} they may",
                human_readable_size(additional),
                consumer.name(),
                human_readable_size(before),
                human_readable_size(used - unspillable),
                human_readable_size(self.size.saturating_sub(unspillable))
            )
        } else {
            resources_datafusion_err!(
                "Failed to allocate additional {} for {} with {} already allocated for this \
                 reservation - operators that cannot spill hold {} of the {} pool",
                human_readable_size(additional),
                consumer.name(),
                human_readable_size(before),
                human_readable_size(self.unspillable.0.load(Ordering::Relaxed)),
                human_readable_size(self.size)
            )
        }
    }

    /// The largest holders, as a report of what holds the pool.
    fn largest(&self, n: usize) -> String {
        let mut held: Vec<(usize, bool, String)> = Vec::with_capacity(n + 1);
        for shard in &self.shards {
            for entry in lock(&shard.0).values().filter(|held| held.bytes > 0) {
                if held.len() == n && held.last().is_some_and(|(b, ..)| *b >= entry.bytes) {
                    continue;
                }
                let at = held.partition_point(|(b, ..)| *b >= entry.bytes);
                held.insert(at, (entry.bytes, entry.can_spill, entry.name.clone()));
                held.truncate(n);
            }
        }
        held.iter()
            .map(|(bytes, can_spill, name)| {
                let fixed = if *can_spill { "" } else { " (cannot spill)" };
                format!("{name}{fixed} {}", human_readable_size(*bytes))
            })
            .collect::<Vec<_>>()
            .join(", ")
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

/// Subtracts `n` from `value`, which holds at least `n`.
fn sub(value: &AtomicUsize, n: usize) {
    let before = value.fetch_sub(n, Ordering::Relaxed);
    debug_assert!(before >= n, "{before} less {n}");
}

impl std::fmt::Display for SpillSharePool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let used = self.used.0.load(Ordering::Relaxed);
        let unspillable = self.unspillable.0.load(Ordering::Relaxed).min(used);
        write!(
            f,
            "SpillSharePool(size: {}, cannot spill: {}, can spill: {} in {} operators; largest: \
             {})",
            human_readable_size(self.size),
            human_readable_size(unspillable),
            human_readable_size(used - unspillable),
            self.holders.0.load(Ordering::Relaxed),
            self.largest(4)
        )
    }
}

impl MemoryPool for SpillSharePool {
    fn name(&self) -> &str {
        "spill_share"
    }

    fn register(&self, _consumer: &MemoryConsumer) {}

    fn unregister(&self, consumer: &MemoryConsumer) {
        // A consumer unregisters once all its reservations are dropped, which free what they hold.
        let Some(held) = self.shard(consumer.id()).remove(&consumer.id()) else {
            return;
        };
        debug_assert_eq!(held.bytes, 0, "{} unregistered holding memory", held.name);
        if held.bytes > 0 {
            if held.can_spill {
                sub(&self.holders.0, 1);
            } else {
                sub(&self.unspillable.0, held.bytes);
            }
            sub(&self.used.0, held.bytes);
        }
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        let consumer = reservation.consumer();
        self.used.0.fetch_add(additional, Ordering::Relaxed);
        let mut shard = self.shard(consumer.id());
        let held = shard
            .entry(consumer.id())
            .or_insert_with(|| Held::of(consumer));
        self.count(held, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        let consumer = reservation.consumer();
        if let Some(held) = self.shard(consumer.id()).get_mut(&consumer.id()) {
            debug_assert!(
                held.bytes >= shrink,
                "{} frees more than it holds",
                held.name
            );
            held.bytes = held.bytes.saturating_sub(shrink);
            if held.can_spill {
                if shrink > 0 && held.bytes == 0 {
                    sub(&self.holders.0, 1);
                }
            } else {
                sub(&self.unspillable.0, shrink);
            }
        }
        // What the pool holds falls last, so that it is never less than what consumers hold.
        sub(&self.used.0, shrink);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        let consumer = reservation.consumer();
        let mut shard = self.shard(consumer.id());
        let fits = |total: &AtomicUsize| {
            total.try_update(Ordering::Relaxed, Ordering::Relaxed, |held| {
                held.checked_add(additional)
                    .filter(|held| *held <= self.size)
            })
        };
        if consumer.can_spill() {
            // An operator that can spill takes from what is left of the whole pool.
            fits(&self.used.0)
                .map_err(|used| self.refusal(consumer, reservation.size(), additional, used))?;
        } else {
            // Operators that can spill do not keep one that cannot out: what they hold beyond
            // what it leaves them is refused on their next request, and they spill.
            fits(&self.unspillable.0)
                .map_err(|used| self.refusal(consumer, reservation.size(), additional, used))?;
            self.used.0.fetch_add(additional, Ordering::Relaxed);
        }
        let held = shard
            .entry(consumer.id())
            .or_insert_with(|| Held::of(consumer));
        if held.can_spill {
            self.count(held, additional);
        } else {
            held.bytes = held.bytes.saturating_add(additional);
        }
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.used.0.load(Ordering::Relaxed)
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.size)
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use super::*;

    const MIB: usize = 1 << 20;

    fn pool() -> Arc<dyn MemoryPool> {
        Arc::new(SpillSharePool::new(16 * MIB))
    }

    fn spilling(pool: &Arc<dyn MemoryPool>, name: &str) -> MemoryReservation {
        MemoryConsumer::new(name)
            .with_can_spill(true)
            .register(pool)
    }

    #[test]
    fn zero_growth_within_the_operator_floor_skips_the_consumer_registry() {
        use crate::memory_pool::{QueryMemoryPool, ServerMemoryPool};

        let inner = Arc::new(SpillSharePool::new(16 * MIB));
        let server = Arc::new(ServerMemoryPool::new(inner.clone(), 0, None));
        let pool: Arc<dyn MemoryPool> =
            QueryMemoryPool::new(server, lakeserve_memory::QueryMemory::new());
        let reservation = MemoryConsumer::new("aggregate").register(&pool);
        let id = reservation.consumer().id();
        reservation.try_grow(0).unwrap();
        assert!(!inner.shard(id).contains_key(&id));
        reservation.try_grow(8).unwrap();
        reservation.try_grow(0).unwrap();
        assert_eq!(inner.shard(id)[&id].bytes, 8);
        drop(reservation);
        assert!(inner.shard(id).is_empty());
    }

    #[test]
    fn an_operator_at_work_may_take_what_the_others_leave() {
        let pool = pool();
        let fixed = MemoryConsumer::new("join build").register(&pool);
        let (aggregate, _idle) = (spilling(&pool, "aggregate"), spilling(&pool, "sort"));
        fixed.try_grow(2 * MIB).unwrap();
        // The sort holds nothing, so it does not count.
        aggregate.try_grow(14 * MIB).unwrap();
        assert!(aggregate.try_grow(1).is_err());
        // Operators that can spill do not keep one that cannot out: what they hold beyond what it
        // leaves them is refused on their next request, and they spill.
        fixed.try_grow(MIB).unwrap();
        assert!(aggregate.try_grow(1).is_err());
        // Only operators that cannot spill fill the pool for one.
        assert!(fixed.try_grow(14 * MIB).is_err());
        aggregate.shrink(4 * MIB);
        fixed.try_grow(4 * MIB).unwrap();
        drop((aggregate, fixed));
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn operators_that_hold_little_leave_the_rest_of_their_part_to_the_others() {
        let pool = pool();
        let (big, other, small) = (
            spilling(&pool, "aggregate"),
            spilling(&pool, "sort"),
            spilling(&pool, "repartition"),
        );
        small.try_grow(MIB).unwrap();
        other.try_grow(5 * MIB).unwrap();
        // A third of 16 MiB each, but the repartition and the sort hold less: the aggregate may
        // take the 10 MiB they leave.
        big.try_grow(10 * MIB).unwrap();
        assert!(big.try_grow(1).is_err());
        // Once the aggregate has spilled some, the sort may grow past a third, to its level of
        // 8 MiB beside the aggregate's 7 MiB and the repartition's 1 MiB; no further.
        big.shrink(3 * MIB);
        assert!(other.try_grow(4 * MIB).is_err());
        other.try_grow(3 * MIB).unwrap();
        assert_eq!(pool.reserved(), 16 * MIB);
    }

    #[test]
    fn an_operator_that_holds_nothing_no_longer_counts() {
        let pool = pool();
        let (first, later) = (spilling(&pool, "first"), spilling(&pool, "later"));
        first.try_grow(8 * MIB).unwrap();
        later.try_grow(8 * MIB).unwrap();
        assert!(first.try_grow(1).is_err());
        later.free();
        first.try_grow(8 * MIB).unwrap();
        assert_eq!(pool.reserved(), 16 * MIB);
    }

    /// A source of pseudo-random numbers for the tests, without a dependency.
    struct Xorshift(u64);

    impl Xorshift {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n.max(1)
        }
    }

    /// A model of the pool with one lock over all, with its max-min level of what operators
    /// that can spill may grow to, an operator that cannot spill refused only once those that
    /// cannot spill hold the pool, and each consumer counted at what it holds through all its
    /// reservations: what the pool's decisions must agree with. Within the room, an operator's
    /// level is never below what it wants, as the others are counted at most at what they hold,
    /// so the level never refuses growth that fits: the pool decides by the room alone, as this
    /// does.
    #[derive(Default)]
    struct Oracle {
        unspillable: usize,
        spillable: usize,
        held: std::collections::HashMap<usize, (bool, usize)>,
    }

    impl Oracle {
        fn holders(&self) -> usize {
            self.held
                .values()
                .filter(|(spill, b)| *spill && *b > 0)
                .count()
        }

        /// The model's level, by its fixed point.
        fn level(&self, room: usize, me: usize) -> (usize, usize) {
            let others: Vec<usize> = self
                .held
                .iter()
                .filter(|(id, (spill, b))| **id != me && *spill && *b > 0)
                .map(|(_, (_, b))| *b)
                .collect();
            let count = others.len();
            let mut level = room / (count + 1);
            loop {
                let (below, below_bytes) = others
                    .iter()
                    .filter(|b| **b < level)
                    .fold((0, 0), |(n, sum), b| (n + 1, sum + b));
                let next = room.saturating_sub(below_bytes) / (count + 1 - below);
                if next <= level {
                    return (level, count);
                }
                level = next;
            }
        }

        /// Whether the model lets `id` grow by `additional`.
        fn try_grow(&mut self, size: usize, id: usize, spill: bool, additional: usize) -> bool {
            let before = self.held.get(&id).map_or(0, |(_, b)| *b);
            let wanted = before + additional;
            let fits = if spill {
                let room = size.saturating_sub(self.unspillable);
                let parts = self.holders() + usize::from(before == 0);
                let fair = wanted <= room / parts.max(1) || wanted <= self.level(room, id).0;
                self.spillable + additional <= room && fair
            } else {
                self.unspillable + additional <= size
            };
            if fits {
                if spill {
                    self.spillable += additional;
                } else {
                    self.unspillable += additional;
                }
                self.held.entry(id).or_insert((spill, 0)).1 += additional;
            }
            fits
        }

        fn shrink(&mut self, id: usize, bytes: usize) {
            let Some(entry) = self.held.get_mut(&id) else {
                assert_eq!(bytes, 0);
                return;
            };
            entry.1 -= bytes;
            if entry.0 {
                self.spillable -= bytes;
            } else {
                self.unspillable -= bytes;
            }
        }
    }

    /// The pool decides as the pool under one lock, with its levels, did.
    #[test]
    fn the_pool_decides_as_the_pool_under_one_lock_did() {
        let size = 64 * MIB;
        for seed in 1..=500u64 {
            let mut random = Xorshift(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let shared = Arc::new(SpillSharePool::with_shards(size, 4));
            let pool: Arc<dyn MemoryPool> = Arc::clone(&shared) as _;
            let mut oracle = Oracle::default();
            let reservations: Vec<_> = (0..6)
                .map(|i| {
                    MemoryConsumer::new(format!("operator {i}"))
                        .with_can_spill(i < 4)
                        .register(&pool)
                })
                .collect();
            for _ in 0..400 {
                let i = random.below(6) as usize;
                let reservation = &reservations[i];
                let id = reservation.consumer().id();
                if random.below(3) < 2 {
                    let bytes = if random.below(2) == 0 {
                        (random.below(16) as usize + 1) * MIB
                    } else {
                        random.below(4 * MIB as u64) as usize + 1
                    };
                    let fits = oracle.try_grow(size, id, i < 4, bytes);
                    let granted = reservation.try_grow(bytes).is_ok();
                    assert_eq!(
                        granted, fits,
                        "seed {seed}: operator {i} growing by {bytes}"
                    );
                } else {
                    let bytes = random.below(reservation.size() as u64 + 1) as usize;
                    reservation.shrink(bytes);
                    oracle.shrink(id, bytes);
                }
                assert_eq!(shared.reserved(), oracle.unspillable + oracle.spillable);
                assert_eq!(shared.holders.0.load(Ordering::Relaxed), oracle.holders());
            }
        }
    }

    /// A consumer that holds memory through several reservations, as one split off another, holds
    /// it until all of them free theirs.
    #[test]
    fn a_consumer_holds_memory_through_all_its_reservations() {
        let shared = Arc::new(SpillSharePool::new(16 * MIB));
        let pool: Arc<dyn MemoryPool> = Arc::clone(&shared) as _;
        let first = spilling(&pool, "sort");
        first.try_grow(8 * MIB).unwrap();
        let second = first.split(2 * MIB);
        let third = first.new_empty();
        third.try_grow(MIB).unwrap();
        assert_eq!(shared.holders.0.load(Ordering::Relaxed), 1);
        drop(second);
        third.free();
        assert_eq!(shared.holders.0.load(Ordering::Relaxed), 1);
        // The consumer holds 6 MiB through the first: another operator that can spill may take
        // the 10 MiB it leaves, and no more.
        let other = spilling(&pool, "aggregate");
        other.try_grow(10 * MIB).unwrap();
        assert!(other.try_grow(1).is_err());
        drop(first);
        assert_eq!(shared.holders.0.load(Ordering::Relaxed), 1);
        other.try_grow(6 * MIB).unwrap();
        drop((other, third));
        assert_eq!(shared.reserved(), 0);
        assert_eq!(shared.holders.0.load(Ordering::Relaxed), 0);
    }

    /// Threads that grow and shrink reservations at once, some of them shared by threads and some
    /// split, never take the pool past its size, and leave every count as what they hold.
    #[test]
    fn operators_growing_at_once_stay_within_the_size() {
        let size = 64 * MIB;
        let shared = Arc::new(SpillSharePool::with_shards(size, 8));
        let pool: Arc<dyn MemoryPool> = Arc::clone(&shared) as _;
        // Eight consumers with two reservations each, shared by all threads.
        let reservations: Arc<Vec<MemoryReservation>> = Arc::new(
            (0..8)
                .flat_map(|i| {
                    let first = MemoryConsumer::new(format!("operator {i}"))
                        .with_can_spill(i % 3 != 0)
                        .register(&pool);
                    let second = first.new_empty();
                    [first, second]
                })
                .collect(),
        );
        // What threads hold, taken after the pool grants it and given up before they free it: what
        // operators that cannot spill hold never exceeds the size, nor does what those that can
        // are granted take the pool past it, so all of it is at most twice the size.
        let ledger = Arc::new(AtomicUsize::new(0));
        let fixed = Arc::new(AtomicUsize::new(0));
        let threads: Vec<_> = (0..16u64)
            .map(|t| {
                let (reservations, shared, ledger, fixed) = (
                    Arc::clone(&reservations),
                    Arc::clone(&shared),
                    Arc::clone(&ledger),
                    Arc::clone(&fixed),
                );
                std::thread::spawn(move || {
                    let mut random = Xorshift(t.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
                    // What this thread holds in each reservation, which it alone frees.
                    let mut mine = vec![0usize; reservations.len()];
                    for _ in 0..20_000 {
                        let i = random.below(reservations.len() as u64) as usize;
                        if random.below(2) == 0 {
                            let bytes = random.below(256 << 10) as usize + 1;
                            let can_spill = reservations[i].consumer().can_spill();
                            if reservations[i].try_grow(bytes).is_ok() {
                                mine[i] += bytes;
                                let held = ledger.fetch_add(bytes, Ordering::Relaxed) + bytes;
                                if !can_spill {
                                    let fixed = fixed.fetch_add(bytes, Ordering::Relaxed) + bytes;
                                    assert!(fixed <= size);
                                }
                                assert!(held <= 2 * size);
                                assert!(shared.reserved() <= 2 * size);
                            }
                        } else if mine[i] > 0 {
                            let bytes = random.below(mine[i] as u64) as usize + 1;
                            mine[i] -= bytes;
                            ledger.fetch_sub(bytes, Ordering::Relaxed);
                            if !reservations[i].consumer().can_spill() {
                                fixed.fetch_sub(bytes, Ordering::Relaxed);
                            }
                            reservations[i].shrink(bytes);
                        }
                    }
                    // A reservation split off one of the shared ones, then freed.
                    let i = random.below(reservations.len() as u64) as usize;
                    if mine[i] > 0 {
                        ledger.fetch_sub(mine[i], Ordering::Relaxed);
                        if !reservations[i].consumer().can_spill() {
                            fixed.fetch_sub(mine[i], Ordering::Relaxed);
                        }
                        drop(reservations[i].split(mine[i]));
                        mine[i] = 0;
                    }
                    mine
                })
            })
            .collect();
        let held = threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .fold(vec![0usize; reservations.len()], |sum, mine| {
                sum.iter().zip(mine).map(|(a, b)| a + b).collect()
            });
        assert_eq!(shared.reserved(), held.iter().sum::<usize>());
        let holding = (0..8)
            .filter(|i| i % 3 != 0 && held[2 * i] + held[2 * i + 1] > 0)
            .count();
        assert_eq!(shared.holders.0.load(Ordering::Relaxed), holding);
        drop(reservations);
        assert_eq!(shared.reserved(), 0);
        assert_eq!(shared.unspillable.0.load(Ordering::Relaxed), 0);
        assert_eq!(shared.holders.0.load(Ordering::Relaxed), 0);
        assert!(shared.shards.iter().all(|shard| lock(&shard.0).is_empty()));
        // All of it is free again: one operator may take the whole pool.
        spilling(&pool, "aggregate").try_grow(size).unwrap();
    }

    /// Operators released at once to take more than the pool holds between them are granted all
    /// but one share, round after round: those that can spill, and those that cannot.
    #[test]
    fn operators_racing_for_the_last_bytes_take_no_more_than_the_pool() {
        for can_spill in [true, false] {
            race_for_the_last_bytes(can_spill);
        }
    }

    fn race_for_the_last_bytes(can_spill: bool) {
        let size = 8 * MIB;
        let (threads, rounds) = (8, 2_000);
        let shared = Arc::new(SpillSharePool::with_shards(size, 4));
        let pool: Arc<dyn MemoryPool> = Arc::clone(&shared) as _;
        let barrier = Arc::new(std::sync::Barrier::new(threads));
        let granted: Arc<Vec<AtomicUsize>> =
            Arc::new((0..rounds).map(|_| AtomicUsize::new(0)).collect());
        let handles: Vec<_> = (0..threads)
            .map(|t| {
                let (pool, barrier, granted) = (
                    Arc::clone(&pool),
                    Arc::clone(&barrier),
                    Arc::clone(&granted),
                );
                std::thread::spawn(move || {
                    let reservation = MemoryConsumer::new(format!("operator {t}"))
                        .with_can_spill(can_spill)
                        .register(&pool);
                    for round in granted.iter() {
                        barrier.wait();
                        if reservation.try_grow(size / threads + 1).is_ok() {
                            round.fetch_add(1, Ordering::Relaxed);
                        }
                        barrier.wait();
                        reservation.free();
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
        for (i, round) in granted.iter().enumerate() {
            assert_eq!(
                round.load(Ordering::Relaxed),
                threads - 1,
                "round {i}, can spill: {can_spill}"
            );
        }
        assert_eq!(shared.reserved(), 0);
    }

    /// Growth that cannot fail may take the pool past its size; then nothing more is granted until
    /// it is given back.
    #[test]
    fn growth_that_cannot_fail_holds_the_pool_back_until_freed() {
        let shared = Arc::new(SpillSharePool::new(16 * MIB));
        let pool: Arc<dyn MemoryPool> = Arc::clone(&shared) as _;
        let fixed = MemoryConsumer::new("join build").register(&pool);
        let other = spilling(&pool, "aggregate");
        other.try_grow(8 * MIB).unwrap();
        fixed.grow(12 * MIB);
        assert_eq!(shared.reserved(), 20 * MIB);
        assert!(other.try_grow(1).is_err());
        // Operators that cannot spill hold 12 MiB of the 16.
        fixed.try_grow(4 * MIB).unwrap();
        assert!(fixed.try_grow(1).is_err());
        fixed.shrink(12 * MIB);
        other.try_grow(4 * MIB).unwrap();
        assert!(other.try_grow(1).is_err());
        let report = shared.to_string();
        assert!(
            report.contains("largest: aggregate 12.0 MB, join build (cannot spill) 4.0 MB"),
            "{report}"
        );
        drop((fixed, other));
        assert_eq!(shared.reserved(), 0);
        assert_eq!(shared.unspillable.0.load(Ordering::Relaxed), 0);
    }
}
