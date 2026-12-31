use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use datafusion::physical_plan::fingerprint::Fingerprint;
use lakeserve_execution::memory_pool::{QueryMemoryPool, SpillSharePool};
use lakeserve_memory::QueryMemory;

use super::*;

const MIB: usize = 1 << 20;

fn options() -> GovernorOptions {
    GovernorOptions {
        budget: 4096 * MIB,
        hard_limit: 6144 * MIB,
        metadata_room: 512 * MIB,
        light_allowance: 256 * MIB,
        huge_page_slack: None,
    }
}

/// A process whose allocator counts `allocated` bytes, of `anonymous` that it holds resident
/// and `swapped` that the kernel swapped out.
#[derive(Clone)]
struct Process {
    server: &'static ServerMemory,
    anonymous: Arc<AtomicUsize>,
    swapped: Arc<AtomicUsize>,
    /// The resident bytes of freed memory that allocations took for reuse, ever.
    reused: Arc<AtomicUsize>,
}

impl Process {
    fn new(allocated: usize, anonymous: usize) -> Self {
        let server: &'static ServerMemory = Box::leak(Box::new(ServerMemory::new()));
        server.add(allocated.cast_signed());
        Self {
            server,
            anonymous: Arc::new(AtomicUsize::new(anonymous)),
            swapped: Arc::new(AtomicUsize::new(0)),
            reused: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// The kernel swaps out `bytes` of what the process holds.
    fn swap_out(&self, bytes: usize) {
        self.anonymous.fetch_sub(bytes, Ordering::Relaxed);
        self.swapped.fetch_add(bytes, Ordering::Relaxed);
    }

    /// The process allocates `delta` more bytes, which it holds.
    fn allocate(&self, delta: isize) {
        self.server.add(delta);
        let anonymous = self.anonymous.load(Ordering::Relaxed).cast_signed() + delta;
        self.anonymous
            .store(anonymous.unsigned_abs(), Ordering::Relaxed);
    }

    fn shared(&self, options: GovernorOptions, metadata: MetadataRoom) -> Arc<Shared> {
        self.with_elastic(options, metadata, None)
    }

    fn with_elastic(
        &self,
        options: GovernorOptions,
        metadata: MetadataRoom,
        elastic: Option<Arc<dyn ElasticMemory>>,
    ) -> Arc<Shared> {
        let (anonymous, swapped) = (Arc::clone(&self.anonymous), Arc::clone(&self.swapped));
        let read = move || {
            let anonymous = anonymous.load(Ordering::Relaxed);
            Some(ProcessMemory {
                resident: anonymous,
                anonymous,
                swapped: swapped.load(Ordering::Relaxed),
            })
        };
        let reused = Arc::clone(&self.reused);
        let shared = Shared::new(
            options,
            self.server,
            Box::new(read),
            Box::new(move || reused.load(Ordering::Relaxed)),
            metadata,
            elastic.into_iter().collect(),
        );
        shared.measure();
        Arc::new(shared)
    }
}

fn arbiter(shared: &Arc<Shared>) -> Arbiter {
    Arbiter {
        shared: Arc::clone(shared),
        release: |_| true,
    }
}

fn pool() -> Arc<ServerMemoryPool> {
    Arc::new(ServerMemoryPool::new(
        Arc::new(SpillSharePool::new(1 << 40)),
        0,
        None,
    ))
}

#[test]
fn auto_huge_pages_are_given_up_once_their_slack_outlasts_its_share_near_the_budget() {
    static GAVE_UP: AtomicUsize = AtomicUsize::new(0);
    let options = GovernorOptions {
        huge_page_slack: Some(1024 * MIB),
        ..options()
    };
    // 1200 MiB beyond the allocations, far from the budget: the slack takes nothing queries
    // use.
    let process = Process::new(1000 * MIB, 2200 * MIB);
    let shared = process.shared(options, Box::new(|| 0));
    let mut watch = Watch::new(Arc::clone(&shared), pool(), Instant::now());
    watch.give_up_huge_pages = || {
        GAVE_UP.fetch_add(1, Ordering::Relaxed);
    };
    watch.huge_page_bytes = || Some(4096 * MIB);
    let start = Instant::now();
    watch.sample(start, |_| true);
    assert_eq!(watch.huge_pages, HugePageWatch::Kept(None));
    // Within the margin of the budget, it does, once it outlasts a second measurement:
    // huge pages go, once.
    process.allocate((1800 * MIB).cast_signed());
    watch.sample(start, |_| true);
    assert_eq!(watch.huge_pages, HugePageWatch::Checking(start));
    watch.sample(start + TICK, |_| true);
    assert_eq!(GAVE_UP.load(Ordering::Relaxed), 0);
    let later = start + SLACK_MEMORY + TICK;
    watch.sample(later, |_| true);
    watch.sample(later + TICK, |_| true);
    assert_eq!(GAVE_UP.load(Ordering::Relaxed), 1);
    assert_eq!(watch.huge_pages, HugePageWatch::GivenUp);
}

#[test]
fn slack_that_huge_pages_do_not_hold_keeps_them() {
    let options = GovernorOptions {
        huge_page_slack: Some(1024 * MIB),
        ..options()
    };
    let process = Process::new(2800 * MIB, 4000 * MIB);
    let shared = process.shared(options, Box::new(|| 0));
    let mut watch = Watch::new(Arc::clone(&shared), pool(), Instant::now());
    watch.give_up_huge_pages = || {};
    // 1200 MiB beyond the allocations, past the 1024 MiB share by 176 MiB, but only 100
    // MiB of the process in huge pages: giving them up cannot return what it lacks.
    watch.huge_page_bytes = || Some(100 * MIB);
    let start = Instant::now();
    watch.sample(start, |_| true);
    let later = start + SLACK_MEMORY + TICK;
    watch.sample(later, |_| true);
    assert_eq!(
        watch.huge_pages,
        HugePageWatch::Kept(Some(later + HUGE_PAGE_RECHECK))
    );
}

#[test]
fn huge_pages_whose_slack_is_within_its_share_are_kept_near_the_budget() {
    let options = GovernorOptions {
        huge_page_slack: Some(1024 * MIB),
        ..options()
    };
    let process = Process::new(3500 * MIB, 4000 * MIB);
    let shared = process.shared(options, Box::new(|| 0));
    let mut watch = Watch::new(Arc::clone(&shared), pool(), Instant::now());
    watch.give_up_huge_pages = || {};
    watch.sample(Instant::now(), |_| true);
    assert_eq!(watch.huge_pages, HugePageWatch::Kept(None));
}

#[test]
fn what_the_allocator_counts_takes_effect_before_any_measurement() {
    let options = GovernorOptions {
        budget: 1024 * MIB,
        hard_limit: 2048 * MIB,
        metadata_room: 0,
        light_allowance: 0,
        huge_page_slack: None,
    };
    // Queries reserved and allocated 512 MiB.
    let process = Process::new(512 * MIB, 512 * MIB);
    let shared = process.shared(options, Box::new(|| 0));
    let arbiter = arbiter(&shared);
    assert!(arbiter.admit(Held::reserved(512 * MIB), 256 * MIB, true));
    // Scans now hold 512 MiB of what they read, which no query reserved.
    process.server.add((512 * MIB).cast_signed());
    assert!(!arbiter.admit(Held::reserved(512 * MIB), 256 * MIB, true));
    // What they free counts until a measurement shows where it went, which a request that does
    // not fit takes before it is refused.
    process.server.add(-(512 * MIB).cast_signed());
    assert_eq!(shared.used(Held::reserved(512 * MIB)), 1024 * MIB);
    assert!(arbiter.admit(Held::reserved(512 * MIB), 256 * MIB, true));
    assert_eq!(shared.used(Held::reserved(512 * MIB)), 512 * MIB);
}

#[test]
fn the_slack_counts_what_the_allocator_does_not() {
    // The allocator counts 1024 MiB of the 1536 the process holds.
    let process = Process::new(1024 * MIB, 1536 * MIB);
    let shared = process.shared(options(), Box::new(|| 0));
    assert_eq!(shared.slack.load(Ordering::Relaxed), 512 * MIB);
    assert_eq!(shared.used(Held::reserved(0)), 1536 * MIB);
    // Queries that reserved more than the process holds hold what they reserved: the slack
    // is not counted with it again.
    assert_eq!(shared.used(Held::reserved(2048 * MIB)), 2048 * MIB);
    // What they reserved ahead counts on top of what the process holds.
    let ahead = Held {
        reserved: 1024 * MIB,
        ahead: 512 * MIB,
    };
    assert_eq!(shared.used(ahead), 2048 * MIB);
    // Allocated since the measurement, counted at once.
    process.server.add((256 * MIB).cast_signed());
    assert_eq!(shared.used(Held::reserved(0)), 1792 * MIB);
}

#[test]
fn memory_counted_before_it_is_written_does_not_hide_the_slack() {
    let process = Process::new(1024 * MIB, 1536 * MIB);
    let shared = process.shared(options(), Box::new(|| 0));
    // A hash table of 2 GiB is allocated, but none of its pages is written yet.
    process.server.add((2048 * MIB).cast_signed());
    shared.measure();
    assert_eq!(shared.slack.load(Ordering::Relaxed), 512 * MIB);
    // Then the process frees 512 MiB it held: the slack falls by what it freed.
    process.allocate(-(512 * MIB).cast_signed());
    process.server.add((512 * MIB).cast_signed());
    shared.measure();
    assert_eq!(shared.slack.load(Ordering::Relaxed), 0);
}

#[test]
fn a_refusal_measures_the_process_before_it_returns_freed_memory() {
    static FORCED: AtomicUsize = AtomicUsize::new(0);
    fn release(purge: Purge) -> bool {
        if purge == Purge::All {
            FORCED.fetch_add(1, Ordering::Relaxed);
        }
        true
    }
    // The process holds 3072 MiB, all of it allocated.
    let process = Process::new(3072 * MIB, 3072 * MIB);
    let shared = process.shared(options(), Box::new(|| 0));
    let arbiter = Arbiter {
        shared: Arc::clone(&shared),
        release,
    };
    // A query frees 2048 MiB, and the next allocates as much in the pages it left: the process
    // holds what it held, while the count, until a measurement, holds the 2048 MiB twice.
    process.server.add(-(2048 * MIB).cast_signed());
    process.server.add((2048 * MIB).cast_signed());
    assert_eq!(shared.used(Held::reserved(0)), 5120 * MIB);
    // Within the budget as the process measures, without returning what it freed, which the
    // allocations reuse.
    assert!(arbiter.admit(Held::reserved(0), 256 * MIB, false));
    assert_eq!(FORCED.load(Ordering::Relaxed), 0);
    assert_eq!(shared.used(Held::reserved(0)), 3072 * MIB);
}

#[test]
fn a_refusal_returns_freed_memory_when_a_measurement_leaves_no_room() {
    static ANONYMOUS: AtomicUsize = AtomicUsize::new(3584 * MIB);
    static FORCED: AtomicUsize = AtomicUsize::new(0);
    fn release(purge: Purge) -> bool {
        if purge == Purge::All {
            FORCED.fetch_add(1, Ordering::Relaxed);
            // Of the 3584 MiB the process holds, it allocated 1536: the rest it had freed.
            ANONYMOUS.store(1536 * MIB, Ordering::Relaxed);
        }
        true
    }
    let server: &'static ServerMemory = Box::leak(Box::new(ServerMemory::new()));
    server.add((1536 * MIB).cast_signed());
    let read = || {
        let anonymous = ANONYMOUS.load(Ordering::Relaxed);
        Some(ProcessMemory {
            resident: anonymous,
            anonymous,
            swapped: 0,
        })
    };
    let shared = Arc::new(Shared::new(
        options(),
        server,
        Box::new(read),
        Box::new(|| 0),
        Box::new(|| 0),
        vec![],
    ));
    shared.measure();
    let arbiter = Arbiter {
        shared: Arc::clone(&shared),
        release,
    };
    // The process holds 3584 MiB of its budget of 4096: a measurement shows no room for 1024
    // more, and returning what it freed makes it.
    assert!(arbiter.admit(Held::reserved(0), 1024 * MIB, true));
    assert_eq!(FORCED.load(Ordering::Relaxed), 1);
}

#[test]
fn a_query_is_granted_what_was_freed_since_the_last_return() {
    static FORCED: AtomicUsize = AtomicUsize::new(0);
    fn release(purge: Purge) -> bool {
        if purge == Purge::All {
            FORCED.fetch_add(1, Ordering::Relaxed);
        }
        true
    }
    // Of the 3584 MiB that the process holds, 512 are slack that no return takes.
    let process = Process::new(3072 * MIB, 3584 * MIB);
    let shared = process.shared(options(), Box::new(|| 0));
    let arbiter = Arbiter {
        shared: Arc::clone(&shared),
        release,
    };
    // A query frees 2048 MiB, which the process still holds.
    process.server.add(-(2048 * MIB).cast_signed());
    // The next one gets them at once, rather than return them and fault them in again.
    assert!(arbiter.admit(Held::reserved(0), 2304 * MIB, true));
    assert_eq!(FORCED.load(Ordering::Relaxed), 0);
    // It does not get the slack that was there before.
    assert!(!arbiter.admit(Held::reserved(0), 2560 * MIB + 1, true));
    assert_eq!(FORCED.load(Ordering::Relaxed), 1);
    // Once a return took nothing, what the process holds beyond its allocations was not freed.
    assert!(!arbiter.admit(Held::reserved(0), 2304 * MIB, true));
}

#[test]
fn what_threads_have_yet_to_hand_over_is_not_kept_after_a_return() {
    // Of the 4096 MiB that the process holds, 256 are slack that no return takes.
    let process = Process::new(3840 * MIB, 4096 * MIB);
    let shared = process.shared(options(), Box::new(|| 0));
    shared.measure_returned();
    let grants = |bytes| arbiter(&shared).admit(Held::reserved(0), bytes, true);
    assert!(!grants(256 * MIB));
    // The threads of a query free 3072 MiB. A return finds them all in the threads' heaps, and
    // so does another right after.
    process.server.add(-(3072 * MIB).cast_signed());
    shared.measure_returned();
    shared.measure_returned();
    assert!(grants(1536 * MIB));
    // What a return much later finds is no memory that was freed.
    std::thread::sleep(HAND_OVER_WITHIN);
    shared.measure_returned();
    assert!(!grants(256 * MIB));
}

/// A refusal that finds another thread returning freed memory does not take what is still there for
/// memory that no return takes.
#[test]
fn a_return_that_another_thread_makes_leaves_nothing_kept() {
    // Of the 4096 MiB that the process holds, 256 are slack that no return takes.
    let process = Process::new(3840 * MIB, 4096 * MIB);
    let shared = process.shared(options(), Box::new(|| 0));
    shared.measure_returned();
    // A query frees 3072 MiB, and asks for them again while they still return.
    process.server.add(-(3072 * MIB).cast_signed());
    for _ in 0..2 {
        std::thread::sleep(HAND_OVER_WITHIN);
        shared.remeasure(|_| false);
    }
    assert!(arbiter(&shared).admit(Held::reserved(0), 1536 * MIB, true));
}

/// The free parts of huge pages go back only once the process is short of memory.
#[test]
fn huge_pages_return_in_parts_once_memory_is_short() {
    static LAST: Mutex<Option<Purge>> = Mutex::new(None);
    fn release(purge: Purge) -> bool {
        *LAST.lock().unwrap() = Some(purge);
        true
    }
    for (anonymous, purge) in [(1024 * MIB, Purge::Due), (3584 * MIB, Purge::DueInParts)] {
        let process = Process::new(anonymous, anonymous);
        let start = Instant::now();
        let mut watch = Watch::new(process.shared(options(), Box::new(|| 0)), pool(), start);
        watch.release_with_room_every = RELEASE_EVERY;
        // The first measurement tells whether there is room.
        watch.sample(start + RELEASE_EVERY, release);
        watch.sample(start + 2 * RELEASE_EVERY, release);
        assert_eq!(*LAST.lock().unwrap(), Some(purge));
    }
}

#[test]
fn freed_memory_counts_near_the_hard_limit() {
    let process = Process::new(4864 * MIB, 4864 * MIB);
    let shared = process.shared(options(), Box::new(|| 0));
    process.server.add(-(3840 * MIB).cast_signed());
    shared.measure();
    // The hard limit is 6144 MiB and half the margin 128: of 6016, the process holds 4864.
    assert!(shared.fits_in_freed(Held::reserved(0), 1152 * MIB));
    assert!(!shared.fits_in_freed(Held::reserved(0), 1153 * MIB));
    process.anonymous.store(6017 * MIB, Ordering::Relaxed);
    shared.measure();
    assert_eq!(shared.used_beside_freed(Held::reserved(0)), 6017 * MIB);
}

#[test]
fn freed_memory_takes_nothing_from_the_pages() {
    // The pages hold 1024 of the 4096 MiB that the process holds, all of its budget.
    let pages = Pages::new(1024 * MIB, 1024 * MIB);
    let process = Process::new(4096 * MIB, 4096 * MIB);
    let elastic = Arc::clone(&pages) as Arc<dyn ElasticMemory>;
    let shared = process.with_elastic(options(), Box::new(|| 0), Some(elastic));
    let watch = Watch::new(Arc::clone(&shared), pool(), Instant::now());
    // A query frees 2048 MiB, and what comes next allocates 1024 before a return: the process
    // is 1024 past its budget until it does.
    process.server.add(-(2048 * MIB).cast_signed());
    shared.measure();
    process.allocate((1024 * MIB).cast_signed());
    shared.measure();
    assert_eq!(shared.used(Held::reserved(0)), 5120 * MIB);
    watch.resize_elastic();
    assert_eq!(pages.held(), 1024 * MIB);
    // Had it freed nothing, the pages would give what is past the budget.
    shared.measure_returned();
    watch.resize_elastic();
    assert_eq!(pages.held(), 0);
}

#[test]
fn freed_memory_that_allocations_take_again_leaves_the_slack() {
    // The process holds 3584 MiB, of which it allocated 3072: 512 MiB of slack.
    let process = Process::new(3072 * MIB, 3584 * MIB);
    let shared = process.shared(options(), Box::new(|| 0));
    assert_eq!(shared.slack.load(Ordering::Relaxed), 512 * MIB);
    // A query frees a table of 2048 MiB, whose pages wait for an allocation to reuse them: the
    // process holds them beyond what it allocated.
    process.server.add(-(2048 * MIB).cast_signed());
    shared.measure();
    assert_eq!(shared.slack.load(Ordering::Relaxed), 2560 * MIB);
    // The next query takes them again, and a table of 1024 MiB that it has not written yet.
    process.server.add((2048 * MIB).cast_signed());
    process.reused.fetch_add(2048 * MIB, Ordering::Relaxed);
    process.server.add((1024 * MIB).cast_signed());
    shared.measure();
    // The slack is what it was before the table was freed, and the count is what the process
    // holds once it writes the new table: no part of the reused table is counted twice.
    assert_eq!(shared.slack.load(Ordering::Relaxed), 512 * MIB);
    assert_eq!(shared.used(Held::reserved(0)), 4608 * MIB);
}

#[test]
fn operators_that_cannot_spill_may_reach_the_hard_limit() {
    let process = Process::new(0, 0);
    let shared = process.shared(
        GovernorOptions {
            budget: MIB,
            hard_limit: usize::MAX / 2,
            metadata_room: 0,
            light_allowance: 0,
            huge_page_slack: None,
        },
        Box::new(|| 0),
    );
    let arbiter = arbiter(&shared);
    assert!(arbiter.admit(Held::reserved(0), MIB / 2, true));
    // Past the budget, an operator that can spill is refused; one that
    // cannot is admitted while the process is below its hard limit.
    assert!(!arbiter.admit(Held::reserved(0), 2 * MIB, true));
    assert!(arbiter.admit(Held::reserved(0), 2 * MIB, false));
    shared.pressure.store(true, Ordering::Relaxed);
    assert!(!arbiter.admit(Held::reserved(0), 2 * MIB, false));
}

#[test]
fn queries_leave_decoded_metadata_room_to_grow_into() {
    // Decoded metadata may still take 2 GiB, of which queries leave it at most 512 MiB.
    let process = Process::new(0, 0);
    let shared = process.shared(options(), Box::new(|| 2048 * MIB));
    let arbiter = arbiter(&shared);
    // Queries take the budget but that room, no further.
    assert!(arbiter.admit(Held::reserved(0), 3584 * MIB, true));
    assert!(!arbiter.admit(Held::reserved(3584 * MIB), 64 * MIB, true));
    assert_eq!(shared.gate_level(), 3584 * MIB);
}

#[test]
fn above_the_hard_limit_queries_may_not_grow() {
    let process = Process::new(0, 0);
    let shared = process.shared(options(), Box::new(|| 0));
    let mut watch = Watch::new(Arc::clone(&shared), pool(), Instant::now());
    let arbiter = arbiter(&shared);
    process.allocate((7168 * MIB).cast_signed());
    watch.sample(Instant::now(), |_| true);
    assert!(!arbiter.admit(Held::reserved(0), 1, false));
    process.allocate(-(7168 * MIB).cast_signed());
    watch.sample(Instant::now(), |_| true);
    assert!(arbiter.admit(Held::reserved(0), 1, false));
}

#[test]
fn swapped_out_memory_keeps_the_process_above_the_hard_limit() {
    let process = Process::new(0, 0);
    let shared = process.shared(options(), Box::new(|| 0));
    let mut watch = Watch::new(Arc::clone(&shared), pool(), Instant::now());
    let arbiter = arbiter(&shared);
    process.allocate((7168 * MIB).cast_signed());
    // What is resident falls below the hard limit of 6144 MiB, but the process holds as much.
    process.swap_out(3072 * MIB);
    watch.sample(Instant::now(), |_| true);
    assert!(shared.pressure.load(Ordering::Relaxed));
    assert!(!arbiter.admit(Held::reserved(0), 1, false));
}

#[test]
fn above_the_hard_limit_the_governor_returns_freed_memory_at_once() {
    static ANONYMOUS: AtomicUsize = AtomicUsize::new(7168 * MIB);
    static FORCED: AtomicUsize = AtomicUsize::new(0);
    fn release(purge: Purge) -> bool {
        if purge == Purge::All {
            FORCED.fetch_add(1, Ordering::Relaxed);
            // What the process freed brings it back under its hard limit.
            ANONYMOUS.store(4096 * MIB, Ordering::Relaxed);
        }
        true
    }
    let server: &'static ServerMemory = Box::leak(Box::new(ServerMemory::new()));
    server.add((4096 * MIB).cast_signed());
    let read = || {
        let anonymous = ANONYMOUS.load(Ordering::Relaxed);
        Some(ProcessMemory {
            resident: anonymous,
            anonymous,
            swapped: 0,
        })
    };
    let shared = Arc::new(Shared::new(
        options(),
        server,
        Box::new(read),
        Box::new(|| 0),
        Box::new(|| 0),
        vec![],
    ));
    let now = Instant::now();
    let mut watch = Watch::new(Arc::clone(&shared), pool(), now);
    watch.sample(now, release);
    assert_eq!(FORCED.load(Ordering::Relaxed), 1);
    assert!(!shared.pressure.load(Ordering::Relaxed));
    // The freed pages were slack.
    assert_eq!(shared.slack.load(Ordering::Relaxed), 0);
    // Below it, freed memory waits for the next release.
    watch.sample(now, release);
    assert_eq!(FORCED.load(Ordering::Relaxed), 1);
}

#[test]
fn freed_memory_stays_longer_while_the_process_has_room() {
    static RELEASED: AtomicUsize = AtomicUsize::new(0);
    fn release(_: Purge) -> bool {
        RELEASED.fetch_add(1, Ordering::Relaxed);
        true
    }
    let process = Process::new(1024 * MIB, 3072 * MIB);
    let shared = process.shared(options(), Box::new(|| 0));
    let start = Instant::now();
    let mut watch = Watch::new(shared, pool(), start);
    watch.release_with_room_every = RELEASE_WITH_ROOM_EVERY;
    let mut released_at = |after: Duration| {
        watch.sample(start + after, release);
        RELEASED.swap(0, Ordering::Relaxed)
    };
    // At three quarters of the budget, from the first measurement on.
    assert_eq!(released_at(TICK), 1);
    assert_eq!(released_at(2 * TICK), 0);
    assert_eq!(released_at(RELEASE_WITH_ROOM_EVERY), 0);
    assert_eq!(released_at(RELEASE_WITH_ROOM_EVERY + TICK), 1);
    // Past that, on the tick after the measurement that finds it, and on every one from then on.
    process.allocate(MIB.cast_signed());
    let later = RELEASE_WITH_ROOM_EVERY + TICK;
    assert_eq!(released_at(later + TICK), 0);
    assert_eq!(released_at(later + 2 * TICK), 1);
    assert_eq!(released_at(later + 3 * TICK), 1);
}

#[test]
fn what_elastic_memory_holds_takes_no_room_from_freed_memory() {
    static RELEASED: AtomicUsize = AtomicUsize::new(0);
    fn release(_: bool) -> bool {
        RELEASED.fetch_add(1, Ordering::Relaxed);
        true
    }
    // Pages of 1 GiB, and 512 MiB of other memory to begin with, of a budget of 4 GiB.
    let pages = Pages::new(1024 * MIB, 1024 * MIB);
    let (process, shared) = with_pages(&pages, true);
    let start = Instant::now();
    let mut watch = Watch::new(shared, pool(), start);
    watch.release_with_room_every = RELEASE_WITH_ROOM_EVERY;
    let mut ticks = 0;
    let mut released = || {
        ticks += 1;
        watch.sample(start + ticks * TICK, release);
        RELEASED.swap(0, Ordering::Relaxed)
    };
    assert_eq!(released(), 1);
    // More than three quarters of the budget with the pages, and less without them.
    process.allocate((2048 * MIB).cast_signed());
    assert_eq!([released(), released(), released()], [0; 3]);
    // Within the margin of the budget, a sixteenth of it.
    process.allocate((300 * MIB).cast_signed());
    assert_eq!([released(), released(), released()], [0, 1, 1]);
}

#[test]
fn staying_above_the_hard_limit_cancels_the_query_that_holds_the_most() {
    let process = Process::new(0, 0);
    let shared = process.shared(options(), Box::new(|| 0));
    let pool = pool();
    let queries: Vec<_> = (0..2)
        .map(|_| QueryMemoryPool::new(Arc::clone(&pool), QueryMemory::new()))
        .collect();
    let consumers: Vec<_> = queries
        .iter()
        .map(|query| {
            MemoryConsumer::new("join").register(&(Arc::clone(query) as Arc<dyn MemoryPool>))
        })
        .collect();
    consumers[0].try_grow(1024 * MIB).unwrap();
    consumers[1].try_grow(2048 * MIB).unwrap();
    let mut watch = Watch::new(Arc::clone(&shared), Arc::clone(&pool), Instant::now());
    let start = Instant::now();
    process.allocate((7168 * MIB).cast_signed());
    watch.sample(start, |_| true);
    // A moment above it cancels nothing.
    assert!(queries.iter().all(|query| !query.memory().is_cancelled()));
    watch.sample(start + CANCEL_AFTER, |_| true);
    assert!(!queries[0].memory().is_cancelled());
    assert!(queries[1].memory().is_cancelled());
    assert!(consumers[1].try_grow(1).is_err());
}

#[test]
fn the_gate_closes_past_the_budget_less_the_slack_and_opens_below_it() {
    let process = Process::new(1024 * MIB, 1536 * MIB);
    let shared = process.shared(options(), Box::new(|| 2048 * MIB));
    let mut watch = Watch::new(Arc::clone(&shared), pool(), Instant::now());
    watch.sample(Instant::now(), |_| true);
    // 4096 MiB less 512 of slack and 512 of room for metadata.
    assert_eq!(shared.gate_level(), 3072 * MIB);
    assert!(shared.gate.is_open(2048 * MIB));
    assert!(!shared.gate.is_open(2049 * MIB));
}

/// Pages that hold what they are given, up to their capacity.
struct Pages(Mutex<(usize, usize, usize)>);

impl Pages {
    fn new(held: usize, limit: usize) -> Arc<Self> {
        Arc::new(Self(Mutex::new((held, limit, limit))))
    }

    fn state(&self) -> std::sync::MutexGuard<'_, (usize, usize, usize)> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl ElasticMemory for Pages {
    fn held(&self) -> usize {
        self.state().0
    }
    fn capacity(&self) -> usize {
        self.state().1
    }
    fn limit(&self) -> usize {
        self.state().2
    }
    fn resize(&self, capacity: usize) -> usize {
        let mut pages = self.state();
        pages.1 = capacity.min(pages.2);
        let held = pages.0.min(pages.1);
        std::mem::replace(&mut pages.0, held) - held
    }
}

/// Pages that, as they shrink, free what they held in a process that allocated 512 MiB
/// besides, or that free nothing if `freed` is false, as when batches still share them.
fn with_pages(pages: &Arc<Pages>, freed: bool) -> (Process, Arc<Shared>) {
    let held = pages.held();
    let process = Process::new(512 * MIB + held, 512 * MIB + held);
    let elastic = ShrinkingPages {
        pages: Arc::clone(pages),
        process: process.clone(),
        freed,
    };
    let options = GovernorOptions {
        metadata_room: 0,
        ..options()
    };
    let shared = process.with_elastic(options, Box::new(|| 0), Some(Arc::new(elastic)));
    (process, shared)
}

/// [`Pages`] whose shrinking frees memory of the process, if `freed`.
struct ShrinkingPages {
    pages: Arc<Pages>,
    process: Process,
    freed: bool,
}

impl ElasticMemory for ShrinkingPages {
    fn held(&self) -> usize {
        self.pages.held()
    }
    fn capacity(&self) -> usize {
        self.pages.capacity()
    }
    fn limit(&self) -> usize {
        self.pages.limit()
    }
    fn resize(&self, capacity: usize) -> usize {
        let given = self.pages.resize(capacity);
        if self.freed {
            self.process.allocate(-given.cast_signed());
        }
        given
    }
}

#[test]
fn pages_give_queries_the_memory_they_lack() {
    let pages = Pages::new(1024 * MIB, 2048 * MIB);
    let (_process, shared) = with_pages(&pages, true);
    let arbiter = arbiter(&shared);
    // The process holds 1536 MiB nobody reserves: 3000 more are 440 beyond the budget,
    // which the pages give back.
    assert!(arbiter.admit(Held::reserved(0), 3000 * MIB, true));
    assert_eq!(pages.held(), 584 * MIB);
    // What the pages cannot give is refused: 3600 more are 16 beyond what 512 leave.
    assert!(!arbiter.admit(Held::reserved(0), 3600 * MIB, true));
    assert_eq!(pages.held(), 0);
}

#[test]
fn pages_that_free_no_memory_make_no_room() {
    // Evicted pages that batches still share free nothing until the batches go.
    let pages = Pages::new(1024 * MIB, 2048 * MIB);
    let (_process, shared) = with_pages(&pages, false);
    let arbiter = arbiter(&shared);
    assert!(!arbiter.admit(Held::reserved(0), 3000 * MIB, true));
    assert_eq!(shared.used(Held::reserved(0)), 1536 * MIB);
    assert_eq!(pages.held(), 0);
}

#[test]
fn pages_make_room_above_the_hard_limit_too() {
    let pages = Pages::new(1024 * MIB, 2048 * MIB);
    let process = Process::new(1536 * MIB, 1536 * MIB);
    let elastic = ShrinkingPages {
        pages: Arc::clone(&pages),
        process: process.clone(),
        freed: true,
    };
    // As on a server given all of its node's memory, whose hard limit is its budget.
    let options = GovernorOptions {
        hard_limit: 4096 * MIB,
        metadata_room: 0,
        ..options()
    };
    let shared = process.with_elastic(options, Box::new(|| 0), Some(Arc::new(elastic)));
    let arbiter = arbiter(&shared);
    process.allocate((2600 * MIB).cast_signed());
    shared.measure();
    shared.pressure.store(true, Ordering::Relaxed);
    // 40 MiB above the limit, and 16 more to grow: the pages give them.
    assert!(arbiter.admit(Held::reserved(0), 16 * MIB, true));
    assert_eq!(pages.held(), 968 * MIB);
    // What they cannot give is refused.
    assert!(!arbiter.admit(Held::reserved(0), 1024 * MIB, true));
    assert_eq!(pages.held(), 0);
}

/// Pages that may shrink only where what they free goes back to the OS at once.
#[cfg(feature = "mimalloc")]
struct ReturnedPages(ShrinkingPages);

#[cfg(feature = "mimalloc")]
impl ElasticMemory for ReturnedPages {
    fn held(&self) -> usize {
        self.0.held()
    }
    fn capacity(&self) -> usize {
        self.0.capacity()
    }
    fn limit(&self) -> usize {
        self.0.limit()
    }
    fn resize(&self, capacity: usize) -> usize {
        assert!(lakeserve_memory::mimalloc::returns_freed());
        self.0.resize(capacity)
    }
}

#[cfg(feature = "mimalloc")]
#[test]
fn what_pages_give_back_goes_to_the_os_at_once() {
    let pages = Pages::new(1024 * MIB, 2048 * MIB);
    let process = Process::new(1536 * MIB, 1536 * MIB);
    let elastic = ReturnedPages(ShrinkingPages {
        pages: Arc::clone(&pages),
        process: process.clone(),
        freed: true,
    });
    let options = GovernorOptions {
        metadata_room: 0,
        ..options()
    };
    let shared = process.with_elastic(options, Box::new(|| 0), Some(Arc::new(elastic)));
    assert!(arbiter(&shared).admit(Held::reserved(0), 3000 * MIB, true));
    assert_eq!(pages.held(), 584 * MIB);
    assert!(!lakeserve_memory::mimalloc::returns_freed());
}

/// Pages of which batches still share the first `shared` bytes evicted, which frees nothing.
struct PartlySharedPages {
    pages: Arc<Pages>,
    process: Process,
    shared: AtomicUsize,
    resized: AtomicUsize,
}

impl ElasticMemory for PartlySharedPages {
    fn held(&self) -> usize {
        self.pages.held()
    }
    fn capacity(&self) -> usize {
        self.pages.capacity()
    }
    fn limit(&self) -> usize {
        self.pages.limit()
    }
    fn resize(&self, capacity: usize) -> usize {
        self.resized.fetch_add(1, Ordering::Relaxed);
        let given = self.pages.resize(capacity);
        let shared = self.shared.load(Ordering::Relaxed).min(given);
        self.shared.fetch_sub(shared, Ordering::Relaxed);
        self.process.allocate(-(given - shared).cast_signed());
        given
    }
}

#[test]
fn a_query_is_not_refused_a_little_while_pages_hold_memory() {
    const KIB: usize = 1 << 10;
    let pages = Pages::new(1024 * MIB, 2048 * MIB);
    let process = Process::new(1536 * MIB, 1536 * MIB);
    let elastic = Arc::new(PartlySharedPages {
        pages: Arc::clone(&pages),
        process: process.clone(),
        shared: AtomicUsize::new(100 * MIB),
        resized: AtomicUsize::new(0),
    });
    let options = GovernorOptions {
        metadata_room: 0,
        ..options()
    };
    let shared = process.with_elastic(options, Box::new(|| 0), Some(Arc::clone(&elastic) as _));
    // 16 KiB beyond the budget, which the first pages evicted do not free.
    assert!(arbiter(&shared).admit(Held::reserved(0), 2560 * MIB + 16 * KIB, true));
    // The pages give more each time, so that they are asked a few times only, and keep the rest.
    assert!(elastic.resized.load(Ordering::Relaxed) <= 16);
    assert!(pages.held() >= 768 * MIB);
}

/// Pages of which another thread evicts what it is asked for just before `resize` does.
struct PagesEvictedMeanwhile(ShrinkingPages);

impl ElasticMemory for PagesEvictedMeanwhile {
    fn held(&self) -> usize {
        self.0.held()
    }
    fn capacity(&self) -> usize {
        self.0.capacity()
    }
    fn limit(&self) -> usize {
        self.0.limit()
    }
    fn resize(&self, capacity: usize) -> usize {
        self.0.resize(capacity);
        self.0.resize(capacity)
    }
}

#[test]
fn a_query_is_not_refused_what_pages_gave_back_meanwhile() {
    let pages = Pages::new(1024 * MIB, 2048 * MIB);
    let process = Process::new(1536 * MIB, 1536 * MIB);
    let elastic = PagesEvictedMeanwhile(ShrinkingPages {
        pages: Arc::clone(&pages),
        process: process.clone(),
        freed: true,
    });
    let options = GovernorOptions {
        metadata_room: 0,
        ..options()
    };
    let shared = process.with_elastic(options, Box::new(|| 0), Some(Arc::new(elastic)));
    // 440 MiB beyond the budget, all given back, though not by this request.
    assert!(arbiter(&shared).admit(Held::reserved(0), 3000 * MIB, true));
    assert_eq!(pages.held(), 584 * MIB);
}

/// Pages that take longer to say what they hold each time they are asked.
struct SlowPages {
    pages: ShrinkingPages,
    asked: AtomicUsize,
}

impl ElasticMemory for SlowPages {
    fn held(&self) -> usize {
        let asked = self.asked.fetch_add(1, Ordering::Relaxed);
        std::thread::sleep(Duration::from_millis(20 * asked as u64));
        self.pages.held()
    }
    fn capacity(&self) -> usize {
        self.pages.capacity()
    }
    fn limit(&self) -> usize {
        self.pages.limit()
    }
    fn resize(&self, capacity: usize) -> usize {
        self.pages.resize(capacity)
    }
}

#[test]
fn threads_that_lack_the_same_memory_have_pages_give_it_once() {
    const THREADS: usize = 4;
    let pages = Pages::new(1024 * MIB, 2048 * MIB);
    let process = Process::new(1536 * MIB, 1536 * MIB);
    let elastic = SlowPages {
        pages: ShrinkingPages {
            pages: Arc::clone(&pages),
            process: process.clone(),
            freed: true,
        },
        asked: AtomicUsize::new(0),
    };
    let options = GovernorOptions {
        metadata_room: 0,
        ..options()
    };
    let shared = process.with_elastic(options, Box::new(|| 0), Some(Arc::new(elastic)));
    let start = std::sync::Barrier::new(THREADS);
    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| {
                start.wait();
                // 40 MiB beyond the budget until the pages give them back.
                assert!(shared.make_room(Held::reserved(0), 2600 * MIB));
            });
        }
    });
    assert_eq!(pages.held(), 984 * MIB);
}

#[test]
fn pages_shrink_above_the_budget_and_grow_back_below_it() {
    let pages = Pages::new(1024 * MIB, 2048 * MIB);
    let (process, shared) = with_pages(&pages, true);
    let mut watch = Watch::new(Arc::clone(&shared), pool(), Instant::now());
    // 256 MiB over the budget of 4096.
    process.allocate((2816 * MIB).cast_signed());
    watch.sample(Instant::now(), |_| true);
    assert_eq!(pages.held(), 768 * MIB);
    assert_eq!(pages.capacity(), 768 * MIB);
    // 1024 below it, less the margin of 256: 768 more.
    process.allocate(-(1024 * MIB).cast_signed());
    watch.sample(Instant::now(), |_| true);
    assert_eq!(pages.capacity(), 1536 * MIB);
    process.allocate(-(2048 * MIB).cast_signed());
    watch.sample(Instant::now(), |_| true);
    assert_eq!(pages.capacity(), 2048 * MIB);
}
fn keep<T: Send + Sync + 'static>(
    artifacts: &ArtifactCache,
    n: usize,
    artifact: T,
    bytes: usize,
) -> bool {
    let cost = Duration::from_millis(n as u64);
    artifacts.insert(key(n), Arc::new(artifact), bytes, cost)
}

fn key(n: usize) -> Fingerprint {
    let mut fingerprint = [0; 16];
    fingerprint[..8].copy_from_slice(&n.to_le_bytes());
    Fingerprint::from_bytes(fingerprint)
}

/// A cache of at most 1024 MiB that holds 512 artifacts of a MiB, and their entries.
fn artifacts() -> Arc<ArtifactCache> {
    let artifacts = ArtifactCache::new(1024 * MIB).unwrap_or_else(|| unreachable!());
    assert!((0..512).all(|n| keep(&artifacts, n, (), MIB)));
    artifacts
}

/// A governor of the budget in [`options`] without room for metadata, over a process that
/// holds 512 MiB beside `pages` and `artifacts`, which give memory back in that order.
fn with_pages_and_artifacts(pages: &Arc<Pages>, artifacts: &Arc<ArtifactCache>) -> Arc<Shared> {
    let held = (Arc::clone(pages), Arc::clone(artifacts));
    let read = move || {
        let anonymous = 512 * MIB + held.0.held() + held.1.held();
        Some(ProcessMemory {
            resident: anonymous,
            anonymous,
            swapped: 0,
        })
    };
    let options = GovernorOptions {
        metadata_room: 0,
        ..options()
    };
    Arc::new(Shared::new(
        options,
        Box::leak(Box::new(ServerMemory::new())),
        Box::new(read),
        Box::new(|| 0),
        Box::new(|| 0),
        vec![
            Arc::clone(pages) as Arc<dyn ElasticMemory>,
            Arc::clone(artifacts) as Arc<dyn ElasticMemory>,
        ],
    ))
}

#[test]
fn artifacts_give_queries_the_memory_that_pages_cannot() {
    let pages = Pages::new(1024 * MIB, 2048 * MIB);
    let artifacts = artifacts();
    let held = artifacts.held();
    assert!((512 * MIB..513 * MIB).contains(&held));
    let shared = with_pages_and_artifacts(&pages, &artifacts);
    shared.measure();
    let arbiter = arbiter(&shared);
    // The process holds 512 MiB and what the two hold: 2500 more are some 452 beyond the
    // budget, which the pages give back alone.
    assert!(arbiter.admit(Held::reserved(0), 2500 * MIB, true));
    assert!((571 * MIB..=572 * MIB).contains(&pages.held()));
    assert_eq!(artifacts.held(), held);
    // The pages cannot give all that 3300 lack: the artifacts give the rest, those that
    // took the least time first, and no more than an artifact beyond it.
    assert!(arbiter.admit(Held::reserved(0), 3300 * MIB, true));
    assert_eq!(pages.held(), 0);
    assert!((282 * MIB..=284 * MIB).contains(&artifacts.held()));
    // Kept at random the 283 would be the 256th on average, and the last 283 the 370th.
    let kept: Vec<usize> = (0..512)
        .filter(|&n| artifacts.get(&key(n)).is_some())
        .collect();
    assert!(kept.iter().sum::<usize>() / kept.len() > 320, "{kept:?}");
    // What neither can give is refused, once they gave all they held.
    assert!(!arbiter.admit(Held::reserved(0), 3600 * MIB, true));
    assert_eq!(artifacts.held(), 0);
    assert_eq!(artifacts.capacity(), 0);
}

#[test]
fn above_the_budget_elastic_memory_gives_in_turn_and_below_it_each_grows_by_its_share() {
    let pages = Pages::new(1024 * MIB, 2048 * MIB);
    let artifacts = artifacts();
    let held = artifacts.held();
    let shared = with_pages_and_artifacts(&pages, &artifacts);
    let watch = Watch::new(Arc::clone(&shared), pool(), Instant::now());
    // 256 MiB over the budget of 4096: the pages give them back, and the artifacts, which
    // are asked for nothing, may hold what they might.
    shared.slack.store(4352 * MIB, Ordering::Relaxed);
    watch.resize_elastic();
    assert_eq!(pages.capacity(), 768 * MIB);
    assert_eq!((artifacts.held(), artifacts.capacity()), (held, 1024 * MIB));
    // 1024 over it: the pages give the 768 they hold and the artifacts the rest, and
    // neither may hold more than it then does.
    shared.slack.store(5120 * MIB, Ordering::Relaxed);
    watch.resize_elastic();
    assert_eq!((pages.held(), pages.capacity()), (0, 0));
    let allowed = held - 256 * MIB;
    assert_eq!(artifacts.capacity(), allowed);
    assert!((allowed - MIB..=allowed).contains(&artifacts.held()));
    // An artifact that saves more is kept in the place of another.
    assert!(keep(&artifacts, 1000, (), MIB));
    assert!(artifacts.held() <= allowed);
    // 1024 below it, less the margin of 256: 768 more, of which each takes the share of
    // what it lacks, the pages 2048 MiB and the artifacts some 768.
    shared.slack.store(3072 * MIB, Ordering::Relaxed);
    watch.resize_elastic();
    let more = (pages.capacity(), artifacts.capacity() - allowed);
    assert!((558 * MIB..559 * MIB).contains(&more.0), "{more:?}");
    assert!((209 * MIB..210 * MIB).contains(&more.1), "{more:?}");
    assert!((768 * MIB - 2..=768 * MIB).contains(&(more.0 + more.1)));
    assert!(keep(&artifacts, 1001, (), MIB));
    assert!(artifacts.held() > allowed);
    // With more free than both lack, each may hold its limit.
    shared.slack.store(1024 * MIB, Ordering::Relaxed);
    watch.resize_elastic();
    assert_eq!(pages.capacity(), 2048 * MIB);
    assert_eq!(artifacts.capacity(), 1024 * MIB);
}

#[test]
fn artifacts_that_hold_nothing_change_nothing_for_the_pages() {
    // What the pages may hold after each of the same ticks, alone and beside artifacts.
    let capacities = |artifacts: Option<Arc<ArtifactCache>>| {
        let pages = Pages::new(1024 * MIB, 2048 * MIB);
        let mut elastic = vec![Arc::clone(&pages) as Arc<dyn ElasticMemory>];
        elastic.extend(artifacts.map(|artifacts| artifacts as Arc<dyn ElasticMemory>));
        let options = GovernorOptions {
            metadata_room: 0,
            ..options()
        };
        let shared = Arc::new(Shared::new(
            options,
            Box::leak(Box::new(ServerMemory::new())),
            Box::new(|| None),
            Box::new(|| 0),
            Box::new(|| 0),
            elastic,
        ));
        let watch = Watch::new(Arc::clone(&shared), pool(), Instant::now());
        // 256 MiB over the budget of 4096, then further below it at each tick.
        [4352, 3712, 3584, 3072, 1024].map(|anonymous| {
            shared.slack.store(anonymous * MIB, Ordering::Relaxed);
            watch.resize_elastic();
            pages.capacity() / MIB
        })
    };
    let alone = capacities(None);
    assert_eq!(alone, [768, 896, 1152, 1920, 2048]);
    // A server whose sessions reuse nothing has the cache all the same.
    let artifacts = ArtifactCache::new(1024 * MIB).unwrap();
    assert_eq!(capacities(Some(Arc::clone(&artifacts))), alone);
    assert_eq!(
        (artifacts.held(), artifacts.capacity()),
        (0, artifacts.limit())
    );
}

/// An artifact of a MiB, counted in the memory of a process for as long as anything holds
/// it.
struct Alive(Arc<AtomicUsize>);

impl Drop for Alive {
    fn drop(&mut self) {
        self.0.fetch_sub(MIB, Ordering::Relaxed);
    }
}

#[test]
fn artifacts_that_queries_use_stay_and_the_others_give_their_memory() {
    // Four artifacts of a MiB, of which a query uses the one that saves the least.
    let alive = Arc::new(AtomicUsize::new(4 * MIB));
    let artifacts = ArtifactCache::new(1024 * MIB).unwrap();
    for n in 1..=4 {
        assert!(keep(&artifacts, n, Alive(Arc::clone(&alive)), MIB));
    }
    let used = artifacts.peek(&key(1)).unwrap();
    // The process holds 3584 MiB beside those of them that are alive.
    let measured = Arc::clone(&alive);
    let read = move || {
        let anonymous = 3584 * MIB + measured.load(Ordering::Relaxed);
        Some(ProcessMemory {
            resident: anonymous,
            anonymous,
            swapped: 0,
        })
    };
    let options = GovernorOptions {
        metadata_room: 0,
        ..options()
    };
    let shared = Arc::new(Shared::new(
        options,
        Box::leak(Box::new(ServerMemory::new())),
        Box::new(read),
        Box::new(|| 0),
        Box::new(|| 0),
        vec![Arc::clone(&artifacts) as Arc<dyn ElasticMemory>],
    ));
    shared.measure();
    let arbiter = arbiter(&shared);
    // 509 more are a MiB beyond the budget. Evicting the artifact in use would free
    // nothing, and the query would be refused beside three that are free: the next one
    // goes.
    assert!(arbiter.admit(Held::reserved(0), 509 * MIB, true));
    assert_eq!(alive.load(Ordering::Relaxed), 3 * MIB);
    assert!(artifacts.peek(&key(1)).is_some() && artifacts.peek(&key(2)).is_none());
    // Once the others are gone, what only the one in use could give is refused, and it
    // still counts as held.
    assert!(!arbiter.admit(Held::reserved(0), 512 * MIB, true));
    assert_eq!(alive.load(Ordering::Relaxed), MIB);
    assert_eq!(artifacts.stats().entries, 1);
    assert!(artifacts.held() > MIB);
    drop(used);
    assert!(arbiter.admit(Held::reserved(0), 512 * MIB, true));
    assert_eq!((alive.load(Ordering::Relaxed), artifacts.held()), (0, 0));
}

/// The governor's thread, the pool of queries and a cache of artifacts over the memory of
/// this process as the OS counts it, with artifacts and a query that hold the memory they
/// account for. Queries and artifacts share `LAKESERVE_TEST_MEMORY_GIB` GiB (2 if unset)
/// beyond what the process holds at first.
///
/// It runs alone, as other tests would hold memory of the same process:
/// `cargo test -p lakeserve artifacts_give_the_memory -- --ignored --nocapture`.
#[test]
#[ignore = "measures the memory of the process, so it runs alone"]
fn artifacts_give_the_memory_they_hold_back_to_a_query_that_needs_it() {
    const CHUNK: usize = 16 * MIB;
    let room = std::env::var("LAKESERVE_TEST_MEMORY_GIB")
        .ok()
        .and_then(|gib| gib.parse::<usize>().ok())
        .unwrap_or(2)
        << 30;
    // What the process holds once freed memory is back with the OS.
    let anonymous = || {
        release_freed_memory(Purge::All);
        ProcessMemory::read().unwrap().anonymous
    };
    let base = anonymous();
    let budget = base + room;
    let options = GovernorOptions {
        budget,
        hard_limit: budget + room / 4,
        metadata_room: 0,
        light_allowance: 0,
        huge_page_slack: None,
    };
    let artifacts = ArtifactCache::new(room / 2).unwrap();
    let governor = MemoryGovernor(Arc::new(Shared::new(
        options,
        &lakeserve_memory::SERVER,
        Box::new(ProcessMemory::read),
        Box::new(|| 0),
        Box::new(|| 0),
        vec![Arc::clone(&artifacts) as Arc<dyn ElasticMemory>],
    )));
    // The pool is twice the room, so that only the governor bounds the query.
    let pool = Arc::new(ServerMemoryPool::new(
        Arc::new(SpillSharePool::new(2 * room)),
        room / 4,
        Some(governor.arbiter()),
    ));
    let _governor = governor.start(Arc::clone(&pool)).unwrap();
    let report = |what: &str, process: usize| {
        eprintln!(
            "{what}: process {} MiB of {} beyond its first {}, artifacts {} MiB (may hold {} \
                 of {}), queries {} MiB",
            process.saturating_sub(base) / MIB,
            room / MIB,
            base / MIB,
            artifacts.held() / MIB,
            artifacts.capacity() / MIB,
            artifacts.limit() / MIB,
            pool.reserved_by_queries() / MIB
        );
    };

    // Twice what the cache may hold passes through it: it holds its limit, no more.
    let mut peak = 0;
    let mut next = 0..;
    for n in next.by_ref().take(room / CHUNK) {
        assert!(keep(&artifacts, n, vec![1u8; CHUNK], CHUNK));
        assert!(artifacts.held() <= artifacts.limit());
        peak = peak.max(anonymous());
    }
    report("the cache is full", peak);
    assert!(artifacts.held() > artifacts.limit() - 2 * CHUNK);
    // The allocator takes about a hundredth more than the bytes of the artifacts.
    let overhead = artifacts.limit() / 32 + 2 * CHUNK;
    assert!(peak <= base + artifacts.limit() + overhead);
    assert!(artifacts.stats().evicted as usize >= room / CHUNK / 2 - 2);
    // What the cache holds, no query reserves.
    assert_eq!((pool.reserved(), pool.reserved_by_queries()), (0, 0));

    // A query that can spill takes seven eighths of the room: it is never refused, and the
    // process stays within its budget, as the artifacts give back what the query lacks.
    let query: Arc<dyn MemoryPool> = QueryMemoryPool::new(Arc::clone(&pool), QueryMemory::new());
    let consumer = MemoryConsumer::new("query")
        .with_can_spill(true)
        .register(&query);
    let mut held = Vec::new();
    let mut peak = 0;
    while consumer.size() < room / 8 * 7 {
        consumer.try_grow(CHUNK).unwrap();
        held.push(vec![2u8; CHUNK]);
        peak = peak.max(anonymous());
        if consumer.size().is_multiple_of(room / 8) {
            report("the query grows", peak);
        }
    }
    assert!(peak <= budget + 2 * CHUNK);
    assert!(artifacts.held() <= room / 8);
    assert_eq!(pool.reserved_by_queries(), consumer.size());
    assert_eq!(consumer.size(), held.len() * CHUNK);

    // Artifacts that arrive meanwhile take the place of others, not more memory.
    for n in next.by_ref().take(64) {
        keep(&artifacts, n, vec![1u8; CHUNK], CHUNK);
        assert!(artifacts.held() <= artifacts.capacity());
    }
    std::thread::sleep(5 * TICK);
    let process = anonymous();
    report("artifacts arrive beside the query", process);
    assert!(process <= budget + 2 * CHUNK);
    assert!(artifacts.held() <= room / 8);

    // What the server cannot give even without artifacts is refused, and the query keeps
    // what it holds.
    assert!(consumer.try_grow(room / 4).is_err());
    assert_eq!(artifacts.held(), 0);
    assert_eq!(pool.reserved_by_queries(), held.len() * CHUNK);
    let process = anonymous();
    report("the query is refused more than the server has", process);
    assert!(process <= budget);

    // Once the query ends the cache may hold its limit again, and does.
    drop((held, consumer, query));
    let ended = Instant::now();
    while artifacts.capacity() < artifacts.limit() && ended.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(TICK);
    }
    assert_eq!(artifacts.capacity(), artifacts.limit());
    assert_eq!(pool.reserved_by_queries(), 0);
    for n in next.by_ref().take(room / CHUNK) {
        assert!(keep(&artifacts, n, vec![1u8; CHUNK], CHUNK));
    }
    let process = anonymous();
    report("the query ended and the cache filled again", process);
    assert!(artifacts.held() > artifacts.limit() - 2 * CHUNK);
    assert!(process <= base + artifacts.limit() + overhead);

    // Evicted, the artifacts leave their memory to the OS, but for what the allocator keeps.
    artifacts.resize(0);
    let process = anonymous();
    report("the cache is emptied", process);
    assert!(process <= base + room / 16);
}
