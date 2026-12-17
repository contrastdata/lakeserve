//! What moving a piece of a steered scan from one worker to another would cost and save.
//!
//! The unit is a piece: a file range that a worker's scan streams take from their queue. A
//! worker's streams are slots that each read one piece at a time; a slot is free once its piece
//! is read. A piece of `b` bytes takes `b / rate` on a slot of the worker whose cache holds it,
//! and `cold + b * slowdown / rate` on another worker's, whose cache misses its blocks and whose
//! object store requests pay their first byte (and the footer the planning worker had). Times
//! are in microseconds from now; rates in bytes per second of one stream.
//!
//! Who finishes when is list scheduling: the pieces, in the order the streams take them, each go
//! to the slot that frees first. A move is worth it when the later of the two workers finishes
//! sooner with it than without it, which is what the stage waits for.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use lakeserve_execution::options::DistributedOptions;
use lakeserve_mesh::proto::{ScanProgress, ScanTimings};

/// A floor on a stream's rate, so that a worker with no measure yet is not taken for one that
/// never finishes: 16 KiB/s.
pub(crate) const MIN_RATE: f64 = (16 << 10) as f64;

/// The most pieces one release gives per slot of the thief, and at least [`MIN_MOVES`].
const MOVES_PER_THIEF_SLOT: usize = 4;
const MIN_MOVES: usize = 16;

/// The least that moving pieces must shorten the pair's finish by, net of the work they add, as a
/// share of the finish, and at least [`MIN_GAIN_US`]: a move that saves less is noise in the
/// estimates that decided it.
const MIN_GAIN_SHARE: f64 = 0.02;
const MIN_GAIN_US: f64 = 1_000.0;

/// The fixed cost, in microseconds, and the slowdown of a piece read from the cache of the worker
/// that owns it, at most: a block that owner holds reaches a reader in 3 to 4 ms, against tens of
/// milliseconds for an object store's first byte, and a stream reads it about as fast as from its
/// own cache.
const PEER_COLD_US: f64 = 2_000.0;
const PEER_COLD_SLOWDOWN: f64 = 1.2;
const STORE_ROUND_TRIPS: f64 = 4.0;

/// The fixed cost, in microseconds, and the slowdown of a piece read away from the worker that
/// caches it, from where it comes: from object storage, `store_us` and `store_slowdown` (the
/// session's `dynamic_scans_cold_us` and `dynamic_scans_cold_percent`); from its owner's cache,
/// when the workers read one another's caches (`peer_reads`), no more than a peer's read takes.
pub(crate) fn cold_costs(store_us: f64, store_slowdown: f64, peer_reads: bool) -> (f64, f64) {
    match peer_reads {
        true => (
            store_us.min(PEER_COLD_US),
            store_slowdown.min(PEER_COLD_SLOWDOWN),
        ),
        false => (store_us, store_slowdown),
    }
}

/// Seconds per byte in the local cache. A range history identifies readers,
/// not individual blocks still in RAM. Use the worker's measured mix of
/// immediate reads (including the page cache) and blocking file reads.
pub(crate) fn local_seconds(sample: ScanTimings) -> f64 {
    let disk = f64::from(sample.disk_permille.min(1000)) / 1000.0;
    let time = |rate: u64| if rate == 0 { 0.0 } else { 1.0 / rate as f64 };
    (1.0 - disk) * time(sample.memory_bytes_per_second) + disk * time(sample.disk_bytes_per_second)
}

/// The owner's CPU occupied per byte. With no sample, retain the estimate
/// for reading, encrypting and sending cached blocks on Graviton.
pub(crate) fn serving_seconds(sample: ScanTimings) -> f64 {
    match sample.served_bytes_per_cpu_second {
        0 => 1.0 / 8e9,
        // Polling excludes transport and work on blocking threads.
        // It is a lower bound on the total cost to serve the bytes.
        rate => (1.0 / rate as f64).max(1.0 / 8e9),
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Priors {
    pub(crate) rate: f64,
    pub(crate) cold_us: f64,
    pub(crate) cold_slowdown: f64,
    pub(crate) store_costs: (f64, f64),
    pub(crate) measure: bool,
    pub(crate) measure_rate: bool,
}

impl Priors {
    pub(crate) fn new(options: &DistributedOptions, peers: bool) -> Self {
        let store_costs = (
            options.dynamic_scans_cold_us as f64,
            options.dynamic_scans_cold_percent as f64 / 100.0,
        );
        let (cold_us, cold_slowdown) = cold_costs(store_costs.0, store_costs.1, peers);
        let defaults = DistributedOptions::default();
        Self {
            rate: options.dynamic_scans_prior_rate as f64,
            cold_us,
            cold_slowdown,
            store_costs,
            measure_rate: options.dynamic_scans_prior_rate == defaults.dynamic_scans_prior_rate,
            measure: peers
                && options.dynamic_scans_cold_us == defaults.dynamic_scans_cold_us
                && options.dynamic_scans_cold_percent == defaults.dynamic_scans_cold_percent,
        }
    }

    pub(crate) fn observed(mut self, timings: Option<ScanTimings>) -> Self {
        let Some(sample) = timings.filter(|_| self.measure) else {
            return self;
        };
        if sample.store_first_byte_us > 0 {
            self.store_costs.0 = STORE_ROUND_TRIPS * sample.store_first_byte_us as f64;
        }
        // Fetch and CPU work overlap. A measured stream rate during
        // execution already includes its reads, so only limit the prior.
        let local = local_seconds(sample);
        if self.measure_rate && local > 0.0 {
            self.rate = self.rate.min(1.0 / local);
        }
        if sample.held_read_us > 0 && sample.held_bytes_per_second > 0 {
            self.cold_us = sample.held_read_us as f64;
            self.cold_slowdown = 1.0 + self.rate / sample.held_bytes_per_second as f64;
        }
        self.cold_us = self.cold_us.min(self.store_costs.0);
        self.cold_slowdown = self.cold_slowdown.min(self.store_costs.1);
        self
    }

    /// The initial assignment can fetch through a remote owner. A later
    /// steal asks only for held blocks and pays the direct store price on a miss.
    pub(crate) fn through_owner(self, sample: ScanTimings) -> (f64, f64) {
        if !self.measure || sample.fetching_read_us == 0 || sample.fetching_bytes_per_second == 0 {
            return self.store_costs;
        }
        // The owner may already have a fetch in flight. Its read cannot beat
        // a hit, and a late read races a direct store request.
        (
            (STORE_ROUND_TRIPS * sample.fetching_read_us as f64)
                .clamp(self.cold_us, self.store_costs.0),
            (1.0 + self.rate / sample.fetching_bytes_per_second as f64)
                .clamp(self.cold_slowdown, self.store_costs.1),
        )
    }

    pub(crate) fn speed(self, rate: f64) -> Speed {
        Speed {
            rate: rate.max(MIN_RATE),
            cold_us: self.cold_us,
            cold_slowdown: self.cold_slowdown.max(1.0),
        }
    }
}

/// How fast a worker's streams read, and what a piece costs there when its cache is cold.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Speed {
    /// Bytes per second of one stream, on pieces whose cache is warm.
    pub(crate) rate: f64,
    /// The fixed cost of a piece read away from its cache: first bytes, footer.
    pub(crate) cold_us: f64,
    /// How much slower the bytes of such a piece read, as a factor (1 if as fast).
    pub(crate) cold_slowdown: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Access {
    Local,
    Peer,
    Store,
}

impl Access {
    pub(crate) fn for_reader(holders: u64, reader: u64, owner_held: impl FnOnce() -> bool) -> Self {
        if holders & reader != 0 {
            Self::Local
        } else if owner_held() {
            Self::Peer
        } else {
            Self::Store
        }
    }
}

impl Speed {
    pub(crate) fn for_access(self, access: Access, store: (f64, f64)) -> Self {
        let (cold_us, cold_slowdown) = match access {
            Access::Local => (0.0, 1.0),
            Access::Peer => return self,
            Access::Store => store,
        };
        Self {
            cold_us,
            cold_slowdown,
            ..self
        }
    }

    /// The time a piece of `bytes` takes on one stream.
    pub(crate) fn warm_us(&self, bytes: u64) -> f64 {
        bytes as f64 * 1e6 / self.rate.max(MIN_RATE)
    }

    /// The time a piece of `bytes` that another worker's cache holds takes on one stream.
    pub(crate) fn cold_us(&self, bytes: u64) -> f64 {
        self.cold_us + self.warm_us(bytes) * self.cold_slowdown.max(1.0)
    }
}

/// When the slots of a worker are free, as a min-heap.
#[derive(Debug, Clone)]
pub(crate) struct Slots(BinaryHeap<Reverse<Time>>);

/// A time that orders as a total order; NaN never arises from the model's arithmetic.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Time(f64);

impl Eq for Time {}

impl PartialOrd for Time {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Time {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

impl Slots {
    /// How many slots there are.
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    /// Slots free at `free`, from now; at least one.
    pub(crate) fn new(free: impl IntoIterator<Item = f64>) -> Self {
        let mut heap: BinaryHeap<Reverse<Time>> = free
            .into_iter()
            .map(|t| Reverse(Time(t.max(0.0))))
            .collect();
        if heap.is_empty() {
            heap.push(Reverse(Time(0.0)));
        }
        Self(heap)
    }

    /// Every slot delayed until `at` at the earliest: work that a message must reach first.
    pub(crate) fn not_before(self, at: f64) -> Self {
        Self::new(self.0.into_iter().map(|Reverse(Time(t))| t.max(at)))
    }

    /// When the first slot is free.
    pub(crate) fn first_free(&self) -> f64 {
        self.0.peek().map_or(0.0, |Reverse(Time(t))| *t)
    }

    /// Runs a piece that takes `cost` on the first free slot; returns when it ends.
    pub(crate) fn run(&mut self, cost: f64) -> f64 {
        let Reverse(Time(start)) = self.0.pop().unwrap_or(Reverse(Time(0.0)));
        let end = start + cost.max(0.0);
        self.0.push(Reverse(Time(end)));
        end
    }

    /// When every slot is free.
    pub(crate) fn makespan(&self) -> f64 {
        self.0.iter().map(|Reverse(Time(t))| *t).fold(0.0, f64::max)
    }

    /// When each slot is free, earliest first.
    pub(crate) fn free_times(&self) -> Vec<f64> {
        let mut free: Vec<f64> = self.0.iter().map(|Reverse(Time(t))| *t).collect();
        free.sort_by(f64::total_cmp);
        free
    }

    /// When the last of `costs`, run in order, ends, and every slot is free.
    pub(crate) fn makespan_of(&self, costs: impl IntoIterator<Item = f64>) -> f64 {
        let mut slots = self.clone();
        for cost in costs {
            slots.run(cost);
        }
        slots.makespan()
    }
}

/// A group of queued pieces that move together: the parts of one range, which only move whole.
#[derive(Debug, Clone)]
pub(crate) struct Candidate {
    /// The pieces' positions in the victim's queue.
    pub(crate) positions: Vec<usize>,
    pub(crate) read_us: Option<f64>,
    pub(crate) bytes: u64,
}

/// A victim's queue and slots, and the thief's.
pub(crate) struct Release<'a> {
    /// The victim's queued pieces in the order its streams take them: the bytes of each.
    pub(crate) queue: &'a [u64],
    /// When the victim's slots are free of what they read now.
    pub(crate) victim_slots: Slots,
    pub(crate) victim: Speed,
    /// When the thief's slots are free, once a piece given could reach them.
    pub(crate) thief_slots: Slots,
    pub(crate) thief: Speed,
    /// How busy the thief's CPU is, as a share of it (1 if unknown): the share of the work a move
    /// adds there, reading cold what the victim would read warm, that other queries lose.
    pub(crate) thief_busy: f64,
}

impl Release<'_> {
    /// The candidates to give, in the order considered, from those the queue's streams would
    /// take last: the run of them, from the first, that most shortens the time until the later of
    /// the two finishes, net of the work it adds taken from other queries, if by more than the
    /// noise in the estimates; at most a few per stream of the thief, which asks again for more.
    ///
    /// A moved piece costs the thief its cold time where the victim would spend its warm time;
    /// what that adds is taken from the other queries on the thief, in the share its CPU is busy,
    /// and its object store reads and cache space besides (the cold cost). So a worker slowed by
    /// load, or by slow ranges, gives up pieces whatever the load, as the thief reads them in less
    /// than the victim would; streams that end a little apart, as in any balanced scan, keep
    /// theirs while the cluster is busy, as moving them only adds work. This is how Mantri decides
    /// to restart a straggler: when that saves resources, not just time.
    ///
    /// Runs are weighed whole rather than piece by piece: one piece of a long queue saves too
    /// little to count alone, and while the victim's streams end together, giving the last piece
    /// of one of them saves nothing until the others give theirs.
    pub(crate) fn choose(&self, candidates: &[Candidate]) -> Vec<usize> {
        let (best, threshold, chosen) = self.best(candidates);
        if best <= threshold {
            return vec![];
        }
        chosen
    }

    /// The most that a run of `candidates` from the first shortens the pair's finish by, net of
    /// the work it adds; the least that [`Self::choose`] requires; and that run.
    pub(crate) fn best(&self, candidates: &[Candidate]) -> (f64, f64, Vec<usize>) {
        let mut given: Vec<bool> = vec![false; self.queue.len()];
        let mut chosen = vec![];
        let mut thief = self.thief_slots.clone();
        let start = self.finish(&given, &thief);
        let busy = self.thief_busy.clamp(0.0, 1.0);
        let (mut best, mut best_len) = (0.0, 0);
        let mut added = 0.0;
        let most = (MOVES_PER_THIEF_SLOT * self.thief_slots.len()).max(MIN_MOVES);
        for (index, candidate) in candidates.iter().enumerate() {
            if chosen.len() >= most {
                break;
            }
            if candidate
                .positions
                .iter()
                .any(|&p| p >= given.len() || given[p])
            {
                continue;
            }
            for &p in &candidate.positions {
                given[p] = true;
            }
            let cold = candidate
                .read_us
                .unwrap_or_else(|| self.thief.cold_us(candidate.bytes));
            thief.run(cold);
            added += cold - self.victim.warm_us(candidate.bytes);
            chosen.push(index);
            let net = start - self.finish(&given, &thief) - busy * added.max(0.0);
            if net > best {
                (best, best_len) = (net, chosen.len());
            }
            // Past the point where the thief ends last, every further piece only delays it.
            if thief.makespan() >= start {
                break;
            }
        }
        chosen.truncate(best_len);
        (best, (start * MIN_GAIN_SHARE).max(MIN_GAIN_US), chosen)
    }

    /// When the later of the two finishes: the victim with what it keeps, the thief with `thief`.
    fn finish(&self, given: &[bool], thief: &Slots) -> f64 {
        let kept = self
            .queue
            .iter()
            .zip(given)
            .filter(|(_, given)| !**given)
            .map(|(bytes, _)| self.victim.warm_us(*bytes));
        self.victim_slots.makespan_of(kept).max(thief.makespan())
    }
}

/// The candidates of a queue, from the back: each piece alone, or the parts of one range
/// together when all of them are still queued (`range_of` gives a piece's range and its parts'
/// count, or `None` for a piece that is no part). A range some of whose parts a stream took
/// stays where it is.
pub(crate) fn candidates_from_back<K: Eq + std::hash::Hash + Clone>(
    bytes: &[u64],
    range_of: impl Fn(usize) -> Option<(K, usize)>,
) -> Vec<Candidate> {
    let mut parts: std::collections::HashMap<K, Vec<usize>> = Default::default();
    let mut order = vec![];
    for position in (0..bytes.len()).rev() {
        match range_of(position) {
            None => order.push(Ok(position)),
            Some((key, of)) => {
                let positions = parts.entry(key.clone()).or_default();
                if positions.is_empty() {
                    order.push(Err((key, of)));
                }
                positions.push(position);
            }
        }
    }
    order
        .into_iter()
        .filter_map(|entry| match entry {
            Ok(position) => Some(Candidate {
                positions: vec![position],
                read_us: None,
                bytes: bytes[position],
            }),
            Err((key, of)) => {
                let mut positions = parts.remove(&key)?;
                (positions.len() == of).then(|| {
                    positions.sort_unstable();
                    Candidate {
                        read_us: None,
                        bytes: positions.iter().map(|&p| bytes[p]).sum(),
                        positions,
                    }
                })
            }
        })
        .collect()
}

/// The rate at which a thief would read a victim's pieces, from what each shows: never above
/// the thief's own measured `thief` rate, and above the victim's `own` rate only as far as
/// evidence says the victim is slowed where the thief is not. Either the scan's other tasks read
/// their pieces at `peers` (the median of their measured rates), or the victim's CPU demand exceeds
/// the thief's. A stream gets the share of a CPU that the demand on it leaves (processor sharing:
/// `1 / max(demand, 1)`), so the victim's streams would read its pieces `max(victim, 1) /
/// max(thief, 1)` times as fast where the thief's streams run. The thief's own rate is measured
/// on its own pieces, which may be smaller or prune more: it says how fast the thief is, not how
/// fast the victim's pieces read. Demands are in thousandths, as workers report them.
pub(crate) fn thief_rate(
    own: f64,
    thief: f64,
    peers: Option<f64>,
    victim_demand: Option<u32>,
    thief_demand: Option<u32>,
) -> f64 {
    let share = |demand: u32| (f64::from(demand) / 1000.0).max(1.0);
    let mut ceiling = own;
    if let Some(peers) = peers {
        ceiling = ceiling.max(peers);
    }
    if let (Some(victim), Some(thief)) = (victim_demand, thief_demand) {
        ceiling = ceiling.max(own * share(victim) / share(thief));
    }
    thief.min(ceiling)
}

/// Whether moving any piece from a victim whose streams end in `victim_finish` to a thief whose
/// first stream is free in `thief_free` could shorten the pair's finish by more than the noise
/// that [`Release::choose`] requires, at best: the thief ends a piece no sooner than its fixed cold
/// cost `cold_us` after its first stream is free, and the work a move adds counts for nothing.
/// What it rules out, no release passes.
pub(crate) fn could_gain(victim_finish: f64, thief_free: f64, cold_us: f64) -> bool {
    let best = victim_finish - (thief_free + cold_us.max(0.0));
    best > (victim_finish * MIN_GAIN_SHARE).max(MIN_GAIN_US)
}

/// How much later than it last told a worker's queue may end before the worker tells again: a
/// share of the time it had left, and at least [`REPORT_SLACK_US`]. The coordinator takes a
/// queue to run that much slower than it was told, so that a release it rules out stays ruled
/// out until it hears otherwise.
pub(crate) const REPORT_SLACK: f64 = 0.1;
pub(crate) const REPORT_SLACK_US: f64 = 1_000.0;

/// The share of the gain that the victim requires ([`Release::choose`]) that the coordinator
/// requires before it asks. List scheduling is not monotone in a queue's speed: a victim that
/// read slower than it reported may have its streams free in another order, so that a move
/// saves it more than it would have. Asking at half the gain lets every such release through in
/// the property test of a wide range of queues, at about one ask in eight that the victim
/// refuses.
const ASK_GAIN_SHARE: f64 = 0.5;

/// The thief as a release weighs it: its slots, once a piece given could reach them
/// `latency_us` from now, and how fast it would read the victim's pieces ([`thief_rate`]), with
/// its own cold costs. The victim decides with this and so does the coordinator, before it asks.
pub(crate) fn thief_side(
    thief: &ScanProgress,
    latency_us: f64,
    victim_rate: f64,
    peer_rate: Option<u64>,
    victim_demand: Option<u32>,
    thief_demand: Option<u32>,
) -> (Slots, Speed) {
    let rate = thief_rate(
        victim_rate,
        thief.rate as f64,
        peer_rate.map(|peers| peers as f64),
        victim_demand,
        thief_demand,
    );
    let speed = Speed {
        rate: rate.max(MIN_RATE),
        cold_us: thief.cold_cost as f64,
        cold_slowdown: (f64::from(thief.cold_slowdown) / 1000.0).max(1.0),
    };
    let slots = match thief.free_in.is_empty() {
        true => Slots::new(std::iter::repeat_n(0.0, thief.streams.max(1) as usize)),
        false => Slots::new(thief.free_in.iter().map(|t| *t as f64)),
    }
    .not_before(latency_us);
    (slots, speed)
}

/// A victim's slots and queue `age_us` after it reported them, from when each stream was free of
/// its piece (`inflight_free_in`) and the bytes of the pieces queued, read at `speed`: each
/// stream, as it freed, took the next piece. Returns when the slots are free, from now, and the
/// pieces still queued.
pub(crate) fn project<'a>(
    inflight_free_in: &[u64],
    queued: &'a [u64],
    speed: Speed,
    age_us: f64,
) -> (Slots, &'a [u64]) {
    let mut slots = Slots::new(inflight_free_in.iter().map(|t| *t as f64));
    let mut taken = 0;
    while taken < queued.len() && slots.first_free() < age_us {
        slots.run(speed.warm_us(queued[taken]));
        taken += 1;
    }
    let slots = Slots::new(slots.free_times().into_iter().map(|t| t - age_us));
    (slots, &queued[taken..])
}

/// The worker that asks for pieces, as a release would tell the worker asked of it.
pub(crate) struct Asker<'a> {
    /// Its progress, as of now.
    pub(crate) thief: &'a ScanProgress,
    /// How busy its CPU is, as a share of it; all of it if unknown.
    pub(crate) busy: Option<f64>,
    /// The median of the scan's measured rates, and the asker's CPU demand.
    pub(crate) peer_rate: Option<u64>,
    pub(crate) thief_demand: Option<u32>,
    /// When a piece given could reach it, from now.
    pub(crate) latency_us: f64,
}

/// Whether a victim that reported `victim` `age_us` ago could give the asker any piece, by its
/// own test ([`Release::choose`]): on its queue as it would stand now had its streams read on at
/// the rate it reported, less the slack it may fall behind before it tells again
/// ([`REPORT_SLACK`]). What this rules out, the victim would refuse, as long as it read no slower
/// than that, by a gain of [`ASK_GAIN_SHARE`] of what the victim requires. Ranges whose parts only
/// move together are weighed piece by piece. Needs the victim's queued pieces (`queued_pieces`)
/// and in-flight slots.
pub(crate) fn may_release(
    victim: &ScanProgress,
    age_us: f64,
    asker: &Asker<'_>,
    victim_demand: Option<u32>,
) -> bool {
    let speed = Speed {
        rate: (victim.rate as f64 / (1.0 + REPORT_SLACK)).max(MIN_RATE),
        cold_us: victim.cold_cost as f64,
        cold_slowdown: (f64::from(victim.cold_slowdown) / 1000.0).max(1.0),
    };
    // The pieces in flight are as late as the rest, as the victim works out what is left of them
    // at its rate.
    let inflight: Vec<u64> = victim
        .inflight_free_in
        .iter()
        .map(|t| (*t as f64 * (1.0 + REPORT_SLACK)) as u64)
        .collect();
    let (slots, queue) = project(&inflight, &victim.queued_pieces, speed, age_us);
    if queue.is_empty() {
        return false;
    }
    let victim_slots = Slots::new(slots.free_times().into_iter().map(|t| t + REPORT_SLACK_US));
    let (thief_slots, thief) = thief_side(
        asker.thief,
        asker.latency_us,
        victim.rate as f64,
        asker.peer_rate,
        victim_demand,
        asker.thief_demand,
    );
    let candidates = candidates_from_back(queue, |_| None::<((), usize)>);
    let release = Release {
        queue,
        victim_slots,
        victim: speed,
        thief_slots,
        thief,
        thief_busy: asker.busy.unwrap_or(1.0),
    };
    let (best, threshold, _) = release.best(&candidates);
    best > threshold * ASK_GAIN_SHARE
}

/// Whether a worker that asks for more should get a piece that the coordinator holds for
/// another worker, its home, whose cache holds it: if the asker would finish it sooner than the
/// home, which gets to it once it is through its queue (`home_free_in`), by more than the noise
/// in the estimates and the work reading it cold adds, in the share the asker is `asker_busy`,
/// as [`Release::choose`] weighs it.
pub(crate) fn give_away(
    bytes: u64,
    asker: &Slots,
    asker_speed: &Speed,
    asker_busy: f64,
    home_free_in: f64,
    home: &Speed,
) -> bool {
    let cold = asker_speed.cold_us(bytes);
    let warm = home.warm_us(bytes);
    let here = asker.first_free() + cold;
    let there = home_free_in + warm;
    move_gain(there, here, cold - warm, asker_busy) > 0.0
}

pub(crate) fn move_gain(home_end: f64, away_end: f64, extra: f64, busy: f64) -> f64 {
    let added = busy.clamp(0.0, 1.0) * extra.max(0.0);
    home_end - away_end - added - (home_end * MIN_GAIN_SHARE).max(MIN_GAIN_US)
}

/// A worker's estimate of how fast its streams read, from the pieces they took and finished:
/// the bytes done, counting half of those in flight, over the time the streams had. A worker that
/// finished nothing for long reads as slow as it is, not as fast as a prior.
///
/// A piece is taken and finished by the key its queue costs it by, and counts for the bytes it
/// reads: a part of a range its share of the range.
#[derive(Debug, Clone, Default)]
pub(crate) struct RateEstimate {
    /// When the first piece was taken, in microseconds of the scan's clock.
    first: Option<u64>,
    taken: u64,
    finished: u64,
    /// The pieces finished.
    finished_count: u64,
    /// The pieces taken and not finished, in the order taken. A stream holds one it reads and,
    /// planning ahead, the next few.
    inflight: std::collections::VecDeque<Inflight>,
}

#[derive(Debug, Clone, Copy)]
struct Inflight {
    key: u64,
    bytes: u64,
    /// When it was taken.
    at: u64,
}

/// The least time a scan runs before its own measure replaces the prior.
const MIN_MEASURED_US: u64 = 50_000;

impl RateEstimate {
    /// A stream took a piece of `bytes` at `now`, which its queue costs at `key`.
    pub(crate) fn taken(&mut self, key: u64, bytes: u64, now: u64) {
        self.first.get_or_insert(now);
        self.taken += bytes;
        self.inflight.push_back(Inflight {
            key,
            bytes,
            at: now,
        });
    }

    /// A stream finished a piece its queue costs at `key`: the oldest in flight of that key, or
    /// else the oldest.
    pub(crate) fn finished(&mut self, key: u64) {
        let position = self
            .inflight
            .iter()
            .position(|piece| piece.key == key)
            .unwrap_or(0);
        if let Some(piece) = self.inflight.remove(position) {
            self.finished += piece.bytes;
            self.finished_count += 1;
        }
    }

    /// What the estimate rests on, for logs.
    pub(crate) fn describe(&self, now: u64) -> String {
        format!(
            "taken {} finished {} inflight {} in {} over {} us",
            self.taken,
            self.finished,
            self.inflight_bytes(),
            self.inflight.len(),
            self.first.map_or(0, |first| now.saturating_sub(first)),
        )
    }

    pub(crate) fn taken_bytes(&self) -> u64 {
        self.taken
    }

    pub(crate) fn inflight_bytes(&self) -> u64 {
        self.inflight.iter().map(|piece| piece.bytes).sum()
    }

    /// Whether the rate is measured: a piece finished, and the streams ran long enough that
    /// their first pieces' start says little. Until then the scan shows nothing of how fast it
    /// is, slow or fast, and gives up nothing for being slow.
    pub(crate) fn measured(&self, now: u64) -> bool {
        self.finished_count > 0
            && self
                .first
                .is_some_and(|first| now.saturating_sub(first) >= MIN_MEASURED_US)
    }

    /// Bytes per second of one stream of `streams`: measured once the scan ran long enough,
    /// else `prior`, but never more than the bytes it got through allow.
    ///
    /// The pieces the streams read now count half done; those taken ahead of them, which a
    /// stream starts only once it is through the one it reads, count nothing, as no time went
    /// to them yet.
    pub(crate) fn rate(&self, now: u64, streams: usize, prior: f64) -> f64 {
        let Some(first) = self.first else {
            return prior.max(MIN_RATE);
        };
        let elapsed = now.saturating_sub(first).max(1) as f64;
        let reading: u64 = self
            .inflight
            .iter()
            .take(streams.max(1))
            .map(|piece| piece.bytes)
            .sum();
        let streams = streams.max(1) as f64;
        let done = self.finished as f64 + reading as f64 / 2.0;
        let measured = done * 1e6 / (elapsed * streams);
        // Bytes the streams got through at most: all they took, as if each piece in flight had
        // just finished.
        let ceiling = self.taken as f64 * 1e6 / (elapsed * streams);
        let rate = if now.saturating_sub(first) < MIN_MEASURED_US && self.finished == 0 {
            prior.min(ceiling.max(prior / 4.0))
        } else {
            measured
        };
        rate.max(MIN_RATE)
    }

    /// When each of `streams` streams is free of the pieces it holds, from now, at `rate`: the
    /// oldest pieces in flight, one per stream, continued from when they were taken, and those
    /// planned ahead after them, whole, on the stream that frees first.
    pub(crate) fn slots(&self, now: u64, streams: usize, rate: f64) -> Slots {
        let streams = streams.max(1);
        let mut slots = Slots::new(std::iter::repeat_n(0.0, streams));
        for (index, piece) in self.inflight.iter().enumerate() {
            let total = piece.bytes as f64 * 1e6 / rate.max(MIN_RATE);
            let left = match index < streams {
                true => (total - now.saturating_sub(piece.at) as f64).max(0.0),
                false => total,
            };
            slots.run(left);
        }
        slots
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1 << 20;

    fn speed(rate_mib: f64) -> Speed {
        Speed {
            rate: rate_mib * MIB as f64,
            cold_us: 0.0,
            cold_slowdown: 1.0,
        }
    }

    fn singles(bytes: &[u64]) -> Vec<Candidate> {
        candidates_from_back(bytes, |_| None::<((), usize)>)
    }

    #[test]
    fn reader_measurements_price_remote_work_but_not_local_hits_or_overrides() {
        let mut options = DistributedOptions::default();
        let fallback = Priors::new(&options, true);
        assert_eq!(fallback.observed(None), fallback);
        let timings = Some(ScanTimings {
            store_first_byte_us: 18_000,
            held_read_us: 4_000,
            held_bytes_per_second: 512 * MIB,
            ..Default::default()
        });
        let measured = fallback.observed(timings);
        assert_eq!(measured.store_costs.0, 72_000.0);
        let slow = fallback.observed(Some(ScanTimings {
            store_first_byte_us: 32_000,
            ..Default::default()
        }));
        assert_eq!(slow.store_costs.0, 128_000.0);
        assert_eq!(slow.cold_us, fallback.cold_us);
        assert_eq!(measured.cold_us, 4_000.0);
        assert_eq!(measured.cold_slowdown, 1.25);
        let local = measured
            .speed(100.0)
            .for_access(Access::Local, measured.store_costs);
        assert_eq!(local.cold_us(100), local.warm_us(100));
        let plain = Priors::new(&options, false);
        assert_eq!(plain.observed(timings), plain);
        options.dynamic_scans_cold_us = 50_000;
        let manual = Priors::new(&options, true);
        assert_eq!(manual.observed(timings), manual);
    }

    #[test]
    fn local_read_cost_is_the_byte_weighted_service_time_and_expires_with_the_report() {
        let prior = Priors::new(&DistributedOptions::default(), true);
        let mut sample = ScanTimings {
            memory_bytes_per_second: 256 * MIB,
            disk_bytes_per_second: 32 * MIB,
            ..Default::default()
        };
        assert_eq!(prior.observed(Some(sample)).rate, prior.rate);
        sample.disk_permille = 500;
        let limited = prior.observed(Some(sample));
        assert_eq!(limited.rate, (512 * MIB) as f64 / 9.0);
        sample.disk_permille = 1000;
        assert_eq!(prior.observed(Some(sample)).rate, (32 * MIB) as f64);
        assert_eq!(prior.observed(None), prior);
        let options = DistributedOptions {
            dynamic_scans_prior_rate: 96 * MIB,
            ..Default::default()
        };
        let explicit = Priors::new(&options, true);
        assert_eq!(explicit.observed(Some(sample)).rate, explicit.rate);
    }

    #[test]
    fn serving_a_block_costs_at_least_the_unmeasured_transport() {
        let mut sample = ScanTimings::default();
        assert_eq!(serving_seconds(sample), 1.0 / 8e9);
        sample.served_bytes_per_cpu_second = 16_000_000_000;
        assert_eq!(serving_seconds(sample), 1.0 / 8e9);
        sample.served_bytes_per_cpu_second = 4_000_000_000;
        assert_eq!(serving_seconds(sample), 1.0 / 4e9);
    }

    #[test]
    fn a_fetch_in_progress_changes_only_the_price_through_the_owner() {
        let prior = Priors::new(&DistributedOptions::default(), true);
        let sample = ScanTimings {
            store_first_byte_us: 20_000,
            fetching_read_us: 8_000,
            fetching_bytes_per_second: 256 * MIB,
            ..Default::default()
        };
        let measured = prior.observed(Some(sample));
        assert_eq!(measured.store_costs, (80_000.0, 2.0));
        assert_eq!(measured.through_owner(sample), (32_000.0, 1.5));
        assert_eq!(
            measured.through_owner(ScanTimings::default()),
            measured.store_costs
        );
        let quick = ScanTimings {
            fetching_read_us: 10,
            fetching_bytes_per_second: 4096 * MIB,
            ..sample
        };
        assert_eq!(
            measured.through_owner(quick),
            (measured.cold_us, measured.cold_slowdown)
        );
        let late = ScanTimings {
            fetching_read_us: 100_000,
            fetching_bytes_per_second: MIB,
            ..sample
        };
        assert_eq!(measured.through_owner(late), measured.store_costs);
    }

    #[test]
    fn a_slow_peer_costs_no_more_than_the_store_and_samples_are_independent() {
        let prior = Priors::new(&DistributedOptions::default(), true);
        let measured = prior.observed(Some(ScanTimings {
            held_read_us: 150_000,
            held_bytes_per_second: 1,
            ..Default::default()
        }));
        assert_eq!(measured.store_costs, prior.store_costs);
        assert_eq!(
            (measured.cold_us, measured.cold_slowdown),
            prior.store_costs
        );
    }

    #[test]
    fn a_short_queue_is_worth_moving_for_a_hit_but_not_a_store_read() {
        let queue = [MIB; 6];
        let thief = Speed {
            cold_us: 2_000.0,
            cold_slowdown: 1.2,
            ..speed(100.0)
        };
        let release = Release {
            queue: &queue,
            victim_slots: Slots::new([0.0]),
            victim: speed(100.0),
            thief_slots: Slots::new([0.0]),
            thief,
            thief_busy: 0.0,
        };
        let choose = |access| {
            let mut candidates = singles(&queue);
            let cost = thief.for_access(access, (100_000.0, 2.0));
            for candidate in &mut candidates {
                candidate.read_us = Some(cost.cold_us(candidate.bytes));
            }
            release.choose(&candidates)
        };
        assert!(choose(Access::Store).is_empty());
        assert!(!choose(Access::Peer).is_empty());
        assert_eq!(choose(Access::Local).len(), 3);
    }

    #[test]
    fn a_reported_queue_is_projected_as_its_streams_would_have_read_it() {
        // Two streams free in 2 and 9 ms, three pieces of 5 ms queued: 4 ms later the first
        // stream took one at 2 ms (free at 7 ms), the queue holds two, and the streams are free in
        // 3 and 5 ms.
        let speed = Speed {
            rate: 1e6,
            cold_us: 0.0,
            cold_slowdown: 1.0,
        };
        let pieces = [5_000, 5_000, 5_000];
        let (slots, queue) = project(&[2_000, 9_000], &pieces, speed, 4_000.0);
        assert_eq!(queue.len(), 2);
        assert_eq!(slots.free_times(), [3_000.0, 5_000.0]);
        // 20 ms later all of it was taken; the last piece ends 1 ms after.
        let (slots, queue) = project(&[2_000, 9_000], &pieces, speed, 20_000.0);
        assert!(queue.is_empty());
        assert_eq!(slots.free_times(), [0.0, 0.0]);
        let (slots, _) = project(&[2_000, 9_000], &pieces, speed, 13_000.0);
        assert_eq!(slots.free_times(), [0.0, 1_000.0]);
    }

    /// A small generator for the property tests, deterministic so that a failure repeats.
    struct Lcg(u64);

    impl Lcg {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            self.0 >> 33
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n.max(1)
        }

        fn unit(&mut self) -> f64 {
            self.below(1 << 20) as f64 / (1 << 20) as f64
        }
    }

    /// Whatever the victim would give up when asked, the coordinator lets the ask through, by
    /// what the victim reported before: as long as the victim read no slower since, its pieces in
    /// flight as its queued ones, than the slack it tells again past, and whether the cluster is
    /// busy or idle, the thief fast or slow, the pieces even or skewed.
    #[test]
    fn the_coordinator_never_rules_out_a_release_the_victim_would_make() {
        let mut rng = Lcg(7);
        let (mut passed, mut asked) = (0, 0);
        for _ in 0..20_000 {
            let streams = 1 + rng.below(8) as usize;
            let rate = (1 + rng.below(400)) * MIB / 4;
            let reported_speed = Speed {
                rate: rate as f64,
                cold_us: rng.below(20_000) as f64,
                cold_slowdown: 1.0 + rng.unit(),
            };
            let inflight: Vec<u64> = (0..streams).map(|_| rng.below(200_000)).collect();
            let skewed = rng.below(2) == 0;
            let pieces: Vec<u64> = (0..rng.below(40))
                .map(|_| match skewed && rng.below(5) == 0 {
                    true => (1 + rng.below(64)) * MIB,
                    false => (1 + rng.below(8 * MIB)) * 4,
                })
                .collect();
            let report = ScanProgress {
                streams: streams as u32,
                queued: pieces.len() as u32,
                rate,
                cold_cost: reported_speed.cold_us as u64,
                cold_slowdown: (reported_speed.cold_slowdown * 1000.0) as u32,
                measured: true,
                inflight_free_in: inflight.clone(),
                queued_pieces: pieces.clone(),
                ..Default::default()
            };
            let thief_streams = 1 + rng.below(8) as u32;
            let thief = ScanProgress {
                streams: thief_streams,
                rate: (1 + rng.below(800)) * MIB / 4,
                free_in: (0..thief_streams).map(|_| rng.below(30_000)).collect(),
                cold_cost: rng.below(20_000),
                cold_slowdown: 1000 + rng.below(1000) as u32,
                ..Default::default()
            };
            let asker = Asker {
                thief: &thief,
                busy: (rng.below(3) > 0).then(|| f64::from(rng.below(1001) as u32) / 1000.0),
                peer_rate: (rng.below(2) == 0).then(|| (1 + rng.below(400)) * MIB / 4),
                thief_demand: (rng.below(2) == 0).then(|| rng.below(2001) as u32),
                latency_us: rng.below(3_000) as f64,
            };
            let victim_demand = (rng.below(2) == 0).then(|| rng.below(2001) as u32);
            let age = rng.below(300_000) as f64;
            // The victim since read as fast as it said, or up to the slack slower.
            let slower = 1.0 + REPORT_SLACK * rng.unit();
            let actual = Speed {
                rate: rate as f64 / slower,
                ..reported_speed
            };
            let actual_inflight: Vec<u64> = inflight
                .iter()
                .map(|t| (*t as f64 * slower) as u64)
                .collect();
            let (slots, queue) = project(&actual_inflight, &pieces, actual, age);
            let (thief_slots, thief_speed) = thief_side(
                &thief,
                asker.latency_us,
                actual.rate,
                asker.peer_rate,
                victim_demand,
                asker.thief_demand,
            );
            let release = Release {
                queue,
                victim_slots: slots,
                victim: actual,
                thief_slots,
                thief: thief_speed,
                thief_busy: asker.busy.unwrap_or(1.0),
            };
            let gives = !release.choose(&singles(queue)).is_empty();
            let lets = may_release(&report, age, &asker, victim_demand);
            assert!(
                !gives || lets,
                "the victim would give, the coordinator rules it out: {report:?} {age} {asker_thief:?} \
                 busy {:?} peers {:?} demands {victim_demand:?} {:?} slower {slower}",
                asker.busy,
                asker.peer_rate,
                asker.thief_demand,
                asker_thief = asker.thief,
            );
            passed += usize::from(gives);
            asked += usize::from(lets);
        }
        // The cases exercise both outcomes, and most asks pass.
        assert!(passed > 1_000, "{passed}");
        assert!(
            asked * 4 < passed * 5,
            "{asked} asked for {passed} that pass"
        );
    }

    #[test]
    fn a_piece_read_from_its_owners_cache_costs_no_more_than_a_peers_read() {
        assert_eq!(cold_costs(100_000.0, 2.0, false), (100_000.0, 2.0));
        assert_eq!(
            cold_costs(100_000.0, 2.0, true),
            (PEER_COLD_US, PEER_COLD_SLOWDOWN)
        );
        // Cheaper settings hold either way.
        assert_eq!(cold_costs(0.0, 1.0, true), (0.0, 1.0));
    }

    #[test]
    fn list_scheduling_puts_each_piece_on_the_first_free_slot() {
        let slots = Slots::new([0.0, 5.0]);
        // 10 on slot 0 (0..10), 3 on slot 1 (5..8), 4 on slot 1 (8..12).
        assert_eq!(slots.makespan_of([10.0, 3.0, 4.0]), 12.0);
        assert_eq!(Slots::new([]).makespan_of([2.0]), 2.0);
        assert_eq!(Slots::new([1.0, 2.0]).not_before(3.0).first_free(), 3.0);
    }

    #[test]
    fn an_idle_thief_takes_pieces_until_the_two_finish_together() {
        // One victim stream at 1 MiB/s with 8 pieces of 1 MiB queued (8 s), an idle thief as
        // fast: it takes half.
        let queue = vec![MIB; 8];
        let release = Release {
            queue: &queue,
            victim_slots: Slots::new([0.0]),
            victim: speed(1.0),
            thief_slots: Slots::new([0.0]),
            thief: speed(1.0),
            thief_busy: 0.0,
        };
        let chosen = release.choose(&singles(&queue));
        assert_eq!(chosen.len(), 4);
    }

    #[test]
    fn an_idle_thief_takes_from_streams_that_end_together() {
        // Four victim streams with two pieces each end together: giving the last piece of one
        // saves nothing until the others give theirs, and four idle thief streams take one each.
        let queue = vec![MIB; 8];
        let release = Release {
            queue: &queue,
            victim_slots: Slots::new([0.0; 4]),
            victim: speed(1.0),
            thief_slots: Slots::new([0.0; 4]),
            thief: speed(1.0),
            thief_busy: 0.0,
        };
        assert_eq!(release.choose(&singles(&queue)).len(), 4);
    }

    #[test]
    fn an_idle_thief_takes_from_a_long_queue_as_much_as_one_release_moves() {
        // One piece of 200 saves half a percent, too little alone; a release moves the most it
        // may, and the thief asks again for more.
        let queue = vec![MIB; 200];
        let release = Release {
            queue: &queue,
            victim_slots: Slots::new([0.0]),
            victim: speed(1.0),
            thief_slots: Slots::new([0.0]),
            thief: speed(1.0),
            thief_busy: 0.0,
        };
        assert_eq!(release.choose(&singles(&queue)).len(), MIN_MOVES);
    }

    #[test]
    fn a_busy_thief_takes_only_what_saves_work_and_an_idle_one_what_saves_time() {
        // Four victim streams with two pieces each; four thief streams, idle for this scan, that
        // read a piece cold in 1.6 s where the victim reads it warm in 1 s.
        let queue = vec![MIB; 8];
        let release = |victim_mib: f64, busy: f64| Release {
            queue: &queue,
            victim_slots: Slots::new([0.0; 4]),
            victim: speed(victim_mib),
            thief_slots: Slots::new([0.0; 4]),
            thief: Speed {
                cold_us: 100_000.0,
                cold_slowdown: 1.5,
                ..speed(1.0)
            },
            thief_busy: busy,
        };
        // Moving four ends the scan at 1.6 s rather than 2, for 2.4 s more work: on a busy thief
        // other queries would pay for it.
        assert!(release(1.0, 1.0).choose(&singles(&queue)).is_empty());
        // On an idle one, the time saved is all that counts.
        assert_eq!(release(1.0, 0.0).choose(&singles(&queue)).len(), 4);
        // A victim slowed to a quarter reads a piece in 4 s: the thief saves time and work alike,
        // and takes them all however busy.
        assert_eq!(release(0.25, 1.0).choose(&singles(&queue)).len(), 8);
    }

    #[test]
    fn a_slower_thief_takes_less_and_a_cold_cost_less_still() {
        let queue = vec![MIB; 12];
        let base = |thief: Speed| Release {
            queue: &queue,
            victim_slots: Slots::new([0.0]),
            victim: speed(1.0),
            thief_slots: Slots::new([0.0]),
            thief,
            thief_busy: 0.0,
        };
        let even = base(speed(1.0)).choose(&singles(&queue)).len();
        let slow = base(speed(0.5)).choose(&singles(&queue)).len();
        let cold = base(Speed {
            cold_us: 500_000.0,
            ..speed(1.0)
        })
        .choose(&singles(&queue))
        .len();
        assert_eq!(even, 6);
        assert_eq!(slow, 4);
        assert!(cold < even && cold > 0, "{cold}");
    }

    #[test]
    fn nothing_moves_when_the_victim_is_about_to_finish() {
        // The victim's last piece starts before the thief could get it.
        let queue = vec![MIB];
        let release = Release {
            queue: &queue,
            victim_slots: Slots::new([10_000.0, 0.0]),
            victim: speed(1.0),
            thief_slots: Slots::new([0.0]).not_before(50_000.0),
            thief: speed(1.0),
            thief_busy: 0.0,
        };
        assert!(release.choose(&singles(&queue)).is_empty());
        // Nor when moving a piece only trades who finishes last.
        let queue = vec![4 * MIB];
        let release = Release {
            queue: &queue,
            victim_slots: Slots::new([0.0]),
            victim: speed(1.0),
            thief_slots: Slots::new([0.0]),
            thief: speed(1.0),
            thief_busy: 0.0,
        };
        assert!(release.choose(&singles(&queue)).is_empty());
    }

    #[test]
    fn parts_of_a_range_move_only_together_and_only_if_all_are_queued() {
        // Queue: a lone piece, two parts of range 7 (of 2), one part of range 9 (of 3).
        let bytes = [MIB, MIB, MIB, MIB];
        let ranges = [None, Some((7, 2)), Some((7, 2)), Some((9, 3))];
        let candidates = candidates_from_back(&bytes, |p| ranges[p]);
        let positions: Vec<_> = candidates.iter().map(|c| c.positions.clone()).collect();
        assert_eq!(positions, vec![vec![1, 2], vec![0]]);
        assert_eq!(candidates[0].bytes, 2 * MIB);
    }

    #[test]
    fn a_piece_held_for_its_home_goes_elsewhere_only_if_it_ends_sooner_there() {
        let asker = Slots::new([0.0]);
        let warm = speed(10.0);
        let cold = Speed {
            cold_us: 20_000.0,
            cold_slowdown: 1.25,
            ..warm
        };
        // Home is busy for another second: give it.
        assert!(give_away(10 * MIB, &asker, &cold, 0.0, 1_000_000.0, &warm));
        // Home frees in 10 ms: its warm read beats the asker's cold one.
        assert!(!give_away(10 * MIB, &asker, &cold, 0.0, 10_000.0, &warm));
    }

    #[test]
    fn the_rate_counts_pieces_done_and_half_of_those_in_flight() {
        let prior = 100.0 * MIB as f64;
        let mut estimate = RateEstimate::default();
        assert_eq!(estimate.rate(0, 2, prior), prior);
        // Two streams take 1 MiB each at 0; early on the prior holds.
        estimate.taken(1, MIB, 0);
        estimate.taken(1, MIB, 0);
        assert_eq!(estimate.rate(10_000, 2, prior), prior);
        // A second on, nothing finished: half the bytes in flight over two stream-seconds, far
        // below the prior: a worker that is stuck reads as slow.
        let stuck = estimate.rate(1_000_000, 2, prior);
        assert!((stuck - MIB as f64 / 2.0).abs() < 1.0, "{stuck}");
        // Both finish at 1 s and two more are taken.
        estimate.finished(1);
        estimate.finished(1);
        estimate.taken(1, MIB, 1_000_000);
        estimate.taken(1, MIB, 1_000_000);
        let rate = estimate.rate(1_000_000, 2, prior);
        // 2 MiB done and 1 MiB counted of those in flight over 2 stream-seconds.
        assert!((rate - 1.5 * MIB as f64).abs() < 1.0, "{rate}");
        assert_eq!(estimate.inflight_bytes(), 2 * MIB);
        // Each stream's piece continues from when it was taken.
        let slots = estimate.slots(1_250_000, 2, MIB as f64);
        assert!((slots.first_free() - 750_000.0).abs() < 1.0);
        // A third stream with nothing in flight is free now.
        assert_eq!(estimate.slots(1_250_000, 3, MIB as f64).first_free(), 0.0);
        // With one stream, the second piece is planned ahead: it starts once the first ends.
        let slots = estimate.slots(1_250_000, 1, MIB as f64);
        assert!((slots.makespan() - 1_750_000.0).abs() < 1.0);
        // A part counts for its share of its range, finished by the key its queue costs it at.
        let mut parts = RateEstimate::default();
        parts.taken(4 * MIB, MIB, 0);
        parts.taken(7, MIB, 0);
        parts.finished(7);
        assert_eq!(parts.inflight_bytes(), MIB);
    }

    #[test]
    fn a_thief_reads_a_victim_s_pieces_as_fast_as_the_evidence_says() {
        let mib = MIB as f64;
        // Nothing says the victim is slowed: the thief's 10x rate on its own pieces is not taken.
        assert_eq!(thief_rate(mib, 10.0 * mib, None, None, None), mib);
        assert_eq!(thief_rate(mib, 10.0 * mib, None, Some(900), Some(400)), mib);
        // Peers read 2 MiB/s: so may the thief.
        assert_eq!(
            thief_rate(mib, 10.0 * mib, Some(2.0 * mib), None, None),
            2.0 * mib
        );
        // The victim's CPU is 1.8x oversubscribed and the thief's is not: its streams get 1/1.8.
        let rate = thief_rate(mib, 10.0 * mib, Some(mib), Some(1800), Some(700));
        assert!((rate - 1.8 * mib).abs() < 1.0, "{rate}");
        // Both oversubscribed: the ratio of their shares.
        let rate = thief_rate(mib, 10.0 * mib, None, Some(2000), Some(1600));
        assert!((rate - 1.25 * mib).abs() < 1.0, "{rate}");
        // Never above the thief's own rate.
        assert_eq!(
            thief_rate(mib, 1.5 * mib, None, Some(2000), Some(500)),
            1.5 * mib
        );
    }

    #[test]
    fn no_release_passes_from_a_victim_that_ends_before_the_thief_could_finish_a_piece() {
        // The thief is free in 10 ms and a cold piece costs it 100 ms first: a victim ending in
        // 105 ms leaves no gain, one ending in a second may.
        assert!(!could_gain(105_000.0, 10_000.0, 100_000.0));
        assert!(could_gain(1_000_000.0, 10_000.0, 100_000.0));
        // The gain must beat the noise: 2% of the finish.
        assert!(!could_gain(1_000_000.0, 885_000.0, 100_000.0));
        // And whatever `could_gain` rules out, `choose` refuses too.
        let queue = vec![MIB; 8];
        let release = Release {
            queue: &queue,
            victim_slots: Slots::new([0.0]),
            victim: speed(80.0),
            thief_slots: Slots::new([10_000.0]),
            thief: Speed {
                cold_us: 100_000.0,
                ..speed(1000.0)
            },
            thief_busy: 0.0,
        };
        let finish = Slots::new([0.0]).makespan_of(queue.iter().map(|b| speed(80.0).warm_us(*b)));
        assert!(!could_gain(finish, 10_000.0, 100_000.0));
        assert!(release.choose(&singles(&queue)).is_empty());
    }

    #[test]
    fn pieces_taken_ahead_of_the_streams_count_nothing_until_a_stream_reads_them() {
        let prior = 100.0 * MIB as f64;
        let mut estimate = RateEstimate::default();
        // One stream reads a 1 MiB piece and took nine more ahead of it.
        for _ in 0..10 {
            estimate.taken(1, MIB, 0);
        }
        assert!(!estimate.measured(1_000_000));
        // A second on, only the piece read counts, half done: not ten pieces' half.
        let rate = estimate.rate(1_000_000, 1, prior);
        assert!((rate - MIB as f64 / 2.0).abs() < 1.0, "{rate}");
        estimate.finished(1);
        assert!(estimate.measured(1_000_000));
        // Measured only once the streams ran long enough.
        let mut early = RateEstimate::default();
        early.taken(1, MIB, 0);
        early.finished(1);
        assert!(!early.measured(MIN_MEASURED_US - 1));
        assert!(early.measured(MIN_MEASURED_US));
    }
}
