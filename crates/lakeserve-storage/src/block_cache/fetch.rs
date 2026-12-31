//! Fetches of blocks from the store.
//!
//! A block is fetched once however many readers want it: it is registered as being fetched, and
//! readers that come meanwhile await that fetch. While the cache has fetches to spare, the
//! missing blocks that one read wants are fetched in parallel, a request each. When they would
//! wait for one another's turn, those next to one another are fetched together, in as few
//! requests as the cache has fetches free and of up to [`MAX_RUN_BLOCKS`], whose responses are
//! split into their blocks as they arrive. Requests of 8 to 16 MiB, as AWS suggests for S3, take
//! fewer round trips than a request per block, but a scan that waits for its data gets it sooner
//! from parallel requests.
//!
//! A request fetches units of any kind that follow one another, blocks and the slices of the
//! blocks that a read covers little of alike: the slices that a read takes of the block before
//! the blocks it covers, and of the block after them, come in the requests for those blocks.

use std::collections::hash_map::Entry;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt};
use object_store::path::Path;
use object_store::{GetOptions, GetRange};
use tokio::sync::oneshot;

use super::files::BlockFiles;
use super::meta::Object;
use super::peers::{self, PeerCounters, PeerDeclined, PeerRead, PeerReadError, PeerReply};
use super::prefetch::{Ahead, PrefetchScope};
use super::store::cache_error;
use super::{
    BLOCK_SIZE, BlockCache, BlockCacheObjectStore, Fetch, PERMITS_PER_BLOCK, SLICE_SIZE, Tier,
    Unit, keep_meta, lock,
};

/// The most blocks that one request fetches: 16 MiB.
pub(super) const MAX_RUN_BLOCKS: usize = 8;

/// The most slices that one request fetches, with the blocks it fetches: two blocks' bytes, as
/// a read takes up to a block's of the block before those it covers, and of the block after. A
/// read's slices are those it reads, so they are fetched together whether or not fetches are
/// spare.
const MAX_RUN_SLICES: usize = 2 * (BLOCK_SIZE / SLICE_SIZE) as usize;

/// What a fetch is for.
#[derive(Clone, Copy)]
pub(super) enum FetchFor<'a> {
    Reads,
    /// Reads to come, of the scan of this scope: a block is fetched only if the cache has room
    /// for it ahead of reads.
    Prefetch(&'a Arc<PrefetchScope>),
}

/// What became of a block that [`BlockCacheObjectStore::start_fetches`] was asked for.
pub(super) enum Started {
    /// It is cached.
    Cached,
    /// It is being fetched.
    Fetching(Fetch),
    /// A prefetch found no room for it.
    NoRoom,
}

/// A unit whose fetch a request has taken on: its result goes to `sender`, and `fetching`
/// keeps it among the units being fetched until the request is done with it.
struct Claimed {
    unit: Unit,
    n: u64,
    sender: oneshot::Sender<Result<(Bytes, Tier), Arc<object_store::Error>>>,
    fetching: Fetching,
    ahead: Option<Ahead>,
}

impl Claimed {
    /// Where the unit starts in its object, and where it ends unless the object ends before.
    fn start(&self) -> u64 {
        self.unit.start(self.n)
    }

    fn end(&self) -> u64 {
        self.start() + self.unit.size()
    }
}

/// Removes a block from those being fetched when dropped.
pub(super) struct Fetching {
    cache: Arc<BlockCache>,
    id: u128,
}

impl Drop for Fetching {
    fn drop(&mut self) {
        lock(&self.cache.fetching).remove(&self.id);
    }
}

/// The most blocks a request fetches of `claimed` blocks to fetch while the cache has `free`
/// fetches to spare: a block each if they all fit, else as few blocks each as fill the free
/// fetches, and at most `longest`.
pub(super) fn run_length(claimed: usize, free: usize, longest: usize) -> usize {
    claimed.div_ceil(free.max(1)).clamp(1, longest.max(1))
}

impl BlockCacheObjectStore {
    /// Starts fetching those of the `units`, in the order of their bytes, of `object` that are
    /// neither cached nor being fetched, `for` reads or a prefetch: the units next to one
    /// another in one request each, of up to [`MAX_RUN_BLOCKS`] blocks and the cache's fetches
    /// at once, and [`MAX_RUN_SLICES`] slices, so that the slices that a read takes of the
    /// blocks around those it covers come with them. Then what became of each unit.
    pub(super) fn start_fetches(
        &self,
        files: &Arc<BlockFiles>,
        location: &Path,
        object: &Arc<Object>,
        units: &[(Unit, u64)],
        purpose: FetchFor<'_>,
    ) -> Vec<Started> {
        let mut started = Vec::with_capacity(units.len());
        let mut claimed = vec![];
        {
            let mut fetching = lock(&self.cache.fetching);
            for &(unit, n) in units {
                let id = unit.key(&object.key, n);
                let vacant = match fetching.entry(id) {
                    Entry::Occupied(occupied) => {
                        started.push(Started::Fetching(occupied.get().clone()));
                        continue;
                    }
                    // A fetch that ended since the caller looked left the block in the index.
                    Entry::Vacant(_) if files.contains(id) => {
                        started.push(Started::Cached);
                        continue;
                    }
                    Entry::Vacant(vacant) => vacant,
                };
                let ahead = match purpose {
                    FetchFor::Reads => None,
                    FetchFor::Prefetch(scope) => match self.ahead(files, scope, unit) {
                        Some(ahead) => Some(ahead),
                        None => {
                            self.cache
                                .prefetch
                                .skipped
                                .fetch_add(unit.size(), Ordering::Relaxed);
                            started.push(Started::NoRoom);
                            continue;
                        }
                    },
                };
                let (sender, receiver) = oneshot::channel();
                let fetch = async move {
                    receiver
                        .await
                        .unwrap_or_else(|e| Err(Arc::new(cache_error(e))))
                }
                .boxed()
                .shared();
                vacant.insert(fetch.clone());
                started.push(Started::Fetching(fetch));
                claimed.push(Claimed {
                    unit,
                    n,
                    sender,
                    fetching: Fetching {
                        cache: Arc::clone(&self.cache),
                        id,
                    },
                    ahead,
                });
            }
        }
        // Spawned once the lock is released: a runtime that is shutting down drops a task at
        // once, and its blocks then leave those being fetched.
        let blocks = (claimed.iter())
            .filter(|claimed| claimed.unit == Unit::Block)
            .count();
        let longest = run_length(
            blocks,
            self.cache.fetches.available_permits() / PERMITS_PER_BLOCK,
            MAX_RUN_BLOCKS.min(self.cache.fetch_concurrency),
        );
        let spawn = |run: Vec<Claimed>| {
            let (store, files) = (self.clone(), Arc::clone(files));
            let (location, object) = (location.clone(), Arc::clone(object));
            // A task of its own, so that readers going away do not cancel what others await.
            self.cache.runtime.spawn(async move {
                store.fetch_run(&files, &location, &object, run).await;
            });
        };
        let mut run: Vec<Claimed> = vec![];
        let (mut blocks, mut slices) = (0, 0);
        for claimed in claimed {
            let full = match claimed.unit {
                Unit::Block => blocks == longest,
                _ => slices == MAX_RUN_SLICES,
            };
            if (run.last()).is_some_and(|last| full || last.end() != claimed.start()) {
                spawn(std::mem::take(&mut run));
                (blocks, slices) = (0, 0);
            }
            match claimed.unit {
                Unit::Block => blocks += 1,
                _ => slices += 1,
            }
            run.push(claimed);
        }
        if !run.is_empty() {
            spawn(run);
        }
        started
    }

    /// Fetches the units of `run`, which follow one another, in one request, and queues each
    /// to be written, handing it to its readers as soon as it has arrived. The request asks for
    /// the version of `object`: its units fail if the object changed.
    async fn fetch_run(
        &self,
        files: &Arc<BlockFiles>,
        location: &Path,
        object: &Arc<Object>,
        run: Vec<Claimed>,
    ) {
        let bytes: u64 = run.iter().map(|claimed| claimed.unit.size()).sum();
        let fail = |run: Vec<Claimed>, e: object_store::Error| {
            let e = Arc::new(e);
            for claimed in run {
                let _ = claimed.sender.send(Err(Arc::clone(&e)));
            }
        };
        // The bytes being fetched hold their memory: the cache's fetches at once bound it, by the
        // slice's worth, so that small fetches are not each held to a block's share.
        // A block and the slices around it take no more than all of them.
        let permits = (bytes.div_ceil(SLICE_SIZE) as usize)
            .min(self.cache.fetch_concurrency * PERMITS_PER_BLOCK) as u32;
        let mut tier = Tier::Store;
        let start = run[0].start();
        let slices = (run.iter()).any(|claimed| claimed.unit == Unit::Slice);
        if let Some(read) = self.peer_read(location, object, start..start + bytes, slices) {
            let keep = read.keep;
            match self
                .fetch_from_peer(location, object, start, bytes, permits, read.answer, slices)
                .await
            {
                Ok((fetched, tier, _)) => {
                    return self.deliver(files, object, run, (fetched, tier), keep);
                }
                Err(reason) if !keep => tier = reason,
                Err(_) => {}
            }
        }
        let _permits = match self.cache.fetches.acquire_many(permits).await {
            Ok(permits) => permits,
            Err(e) => return fail(run, cache_error(e)),
        };
        let begun = Instant::now();
        let options = GetOptions {
            range: Some(GetRange::Bounded(start..start + bytes)),
            if_match: object.meta.e_tag.clone(),
            ..Default::default()
        };
        let result = match self.inner.get_opts(location, options).await {
            Ok(result) => result,
            Err(e) => {
                self.failed(Some(object), &e);
                return fail(run, e);
            }
        };
        self.cache.io.latency(begun.elapsed(), Instant::now());
        if let Err(e) = self.checked(location, Some(object), &result.meta) {
            return fail(run, e);
        }
        let fill = self.fill;
        if fill {
            keep_meta(files, object);
        }
        let mut body = result.into_stream();
        let mut rest = Bytes::new();
        let mut run = run.into_iter();
        while let Some(claimed) = run.next() {
            let size = claimed.unit.size();
            let mut block = BytesMut::with_capacity(size as usize);
            // A unit that the object ends in, or after, is short.
            while block.len() < size as usize {
                if rest.is_empty() {
                    match body.next().await {
                        Some(Ok(chunk)) => rest = chunk,
                        Some(Err(e)) => {
                            let unfetched = std::iter::once(claimed).chain(run).collect();
                            return fail(unfetched, e);
                        }
                        None => break,
                    }
                }
                let take = rest.len().min(size as usize - block.len());
                block.extend_from_slice(&rest.split_to(take));
            }
            self.keep_fetched(files, object, claimed, (block.freeze(), tier), fill);
        }
        self.cache.io.delivered(bytes, Instant::now());
    }

    /// The read of the units of `range` from the server that owns them, if reads through this
    /// store may take blocks from peers and another server is known to own them; of `slices`, of
    /// metadata, from one that read the file before, on a cache hit.
    pub(super) fn peer_read(
        &self,
        location: &Path,
        object: &Object,
        range: Range<u64>,
        slices: bool,
    ) -> Option<PeerReply> {
        if !self.peers {
            return None;
        }
        let peers = self.cache.peers.get()?;
        let size = object.meta.size;
        let (start, end) = (range.start, range.end.min(size));
        if start >= end {
            return None;
        }
        // The time the read waits for bytes the peer holds, as in `fetch_from_peer`.
        let budget = peers::store_time(self.cache.io.first_byte_quantile(0.5), end - start);
        let read = PeerRead {
            scope: self.scope_arc(),
            location: location.clone(),
            size,
            e_tag: object.meta.e_tag.clone(),
            range: start..end,
            budget: Some(budget),
        };
        if slices {
            peers.read_slice(read)
        } else {
            peers.read(read)
        }
    }

    /// The `bytes` from `start` of `object`, of `slices` of small reads or of data, that `read`
    /// takes from a peer, holding `permits` of the reads from peers in flight, and the entity tag
    /// that whichever answered gave of them. A read the peer is late with also asks the store, and
    /// takes whichever answers first: late to answer at all past a store request's first byte; late
    /// with bytes it holds past a store request's time; and with bytes it fetches from the store
    /// itself past two such requests' time. The fallback tier if both failed, or the peer failed
    /// first, for the run to be fetched from the store.
    pub(super) async fn fetch_from_peer(
        &self,
        location: &Path,
        object: &Arc<Object>,
        start: u64,
        bytes: u64,
        permits: u32,
        mut read: BoxFuture<'static, Result<peers::PeerAnswer, PeerReadError>>,
        slices: bool,
    ) -> Result<(Bytes, Tier, Option<String>), Tier> {
        let counters = &self.cache.peer;
        let _permits = self
            .cache
            .peer_fetches
            .acquire_many(permits)
            .await
            .map_err(|_| Tier::Store)?;
        PeerCounters::add(&counters.reads, 1);
        PeerCounters::add(&counters.slice_reads, u64::from(slices));
        let expected = (start + bytes).min(object.meta.size) - start;
        let begun = tokio::time::Instant::now();
        type Answered = (Bytes, Tier, Option<String>);
        let answered = |result: Result<Answered, PeerReadError>| match result {
            Ok((fetched, tier, e_tag)) if fetched.len() as u64 == expected => {
                PeerCounters::add(&counters.read_bytes, expected);
                if matches!(tier, Tier::PeerFetching) {
                    PeerCounters::add(&counters.fetching_reads, 1);
                    PeerCounters::add(&counters.fetching_read_bytes, expected);
                    PeerCounters::add(
                        &counters.fetching_read_micros,
                        begun.elapsed().as_micros() as u64,
                    );
                }
                Ok((fetched, tier, e_tag))
            }
            Ok((fetched, ..)) => {
                log::debug!(
                    "a peer answered {} bytes of {location} from {start}, not {expected}",
                    fetched.len()
                );
                PeerCounters::add(&counters.failed, 1);
                Err(Tier::Store)
            }
            // An owner that declines lets the read go to the store at once.
            Err(e) if e.is::<PeerDeclined>() || e.is::<peers::PeerNotHeld>() => {
                PeerCounters::add(&counters.declined, 1);
                Err(if e.is::<peers::PeerNotHeld>() {
                    Tier::OwnerMiss
                } else {
                    Tier::Store
                })
            }
            Err(e) => {
                log::debug!("cannot read {location} from {start} from a peer: {e}");
                PeerCounters::add(&counters.failed, 1);
                Err(Tier::Store)
            }
        };
        // The owner is due to answer as the store would: what it holds as soon as a typical
        // request to the store (the median) would bring it, and what it fetches first as soon as
        // all but the slowest twentieth of such requests would, as a request is hedged past the
        // 95th percentile of its kind's latency (Dean and Barroso).
        let median = self.cache.io.first_byte_quantile(0.5);
        let store_time = peers::store_time(median, bytes);
        let slow_store_time = peers::store_time(self.cache.io.first_byte_quantile(0.95), bytes);
        let tagged = |answer: peers::PeerAnswer| async move {
            let tier = if answer.held {
                Tier::PeerHeld
            } else {
                Tier::PeerFetching
            };
            answer.bytes.await.map(|bytes| (bytes, tier, answer.e_tag))
        };
        let (mut body, wait, held) =
            match tokio::time::timeout(peers::store_first_byte(median), &mut read).await {
                Ok(Ok(answer)) => match answer.held {
                    true => (tagged(answer).boxed(), store_time, true),
                    false => (tagged(answer).boxed(), slow_store_time, false),
                },
                Ok(Err(e)) => return answered(Err(e)),
                Err(_) => {
                    let body = async move { tagged(read.await?).await };
                    (body.boxed(), Duration::ZERO, false)
                }
            };
        let deadline = begun + wait;
        if let Ok(result) = tokio::time::timeout_at(deadline, &mut body).await {
            let fetched = answered(result);
            // The time of reads the owner held, which a peer read takes from its cache alone.
            // Placement prices reads of data by it, which small reads of slices would make look
            // slow: they are counted apart.
            if held && fetched.is_ok() && slices {
                PeerCounters::add(&counters.slice_held_reads, 1);
            } else if held && fetched.is_ok() {
                PeerCounters::add(&counters.held_reads, 1);
                PeerCounters::add(&counters.held_read_bytes, expected);
                PeerCounters::add(
                    &counters.held_read_micros,
                    begun.elapsed().as_micros() as u64,
                );
            }
            return fetched;
        }
        PeerCounters::add(&counters.hedged, 1);
        let mut store = std::pin::pin!(self.fetch_whole(location, object, start, bytes));
        tokio::select! {
            result = &mut body => match answered(result) {
                Ok(fetched) => Ok(fetched),
                Err(tier) => store.await.map(|(bytes, e_tag)| (bytes, tier, e_tag)).map_err(|_| tier),
            },
            result = &mut store => match result {
                Ok((fetched, e_tag)) => {
                    PeerCounters::add(&counters.store_won, 1);
                    Ok((fetched, Tier::Store, e_tag))
                }
                // The owner has as long again as it had, then the read is left to the store.
                Err(_) => match tokio::time::timeout(wait.max(store_time), body).await {
                    Ok(result) => answered(result),
                    Err(_) => Err(Tier::Store),
                },
            },
        }
    }

    /// The `bytes` from `start` of `object` in one request to the store, whole, and the entity
    /// tag it gave.
    async fn fetch_whole(
        &self,
        location: &Path,
        object: &Arc<Object>,
        start: u64,
        bytes: u64,
    ) -> Result<(Bytes, Option<String>), object_store::Error> {
        let permits = (bytes.div_ceil(SLICE_SIZE) as usize)
            .min(self.cache.fetch_concurrency * PERMITS_PER_BLOCK) as u32;
        let _permits = (self.cache.fetches.acquire_many(permits).await).map_err(cache_error)?;
        let begun = Instant::now();
        let options = GetOptions {
            range: Some(GetRange::Bounded(start..start + bytes)),
            if_match: object.meta.e_tag.clone(),
            ..Default::default()
        };
        let result = match self.inner.get_opts(location, options).await {
            Ok(result) => result,
            Err(e) => {
                self.failed(Some(object), &e);
                return Err(e);
            }
        };
        self.cache.io.latency(begun.elapsed(), Instant::now());
        self.checked(location, Some(object), &result.meta)?;
        let e_tag = result.meta.e_tag.clone();
        let fetched = result.bytes().await?;
        self.cache.io.delivered(bytes, Instant::now());
        Ok((fetched, e_tag))
    }

    /// Hands the units of `run` their parts of `fetched`, which starts where the run does and
    /// ends where it or the object ends, caching those read from peers before, or all of them if
    /// the reader `keep`s them as its own: otherwise their owner keeps the rest.
    fn deliver(
        &self,
        files: &Arc<BlockFiles>,
        object: &Object,
        run: Vec<Claimed>,
        (fetched, tier): (Bytes, Tier),
        keep: bool,
    ) {
        let tier = match (keep, tier) {
            (true, Tier::OwnerMiss) => Tier::Store,
            _ => tier,
        };
        let admitted: Vec<bool> = match keep {
            true => vec![self.fill; run.len()],
            false => {
                let mut seen = lock(&self.cache.peer_seen);
                (run.iter())
                    .map(|claimed| {
                        self.fill && seen.seen_again(claimed.unit.key(&object.key, claimed.n))
                    })
                    .collect()
            }
        };
        if admitted.contains(&true) {
            keep_meta(files, object);
        }
        let mut rest = fetched;
        for (claimed, admitted) in run.into_iter().zip(admitted) {
            let take = rest.len().min(claimed.unit.size() as usize);
            let bytes = rest.split_to(take);
            if admitted {
                PeerCounters::add(&self.cache.peer.admitted_bytes, bytes.len() as u64);
            }
            self.keep_fetched(files, object, claimed, (bytes, tier), admitted);
        }
    }

    /// Queues `bytes` of the unit of `claimed` to be written, keeps them for the first read of
    /// the scan that prefetched them, if one did, and hands them to the unit's readers.
    fn keep_fetched(
        &self,
        files: &Arc<BlockFiles>,
        object: &Object,
        claimed: Claimed,
        (bytes, tier): (Bytes, Tier),
        fill: bool,
    ) {
        let Claimed {
            unit,
            n,
            sender,
            fetching,
            ahead,
        } = claimed;
        let id = unit.key(&object.key, n);
        match ahead {
            Some(ahead) => {
                self.cache
                    .prefetch
                    .fetched
                    .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                let Ahead { room, scope, .. } = ahead;
                if fill {
                    files.write_in(id, bytes.clone(), room);
                }
                // Kept for the first read while the scan that prefetched it is open.
                if let Some(scope) = scope.upgrade() {
                    scope.hold(files, id, bytes.clone(), tier);
                }
            }
            None if fill => {
                files.write(id, bytes.clone());
            }
            None => {}
        }
        let _ = sender.send(Ok((bytes, tier)));
        // Readers that look now find the block in the index.
        drop(fetching);
    }
}
