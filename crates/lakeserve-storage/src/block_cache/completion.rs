//! Completing the blocks that reads fetched in part, in the room that reads leave on the link.
//!
//! A read of little of a block fetches only the slices it reads, so a scan that the network
//! bounds takes no bytes it does not read. The rest of such a block is mostly the other columns
//! of its row groups, which later queries read: fetched with the block, as fixed-size cache
//! pages and segments are, they find it cached and the block is one file again. Completions
//! fetch those slices while the bytes that reads keep in flight leave room within what the
//! store's measured rate and latency keep busy (see [`BlockCache::bytes_in_flight`]): a scan
//! that its decoding or a join bounds uses a fraction of the link, and completions take the
//! rest, while one that the link bounds leaves them none. The blocks left partial last go first:
//! they are of the tables and row groups that queries read now, which the next queries read most.

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use futures::future::join_all;
use object_store::path::Path;
use tokio::sync::Notify;

use super::files::BlockFiles;
use super::meta::Object;
use super::{
    BLOCK_SIZE, BlockCache, BlockCacheObjectStore, PERMITS_PER_BLOCK, SLICE_SIZE, Unit, lock,
};

/// The most blocks waiting to be completed; beyond it the oldest are dropped.
const MAX_PENDING: usize = 1 << 16;
/// The most blocks being completed at once: 64 MiB in flight.
const MAX_IN_FLIGHT: usize = 32;
/// How long completions wait before they look again for room on the link.
const POLL: Duration = Duration::from_millis(10);

/// A block that a read fetched in part.
pub(super) struct Partial {
    pub(super) store: BlockCacheObjectStore,
    pub(super) files: Arc<BlockFiles>,
    pub(super) location: Path,
    pub(super) object: Arc<Object>,
    pub(super) block: u64,
}

/// The blocks waiting to be completed, and those being completed.
#[derive(Default)]
pub(super) struct Completions {
    pending: Mutex<(VecDeque<Partial>, HashSet<u128>)>,
    /// The units that completions are fetching.
    fetching: AtomicUsize,
    /// The blocks being completed.
    in_flight: AtomicUsize,
    /// Bytes of blocks that completions fetched.
    pub(super) fetched: AtomicU64,
    wake: Notify,
    running: Mutex<bool>,
}

impl Completions {
    /// Has `partial` completed once reads leave room on the link.
    pub(super) fn defer(&self, cache: &Arc<BlockCache>, partial: Partial) {
        let id = Unit::Block.key(&partial.object.key, partial.block);
        {
            let mut pending = lock(&self.pending);
            let (queue, keys) = &mut *pending;
            if !keys.insert(id) {
                return;
            }
            if queue.len() >= MAX_PENDING
                && let Some(oldest) = queue.pop_front()
            {
                keys.remove(&Unit::Block.key(&oldest.object.key, oldest.block));
            }
            queue.push_back(partial);
        }
        let mut running = lock(&self.running);
        if !*running {
            *running = true;
            cache.runtime.spawn(run(Arc::downgrade(cache)));
        }
        drop(running);
        self.wake.notify_one();
    }

    fn next(&self) -> Option<Partial> {
        let mut pending = lock(&self.pending);
        let (queue, keys) = &mut *pending;
        let partial = queue.pop_back()?;
        keys.remove(&Unit::Block.key(&partial.object.key, partial.block));
        Some(partial)
    }

    fn is_empty(&self) -> bool {
        lock(&self.pending).0.is_empty()
    }

    /// The blocks waiting to be completed.
    pub(super) fn pending(&self) -> usize {
        lock(&self.pending).0.len()
    }

    /// Drops the blocks waiting to be completed.
    pub(super) fn drop_pending(&self) {
        let mut pending = lock(&self.pending);
        pending.0.clear();
        pending.1.clear();
    }

    /// The blocks being completed.
    pub(super) fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Acquire)
    }
}

/// Completes the pending blocks of `cache` while reads leave room on the link, until it has none
/// pending or is gone.
async fn run(cache: Weak<BlockCache>) {
    loop {
        let Some(cache) = cache.upgrade() else {
            return;
        };
        let completions = &cache.completions;
        if completions.is_empty() && completions.in_flight.load(Ordering::Acquire) == 0 {
            *lock(&completions.running) = false;
            // A block deferred since the queue was found empty starts another run.
            if !completions.is_empty() && !std::mem::replace(&mut *lock(&completions.running), true)
            {
                continue;
            }
            return;
        }
        while completions.in_flight.load(Ordering::Acquire) < MAX_IN_FLIGHT && has_room(&cache) {
            let Some(partial) = completions.next() else {
                break;
            };
            completions.in_flight.fetch_add(1, Ordering::AcqRel);
            cache.runtime.spawn(complete(Arc::clone(&cache), partial));
        }
        let _ = tokio::time::timeout(POLL, completions.wake.notified()).await;
    }
}

/// Whether the bytes that reads keep in flight, with those of completions and one more block,
/// stay within what the cache keeps in flight for the store's measured rate and latency. Each
/// fetch holds a permit for each slice of its bytes.
pub(super) fn has_room(cache: &BlockCache) -> bool {
    let permits = (cache.fetch_concurrency * PERMITS_PER_BLOCK) as u64;
    let held = permits.saturating_sub(cache.fetches.available_permits() as u64);
    let completing = cache.completions.fetching.load(Ordering::Acquire) as u64;
    let reads = held.saturating_sub(completing) * SLICE_SIZE;
    reads + completing * SLICE_SIZE + BLOCK_SIZE <= cache.bytes_in_flight()
}

/// Fetches what the cache misses of `partial`'s block, and makes the block one file.
async fn complete(cache: Arc<BlockCache>, partial: Partial) {
    let Partial {
        store,
        files,
        location,
        object,
        block,
    } = partial;
    // The slices arrive for the block alone, which is written whole once they have: not each
    // slice as well.
    let fetches = (store.without_fill()).complete_rest(&files, &location, &object, block);
    let units = fetches.len();
    cache
        .completions
        .fetching
        .fetch_add(units, Ordering::AcqRel);
    let fetched = join_all(fetches.into_values()).await;
    let bytes = (fetched.iter().flatten()).map(|bytes| bytes.len() as u64);
    cache
        .completions
        .fetched
        .fetch_add(bytes.sum(), Ordering::Relaxed);
    cache
        .completions
        .fetching
        .fetch_sub(units, Ordering::AcqRel);
    cache.completions.in_flight.fetch_sub(1, Ordering::AcqRel);
    cache.completions.wake.notify_one();
}
