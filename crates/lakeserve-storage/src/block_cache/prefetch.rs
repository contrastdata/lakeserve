//! Prefetches: ranges of objects made ready to read before they are read, without reading them
//! into buffers.
//!
//! A prefetch fetches the blocks of the ranges that are not cached, and the slices of the blocks
//! that the ranges cover little of, as reads do, once however many want them. It fetches only
//! while fewer than half the fetches the cache makes at once are ahead of reads, and while the
//! queue of writes with the bytes kept of prefetched blocks fills at most half of it: under write
//! pressure it fetches nothing. What it fetched is written, so that no read fetches a block
//! again, unless the scan reads without filling the cache, when it is kept for its first read
//! alone. A fetched block's bytes are kept for its first read until the prefetch scope of the
//! scan that fetched it ends, so that a read takes them from memory even if the page cache drops
//! the block's file meanwhile. They are not reserved from the query memory pool: the governor
//! counts them as untracked memory, at most half the queue of writes.
//!
//! A prefetch tells whether it started on every block, so that a scan can fetch what it did not
//! itself. For blocks in files it asks the page cache to read what it does not hold, on a
//! blocking thread. A prefetch and the first read of what it fetched are one use of a block for
//! eviction.

use std::ops::Range;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use object_store::ObjectStoreExt;
use object_store::path::Path;

use super::fetch::FetchFor;
use super::files::{Block, BlockFiles, QueueRoom};
use super::store::{blocks, within};
use super::{BlockCache, BlockCacheObjectStore, PERMITS_PER_BLOCK, SLICE_SIZE, Unit, lock};

/// How long warming waits for room before it leaves the rest of an object cold.
const WARM_PATIENCE: Duration = Duration::from_secs(600);
/// How long warming waits before it asks for room again.
const WARM_POLL: Duration = Duration::from_millis(10);

/// What a fetch ahead of reads holds until it ends: room in the queue of writes for its block,
/// its place among the fetches ahead of reads, and the scope it fetches for.
pub(super) struct Ahead {
    pub(super) room: QueueRoom,
    pub(super) scope: Weak<PrefetchScope>,
    _place: Place,
}

/// A place among the fetches ahead of reads, of as many slices' bytes, given back when dropped.
struct Place(Arc<BlockCache>, u64);

impl Drop for Place {
    fn drop(&mut self) {
        self.0.prefetching.fetch_sub(self.1, Ordering::Relaxed);
    }
}

/// What one scan of a file prefetches for itself: the bytes kept of the blocks it fetched, for
/// their first reads, until it is dropped.
#[derive(Default)]
pub struct PrefetchScope {
    held: Mutex<Option<(Arc<BlockFiles>, Vec<u128>)>>,
}

impl PrefetchScope {
    /// Keeps `bytes` of block `id` of `files` for the first read of it.
    pub(super) fn hold(&self, files: &Arc<BlockFiles>, id: u128, bytes: Bytes, tier: super::Tier) {
        if files.hold(id, bytes, tier, self.address()) {
            lock(&self.held)
                .get_or_insert_with(|| (Arc::clone(files), vec![]))
                .1
                .push(id);
        }
    }

    fn address(&self) -> usize {
        std::ptr::from_ref(self) as usize
    }
}

impl Drop for PrefetchScope {
    fn drop(&mut self) {
        if let Some((files, ids)) = lock(&self.held).take() {
            files.release(&ids, self.address());
        }
    }
}

impl BlockCacheObjectStore {
    /// Starts making `ranges` of the object at `location` ready to read for `scope`, without
    /// waiting for them; then whether it started on all of them, which it does unless it has no
    /// room for a missing block or no directory.
    pub fn prefetch(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
        scope: &Arc<PrefetchScope>,
    ) -> bool {
        self.prefetch_ranges(location, ranges, scope, true)
    }

    pub(crate) fn prefetch_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
        scope: &Arc<PrefetchScope>,
        advise_all_files: bool,
    ) -> bool {
        let Some(files) = &self.cache.files else {
            return false;
        };
        // An object that reads do not know yet is learned by the scan's own first read.
        let Some(object) = self.cache.known(&self.location_key(location)) else {
            return false;
        };
        if !advise_all_files && files.first_local_generation == 0 {
            // All local blocks were written here. Defer their advice to the decoder.
            return self
                .fill(
                    files,
                    location,
                    &object,
                    ranges,
                    None,
                    FetchFor::Prefetch(scope),
                )
                .1;
        }
        // Each block's span of the ranges, the blocks in order.
        let mut pieces = ranges
            .iter()
            .filter(|range| !range.is_empty())
            .flat_map(|range| blocks(range).map(move |block| (block, within(block, range))))
            .collect::<Vec<_>>();
        pieces.sort_unstable_by_key(|(block, piece)| (*block, piece.start));
        let mut spans: Vec<(u64, Range<usize>)> = Vec::with_capacity(pieces.len());
        for (block, piece) in pieces {
            match spans.last_mut() {
                Some((last, span)) if *last == block => span.end = span.end.max(piece.end),
                _ => spans.push((block, piece)),
            }
        }
        let mut in_files = vec![];
        for (block, span) in spans {
            match files.peek(Unit::Block.key(&object.key, block)) {
                Some(Block::Fetched(..)) => {}
                Some(Block::File(file)) => in_files.push((file, span)),
                None => {
                    // Slices may hold the span, or some of it, as they hold the end of an
                    // object read as a footer and what reads took of a block they covered
                    // little of.
                    let start = Unit::Block.start(block);
                    let range = start + span.start as u64..start + span.end as u64;
                    for n in Unit::Slice.of(&range) {
                        let slice = [Unit::DataSlice, Unit::Slice]
                            .into_iter()
                            .find_map(|unit| files.peek(unit.key(&object.key, n)));
                        if let Some(Block::File(file)) = slice {
                            in_files.push((file, Unit::Slice.within(n, &range)));
                        }
                    }
                }
            }
        }
        // What reads of the ranges would fetch: blocks, and the slices of the blocks that the
        // ranges cover little of.
        let fetch = FetchFor::Prefetch(scope);
        let (_, all) = self.fill(files, location, &object, ranges, None, fetch);
        #[cfg(target_os = "linux")]
        {
            if !advise_all_files {
                // Recovered blocks may start cold on disk. Keep early advice for those.
                in_files.retain(|(file, _)| file.generation < files.first_local_generation);
            }
            let advised = files.advise(in_files);
            self.cache
                .prefetch
                .advised
                .fetch_add(advised, Ordering::Relaxed);
        }
        #[cfg(not(target_os = "linux"))]
        drop(in_files);
        all
    }

    /// Fetches into the cache the blocks of `ranges` of the object at `location` that it lacks,
    /// such as those of a file another process wrote that this one will read: as prefetches,
    /// each once the queue of writes has room for it, so that none is dropped, and without
    /// keeping their bytes for reads. Returns once the fetch of every block started, or after
    /// [`WARM_PATIENCE`] with the cache too busy for the rest.
    pub async fn warm(&self, location: &Path, ranges: &[Range<u64>]) -> object_store::Result<()> {
        if self.cache.files.is_none() {
            return Ok(());
        }
        let key = self.location_key(location);
        if self.cache.known(&key).is_none() {
            let meta = self.inner.head(location).await?;
            self.cache.observe(&key, &meta);
        }
        let deadline = Instant::now() + WARM_PATIENCE;
        // A scope of its own each time, dropped at once: no read follows to take the bytes.
        while !self.prefetch(location, ranges, &Arc::new(PrefetchScope::default())) {
            if Instant::now() >= deadline {
                log::debug!("left the rest of {location} cold: the cache is busy");
                break;
            }
            tokio::time::sleep(WARM_POLL).await;
        }
        Ok(())
    }

    /// A place among the fetches ahead of reads and room in the queue of writes for a `unit`,
    /// if there are both.
    pub(super) fn ahead(
        &self,
        files: &Arc<BlockFiles>,
        scope: &Arc<PrefetchScope>,
        unit: Unit,
    ) -> Option<Ahead> {
        let cache = &self.cache;
        let slices = unit.size() / SLICE_SIZE;
        if cache.prefetching.fetch_add(slices, Ordering::Relaxed) + slices
            > cache.max_prefetching * PERMITS_PER_BLOCK as u64
        {
            cache.prefetching.fetch_sub(slices, Ordering::Relaxed);
            return None;
        }
        let place = Place(Arc::clone(cache), slices);
        Some(Ahead {
            room: files.reserve_unit(unit.size())?,
            scope: Arc::downgrade(scope),
            _place: place,
        })
    }
}
