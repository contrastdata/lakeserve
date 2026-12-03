// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The memory of a data file writer, reserved from the query's pool.
//!
//! A writer's open files hold the encoders' buffers, which they cannot write without, and the
//! completed pages of the row groups in progress, which wait for the row group to finish. The
//! first is a non-spillable floor; the pages are a spillable surplus that moves to a temporary
//! file when the pool refuses it, so row groups keep their size.

use std::fs::File;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use bytes::Bytes;
use datafusion::execution::disk_manager::DiskManager;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::execution::spill_file::{SpillFile, SpillWriter};
use datafusion_common::{DataFusionError, Result};
use lakeserve_memory::QueryMemory;
use parquet::arrow::arrow_writer::{PageKey, PageStore, PageStoreArgs, PageStoreFactory};
use parquet::errors::ParquetError;

/// A page of a row group in progress, of the column chunk whose store is `store`.
struct Page {
    store: usize,
    data: PageData,
}

enum PageData {
    Memory(Bytes),
    Disk { offset: u64, len: usize },
    Taken,
}

/// The pages of one file's row groups in progress, over all of their column chunks.
#[derive(Default)]
struct Pages {
    pages: Vec<Page>,
    /// Pages not yet taken.
    live: usize,
    /// Bytes of the pages held in memory.
    resident: usize,
    /// Bytes of the pages held in memory, by column chunk store.
    store_resident: Vec<usize>,
    spill: Option<Spill>,
}

/// The temporary file a file's pages moved to.
struct Spill {
    /// Keeps the file, which the disk manager deletes once dropped.
    _file: Arc<dyn SpillFile>,
    handle: File,
    writer: Box<dyn SpillWriter>,
    len: u64,
}

/// Buffers the pages of one data file in memory, and moves them to a temporary file of the
/// disk manager on request; as a [`PageStore`], the pages of one column chunk, so that row groups
/// encoded at the same time each report their own.
#[derive(Clone)]
pub(crate) struct SpillablePages {
    pages: Arc<Mutex<Pages>>,
    disk: Arc<DiskManager>,
    store: usize,
}

impl std::fmt::Debug for SpillablePages {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpillablePages")
            .field("resident", &self.resident())
            .finish_non_exhaustive()
    }
}

impl SpillablePages {
    pub(crate) fn new(disk: Arc<DiskManager>) -> Self {
        Self {
            pages: Arc::default(),
            disk,
            store: 0,
        }
    }

    fn lock(&self) -> MutexGuard<'_, Pages> {
        self.pages.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The bytes of the file's pages in memory.
    pub(crate) fn resident(&self) -> usize {
        self.lock().resident
    }

    pub(crate) fn metadata_size(&self) -> usize {
        let pages = self.lock();
        pages.pages.capacity() * std::mem::size_of::<Page>()
            + pages.store_resident.capacity() * std::mem::size_of::<usize>()
    }

    /// Moves the pages in memory to the temporary file.
    pub(crate) fn spill(&self) -> Result<()> {
        let mut pages = self.lock();
        if pages.resident == 0 {
            return Ok(());
        }
        if pages.spill.is_none() {
            let file = self.disk.create_tmp_file("Iceberg data file pages")?;
            let path = file.path().ok_or_else(|| {
                DataFusionError::Execution(
                    "Iceberg data file pages spill to local files only".to_string(),
                )
            })?;
            let handle = File::open(path)?;
            let writer = file.open_writer()?;
            pages.spill = Some(Spill {
                _file: file,
                handle,
                writer,
                len: 0,
            });
        }
        let Pages {
            pages: list,
            resident,
            store_resident,
            spill: Some(spill),
            ..
        } = &mut *pages
        else {
            return Ok(());
        };
        for page in list.iter_mut() {
            let PageData::Memory(bytes) = &page.data else {
                continue;
            };
            let len = bytes.len();
            spill.writer.write_all(bytes)?;
            page.data = PageData::Disk {
                offset: spill.len,
                len,
            };
            spill.len += len as u64;
            *resident -= len;
            store_resident[page.store] -= len;
        }
        spill.writer.flush()?;
        Ok(())
    }
}

impl PageStoreFactory for SpillablePages {
    fn create(&self, _args: &PageStoreArgs<'_>) -> parquet::errors::Result<Box<dyn PageStore>> {
        let store = {
            let mut pages = self.lock();
            pages.store_resident.push(0);
            pages.store_resident.len() - 1
        };
        Ok(Box::new(Self {
            store,
            ..self.clone()
        }))
    }
}

impl PageStore for SpillablePages {
    fn put(&mut self, value: Bytes) -> parquet::errors::Result<PageKey> {
        let store = self.store;
        let mut pages = self.lock();
        let key = PageKey::new(pages.pages.len() as u64);
        pages.resident += value.len();
        if pages.store_resident.len() <= store {
            pages.store_resident.resize(store + 1, 0);
        }
        pages.store_resident[store] += value.len();
        pages.live += 1;
        pages.pages.push(Page {
            store,
            data: PageData::Memory(value),
        });
        Ok(key)
    }

    fn take(&mut self, key: PageKey) -> parquet::errors::Result<Bytes> {
        let mut pages = self.lock();
        let page = pages
            .pages
            .get(key.get() as usize)
            .filter(|page| page.store == self.store)
            .ok_or_else(|| ParquetError::General(format!("invalid page key {}", key.get())))?;
        let bytes = match &page.data {
            PageData::Memory(bytes) => bytes.clone(),
            PageData::Disk { offset, len } => {
                let spill = pages.spill.as_ref().ok_or_else(|| {
                    ParquetError::General("spilled page without a spill file".to_string())
                })?;
                let mut buffer = vec![0; *len];
                spill
                    .handle
                    .read_exact_at(&mut buffer, *offset)
                    .map_err(|e| ParquetError::External(Box::new(e)))?;
                Bytes::from(buffer)
            }
            PageData::Taken => return Err(ParquetError::General("page taken twice".to_string())),
        };
        let page = &mut pages.pages[key.get() as usize];
        if let PageData::Memory(bytes) = std::mem::replace(&mut page.data, PageData::Taken) {
            pages.resident -= bytes.len();
            pages.store_resident[self.store] -= bytes.len();
        }
        pages.live -= 1;
        // The row group is out: reuse the keys and the file for the next one.
        if pages.live == 0 {
            pages.pages.clear();
            pages.spill = None;
        }
        Ok(bytes)
    }

    fn memory_size(&self) -> usize {
        self.lock()
            .store_resident
            .get(self.store)
            .copied()
            .unwrap_or_default()
    }
}

/// The spills that [`WriterMemory::resize_pages`] makes at most before it fails.
const MAX_PAGE_SPILLS: usize = 64;

pub(crate) const UPLOAD_PART_SIZE: usize = 5 * 1024 * 1024;
/// The parts of a file that upload at once. Parts are slices of the bytes a file assembled for
/// upload, which are counted until the last of them is sent, so more at once hold no more memory.
pub(crate) const UPLOAD_CONCURRENCY: usize = 4;

/// The bytes of a file assembled for upload, counted while they upload.
#[derive(Debug)]
pub(crate) struct UploadReservation(MemoryReservation);

impl UploadReservation {
    pub(crate) fn free(&self) {
        self.0.free();
    }

    #[cfg(test)]
    fn size(&self) -> usize {
        self.0.size()
    }
}

/// Where a writer's files count the bytes they upload: the flush the writer reserved ahead,
/// then beyond it.
#[derive(Debug, Clone)]
pub(crate) struct WriterOutput {
    flush: Arc<MemoryReservation>,
    /// Held while the flush is sized or split, which the writer and its files' uploads do on
    /// different threads: a split must not take more than the flush holds when it is made.
    resizing: Arc<Mutex<()>>,
    uploads: Arc<Mutex<Vec<Weak<UploadReservation>>>>,
}

impl WriterOutput {
    /// Counts `bytes` of a file assembled for upload, while they upload: from the flush reserved
    /// ahead, then beyond it. The bytes are held already, so the rest is counted, not asked for:
    /// refusing it would fail the write and free nothing.
    pub(crate) fn reserve(&self, bytes: usize) -> Arc<UploadReservation> {
        let reservation = {
            let _resizing = self.resizing.lock().unwrap_or_else(|e| e.into_inner());
            self.flush.split(bytes.min(self.flush.size()))
        };
        reservation.resize(bytes);
        let reservation = Arc::new(UploadReservation(reservation));
        let mut uploads = self.uploads.lock().unwrap_or_else(|e| e.into_inner());
        uploads.retain(|upload| upload.strong_count() > 0);
        uploads.push(Arc::downgrade(&reservation));
        reservation
    }

    /// The bytes the writer's files are uploading.
    fn uploading(&self) -> usize {
        self.uploads
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter_map(Weak::upgrade)
            .map(|upload| upload.0.size())
            .sum()
    }
}

/// What one writer partition holds in the pool: what its open files hold outside their pages,
/// the flush of its largest row group in progress, reserved ahead, and the pages of the row
/// groups in progress.
#[derive(Debug)]
pub(crate) struct WriterMemory {
    floor: MemoryReservation,
    flush: Arc<MemoryReservation>,
    pages: MemoryReservation,
    disk: Arc<DiskManager>,
    output: WriterOutput,
    /// What the query holds, which tells whether the server cancelled it, if it runs in a
    /// server's pool.
    query: Option<Arc<QueryMemory>>,
}

impl WriterMemory {
    pub(crate) fn new(
        name: &str,
        pool: &Arc<dyn MemoryPool>,
        disk: Arc<DiskManager>,
        query: Option<Arc<QueryMemory>>,
    ) -> Self {
        let floor = MemoryConsumer::new(name).register(pool);
        let flush = Arc::new(floor.new_empty());
        Self {
            output: WriterOutput {
                flush: Arc::clone(&flush),
                resizing: Arc::default(),
                uploads: Arc::default(),
            },
            floor,
            flush,
            pages: MemoryConsumer::new(format!("{name}Pages"))
                .with_can_spill(true)
                .register(pool),
            disk,
            query,
        }
    }

    /// Whether the server cancelled the query, whose pool refuses everything from then on.
    pub(crate) fn cancelled(&self) -> bool {
        self.query
            .as_ref()
            .is_some_and(|query| query.is_cancelled())
    }

    /// A store for the pages of a new data file.
    pub(crate) fn new_pages(&self) -> SpillablePages {
        SpillablePages::new(Arc::clone(&self.disk))
    }

    /// Where a new data file counts the bytes it uploads.
    pub(crate) fn output(&self) -> WriterOutput {
        self.output.clone()
    }

    /// Holds `held_bytes`, what the open files hold outside their pages, and the flush of
    /// `flush_bytes`, the largest row group in progress, less what the files are uploading.
    pub(crate) fn reserve_writer_floor(
        &mut self,
        held_bytes: usize,
        flush_bytes: usize,
    ) -> Result<()> {
        self.floor.try_resize(held_bytes)?;
        let _resizing = self
            .output
            .resizing
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.flush
            .try_resize(flush_bytes.saturating_sub(self.output.uploading()))
    }

    /// Holds `bytes` as the floor.
    #[cfg(test)]
    pub(crate) fn try_resize_floor(&mut self, bytes: usize) -> Result<()> {
        self.floor.try_resize(bytes)
    }

    #[cfg(test)]
    pub(crate) fn try_resize_floor_with_uploads(
        &mut self,
        bytes: usize,
        upload_budget: usize,
    ) -> Result<()> {
        self.floor
            .try_resize(bytes.saturating_sub(self.output.uploading().min(upload_budget)))
    }

    /// Holds `bytes` of pages, or what is resident once `spill` moved pages to disk; `spill`
    /// gives the pages then resident, or `None` when nothing is left to move.
    ///
    /// The writers' encoders add pages while others move, so a spill may leave as many resident
    /// as were asked for: it spills again, up to [`MAX_PAGE_SPILLS`] times, rather than fail the
    /// write while pages could still move.
    pub(crate) fn resize_pages(
        &mut self,
        mut bytes: usize,
        mut spill: impl FnMut() -> Result<Option<usize>>,
    ) -> Result<()> {
        let mut spills = 0;
        while self.pages.try_resize(bytes).is_err() {
            match spill()? {
                Some(resident) if spills < MAX_PAGE_SPILLS => {
                    bytes = resident;
                    spills += 1;
                }
                _ => return self.pages.try_resize(bytes),
            }
        }
        Ok(())
    }

    /// The bytes held as the floor, the flush reserved ahead included.
    #[cfg(test)]
    pub(crate) fn floor(&self) -> usize {
        self.floor.size() + self.flush.size() + self.output.uploading()
    }

    /// The bytes of pages held.
    #[cfg(test)]
    pub(crate) fn pages(&self) -> usize {
        self.pages.size()
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::execution::disk_manager::DiskManagerBuilder;
    use datafusion::execution::memory_pool::GreedyMemoryPool;

    use super::*;

    fn disk() -> Arc<DiskManager> {
        Arc::new(DiskManagerBuilder::default().build().unwrap())
    }

    #[test]
    fn spilled_pages_read_back_in_order() {
        let pages = SpillablePages::new(disk());
        let mut store = pages.clone();
        let first = store.put(Bytes::from_static(b"first")).unwrap();
        let second = store.put(Bytes::from_static(b"second")).unwrap();
        assert_eq!(pages.resident(), 11);
        pages.spill().unwrap();
        assert_eq!(pages.resident(), 0);
        let third = store.put(Bytes::from_static(b"third")).unwrap();
        assert_eq!(pages.resident(), 5);
        assert_eq!(&store.take(first).unwrap()[..], b"first");
        assert_eq!(&store.take(third).unwrap()[..], b"third");
        assert_eq!(&store.take(second).unwrap()[..], b"second");
        assert!(store.take(second).is_err());
        // Once every page is taken, the next row group starts again from the first key.
        assert_eq!(
            store.put(Bytes::from_static(b"next")).unwrap(),
            PageKey::new(0)
        );
    }

    #[test]
    fn column_stores_report_their_own_pages() {
        let pages = SpillablePages::new(disk());
        let mut first = SpillablePages {
            store: 0,
            ..pages.clone()
        };
        let mut second = SpillablePages {
            store: 1,
            ..pages.clone()
        };
        first.put(Bytes::from_static(b"abc")).unwrap();
        let key = second.put(Bytes::from_static(b"defgh")).unwrap();
        assert_eq!((first.memory_size(), second.memory_size()), (3, 5));
        assert_eq!(pages.resident(), 8);
        second.take(key).unwrap();
        assert_eq!((first.memory_size(), second.memory_size()), (3, 0));
        pages.spill().unwrap();
        assert_eq!((first.memory_size(), pages.resident()), (0, 0));
    }

    #[test]
    fn pages_spill_until_the_pool_has_room() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let mut memory = WriterMemory::new("IcebergWriter[0]", &pool, disk(), None);
        memory.try_resize_floor(60).unwrap();
        let mut resident = 80;
        memory
            .resize_pages(80, || {
                resident = 30;
                Ok(Some(resident))
            })
            .unwrap();
        assert_eq!(pool.reserved(), 90);
        // A spill that leaves more resident than was asked for, as the encoders added pages
        // meanwhile, spills again.
        let mut spills = [Some(100), Some(20)].into_iter();
        memory
            .resize_pages(50, || Ok(spills.next().flatten()))
            .unwrap();
        assert_eq!(pool.reserved(), 80);
        // Nothing left to move: the reservation fails.
        assert!(memory.resize_pages(50, || Ok(None)).is_err());
        assert!(memory.try_resize_floor(81).is_err());
    }
    #[test]
    fn spill_quota_failure_preserves_pages_and_releases_disk_space() {
        let disk = Arc::new(
            DiskManagerBuilder::default()
                .with_max_temp_directory_size(5)
                .build()
                .unwrap(),
        );
        let pages = SpillablePages::new(Arc::clone(&disk));
        let mut store = pages.clone();
        let first = store.put(Bytes::from_static(b"first")).unwrap();
        let second = store.put(Bytes::from_static(b"second")).unwrap();
        assert!(pages.spill().is_err());
        assert_eq!(disk.used_disk_space(), 5);
        assert_eq!(pages.resident(), 6);
        assert_eq!(store.take(first).unwrap(), Bytes::from_static(b"first"));
        assert_eq!(store.take(second).unwrap(), Bytes::from_static(b"second"));
        assert_eq!(disk.used_disk_space(), 0);
        let next = store.put(Bytes::from_static(b"next")).unwrap();
        pages.spill().unwrap();
        assert_eq!(disk.used_disk_space(), 4);
        assert_eq!(store.take(next).unwrap(), Bytes::from_static(b"next"));
        assert_eq!(disk.used_disk_space(), 0);
    }

    #[test]
    fn dropping_spilled_pages_releases_disk_space() {
        let disk = disk();
        let pages = SpillablePages::new(Arc::clone(&disk));
        let mut store = pages.clone();
        store.put(Bytes::from_static(b"page")).unwrap();
        pages.spill().unwrap();
        assert_eq!(disk.used_disk_space(), 4);
        drop(store);
        drop(pages);
        assert_eq!(disk.used_disk_space(), 0);
    }

    #[test]
    fn disabled_spilling_keeps_resident_pages_readable() {
        let disk = Arc::new(
            DiskManagerBuilder::default()
                .with_mode(datafusion::execution::disk_manager::DiskManagerMode::Disabled)
                .build()
                .unwrap(),
        );
        let pages = SpillablePages::new(disk);
        let mut store = pages.clone();
        let key = store.put(Bytes::from_static(b"page")).unwrap();
        assert!(pages.spill().is_err());
        assert_eq!(pages.resident(), 4);
        assert_eq!(store.take(key).unwrap(), Bytes::from_static(b"page"));
    }

    #[test]
    fn reservations_are_released_when_writer_is_dropped() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let mut memory = WriterMemory::new("IcebergWriter[0]", &pool, disk(), None);
        memory.try_resize_floor(60).unwrap();
        memory.resize_pages(30, || Ok(None)).unwrap();
        assert_eq!(pool.reserved(), 90);
        drop(memory);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn a_failed_spill_read_does_not_consume_the_page() {
        let pages = SpillablePages::new(disk());
        let mut store = pages.clone();
        let key = store.put(Bytes::from_static(b"page")).unwrap();
        pages.spill().unwrap();
        let path = pages
            .lock()
            .spill
            .as_ref()
            .unwrap()
            ._file
            .path()
            .unwrap()
            .to_owned();
        std::fs::write(&path, b"").unwrap();
        assert!(store.take(key).is_err());
        std::fs::write(&path, b"page").unwrap();
        assert_eq!(store.take(key).unwrap(), Bytes::from_static(b"page"));
    }
    #[test]
    fn oversized_uploads_do_not_consume_encoder_reservations() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let mut memory = WriterMemory::new("writer", &pool, disk(), None);
        memory.try_resize_floor(80).unwrap();
        let output = memory.output().reserve(60);
        memory.try_resize_floor_with_uploads(50, 20).unwrap();
        assert_eq!(pool.reserved(), 90);
        assert_eq!(memory.floor.size(), 30);
        drop(output);
        drop(memory);
        assert_eq!(pool.reserved(), 0);
    }
    #[test]
    fn uploads_take_the_prefunded_flush_then_count_beyond_it() {
        let mib = 1024 * 1024;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 * mib));
        let mut memory = WriterMemory::new("flush", &pool, disk(), None);
        memory.reserve_writer_floor(4 * mib, 32 * mib).unwrap();
        let output = memory.output();
        assert_eq!(pool.reserved(), 36 * mib);
        let payload = output.reserve(40 * mib);
        assert_eq!(payload.size(), 40 * mib);
        assert_eq!(memory.floor.size(), 4 * mib);
        assert_eq!(pool.reserved(), 44 * mib);
        // While it uploads, the floor prefunds no flush beside it.
        memory.reserve_writer_floor(4 * mib, 32 * mib).unwrap();
        assert_eq!(pool.reserved(), 44 * mib);
        drop(payload);
        memory.reserve_writer_floor(4 * mib, 0).unwrap();
        assert_eq!(pool.reserved(), 4 * mib);
        drop((output, memory));
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn uploads_split_the_flush_while_the_writer_resizes_it() {
        // Files' uploads split the flush on other threads while the writer sizes it again: a
        // split must never ask for more than the flush holds when it is made.
        let mib = 1024 * 1024;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * mib));
        let mut memory = WriterMemory::new("race", &pool, disk(), None);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let uploaders = (0..4)
            .map(|i| {
                let output = memory.output();
                let stop = Arc::clone(&stop);
                std::thread::spawn(move || {
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                        drop(output.reserve((i + 1) * 64 * 1024));
                    }
                })
            })
            .collect::<Vec<_>>();
        for round in 0..20_000 {
            memory
                .reserve_writer_floor(mib, (round % 7) * 256 * 1024)
                .unwrap();
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        for uploader in uploaders {
            uploader.join().unwrap();
        }
        memory.reserve_writer_floor(0, 0).unwrap();
        drop(memory);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn files_open_without_reserving_for_their_uploads() {
        let mib = 1024 * 1024;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(5 * mib));
        let mut memory = WriterMemory::new("fanout", &pool, disk(), None);
        memory.reserve_writer_floor(4 * mib, 0).unwrap();
        let outputs = (0..100).map(|_| memory.output()).collect::<Vec<_>>();
        assert_eq!(pool.reserved(), 4 * mib);
        // A full pool counts what a file assembled, rather than refuse the bytes it holds.
        let upload = outputs[0].reserve(2 * mib);
        assert_eq!(pool.reserved(), 6 * mib);
        drop((upload, outputs, memory));
        assert_eq!(pool.reserved(), 0);
    }
}
