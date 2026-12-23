//! Decoded batches of the flat columns of local Parquet files kept in memory, so that a scan
//! that reads them again neither decompresses nor decodes them.
//!
//! Prototype: `LAKESERVE_DECODED_BATCHES` is how many bytes to keep (none by default), and
//! `LAKESERVE_DECODED_BATCHES_READS` the read of a batch at which it is kept (the second by
//! default, so that data read once costs nothing).

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, make_array};
use datafusion::arrow::buffer::{BooleanBuffer, Buffer, NullBuffer};
use datafusion::arrow::datatypes::DataType;
use datafusion::parquet::file::page_cache::{ArrayCache, BatchKey};
use lakeserve_memory::{Shared, detached};
use quick_cache::sync::Cache;
use quick_cache::{OptionsBuilder, Weighter};

use super::sketch::FrequencySketch;

const TYPICAL_BATCH_BYTES: u64 = 64 << 10;

/// A batch of the file of an identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct FileBatch {
    file: u128,
    batch: BatchKey,
}

impl FileBatch {
    fn hash64(&self) -> u64 {
        let BatchKey {
            row_group,
            column,
            batch_size,
            batch,
        } = self.batch;
        [row_group, column, batch_size, batch].into_iter().fold(
            (self.file as u64) ^ (self.file >> 64) as u64,
            |hash, part| (hash.rotate_left(23) ^ part as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15),
        )
    }
}

#[derive(Clone)]
struct BatchBytes;

impl Weighter<FileBatch, ArrayRef> for BatchBytes {
    fn weight(&self, _: &FileBatch, batch: &ArrayRef) -> u64 {
        weight(batch.as_ref())
    }
}

/// The bytes of a batch. The strings of views lie in the buffers of their pages, which other
/// batches can share: each counts its own strings, at most.
fn weight(batch: &dyn Array) -> u64 {
    let strings = match batch.data_type() {
        DataType::Utf8View => batch.as_string_view().total_buffer_bytes_used(),
        DataType::BinaryView => batch.as_binary_view().total_buffer_bytes_used(),
        _ => return batch.get_array_memory_size() as u64,
    };
    (strings + 16 * batch.len() + batch.len() / 8 + 128) as u64
}

pub(super) struct DecodedBatches {
    batches: Cache<FileBatch, ArrayRef, BatchBytes>,
    sketch: FrequencySketch,
    keep_at: u64,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl fmt::Debug for DecodedBatches {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DecodedBatches")
            .field("batches", &self.batches.len())
            .field("bytes", &self.batches.weight())
            .field("hits", &self.hits)
            .field("misses", &self.misses)
            .finish()
    }
}

impl DecodedBatches {
    /// The server's batches, if it keeps any.
    pub(super) fn shared() -> Option<&'static Arc<Self>> {
        static SHARED: OnceLock<Option<Arc<DecodedBatches>>> = OnceLock::new();
        let number = |name| std::env::var(name).ok()?.parse::<u64>().ok();
        SHARED
            .get_or_init(|| {
                detached(|| {
                    Self::new(
                        number("LAKESERVE_DECODED_BATCHES")?,
                        number("LAKESERVE_DECODED_BATCHES_READS").unwrap_or(2),
                    )
                })
            })
            .as_ref()
    }

    fn new(limit: u64, keep_at: u64) -> Option<Arc<Self>> {
        if limit == 0 {
            return None;
        }
        let batches = (limit / TYPICAL_BATCH_BYTES).max(1) as usize;
        let options = OptionsBuilder::new()
            .estimated_items_capacity(batches)
            .weight_capacity(limit)
            .build()
            .ok()?;
        Some(Arc::new(Self {
            batches: Cache::with_options(
                options,
                BatchBytes,
                Default::default(),
                Default::default(),
            ),
            sketch: FrequencySketch::new(batches),
            keep_at,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }))
    }

    pub(super) fn file(self: &Arc<Self>, file: u128) -> Arc<dyn ArrayCache> {
        Arc::new(FileBatches {
            batches: Arc::clone(self),
            file,
        })
    }
}

/// The batches of one file, at one version.
#[derive(Debug)]
struct FileBatches {
    batches: Arc<DecodedBatches>,
    file: u128,
}

impl ArrayCache for FileBatches {
    fn get(&self, key: &BatchKey) -> Option<ArrayRef> {
        let key = FileBatch {
            file: self.file,
            batch: *key,
        };
        let found = self.batches.batches.get(&key);
        let counter = match found {
            Some(_) => &self.batches.hits,
            None => &self.batches.misses,
        };
        counter.fetch_add(1, Ordering::Relaxed);
        found
    }

    fn wants(&self, key: &BatchKey) -> bool {
        let key = FileBatch {
            file: self.file,
            batch: *key,
        };
        self.batches.sketch.increment(key.hash64()) >= self.batches.keep_at
    }

    fn offer(&self, key: &BatchKey, batch: &ArrayRef) {
        let key = FileBatch {
            file: self.file,
            batch: *key,
        };
        if self.batches.sketch.increment(key.hash64()) < self.batches.keep_at {
            return;
        }
        detached(|| {
            self.batches
                .batches
                .insert(key, server_owned(batch.as_ref()))
        });
    }
}

/// A copy of `batch` that counts toward no query, whichever drops it. Views keep pointing at the
/// strings in their pages.
fn server_owned(batch: &dyn Array) -> ArrayRef {
    let data = batch.to_data();
    let buffers = data
        .buffers()
        .iter()
        .enumerate()
        .map(|(index, buffer)| match index {
            0 => copy(buffer),
            _ => buffer.clone(),
        })
        .collect();
    let nulls = data.nulls().map(|nulls| {
        let bits = BooleanBuffer::new(copy(nulls.buffer()), nulls.offset(), nulls.len());
        NullBuffer::new(bits)
    });
    let builder = data.into_builder().buffers(buffers).nulls(nulls);
    // SAFETY: the buffers have the bytes of those of a valid array, aligned for any type.
    make_array(unsafe { builder.build_unchecked() })
}

fn copy(buffer: &Buffer) -> Buffer {
    struct Aligned {
        words: Vec<u128>,
        bytes: usize,
    }

    impl AsRef<[u8]> for Aligned {
        fn as_ref(&self) -> &[u8] {
            // SAFETY: the words are initialized, any byte is a `u8`, and there are at least
            // `bytes` of them.
            unsafe { std::slice::from_raw_parts(self.words.as_ptr().cast(), self.bytes) }
        }
    }

    let words = buffer
        .chunks(16)
        .map(|chunk| {
            let mut word = [0; 16];
            word[..chunk.len()].copy_from_slice(chunk);
            u128::from_ne_bytes(word)
        })
        .collect();
    let bytes = buffer.len();
    Buffer::from(Bytes::from_owner(Shared::new(Aligned { words, bytes })))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{BooleanArray, Int64Array, StringViewArray};
    use lakeserve_memory::{QueryMemory, in_scope};

    use super::*;

    fn key(batch: usize) -> BatchKey {
        BatchKey {
            row_group: 0,
            column: 0,
            batch_size: 8192,
            batch,
        }
    }

    #[test]
    fn a_batch_is_kept_from_its_second_read_on_for_its_file_alone() {
        let batches = DecodedBatches::new(64 << 20, 2).unwrap();
        let arrays: [ArrayRef; 3] = [
            Arc::new(Int64Array::from_iter(
                (0..8192).map(|i| (i % 3 != 0).then_some(i)),
            )),
            Arc::new(StringViewArray::from_iter((0..8192).map(|i| {
                (i % 5 != 0).then(|| format!("{i} is too long to be inlined"))
            }))),
            Arc::new(BooleanArray::from_iter((0..8191).map(|i| Some(i % 2 == 0)))),
        ];
        let query = QueryMemory::new();
        for (index, array) in arrays.iter().enumerate() {
            in_scope(&query, || {
                let file = batches.file(1);
                for read in 0..2 {
                    assert!(file.get(&key(index)).is_none(), "read {read}");
                    file.offer(&key(index), array);
                }
                assert_eq!(&file.get(&key(index)).unwrap(), array);
                assert!(batches.file(2).get(&key(index)).is_none());
            });
        }
        assert!(query.allocated().signed().unsigned_abs() < 16 << 10);
    }

    #[test]
    fn a_batch_read_in_part_is_wanted_whole_from_its_second_read_on() {
        let file = DecodedBatches::new(64 << 20, 2).unwrap().file(1);
        assert!(!file.wants(&key(0)));
        assert!(!file.wants(&key(1)));
        assert!(file.wants(&key(0)));
        // The read that wanted it offers it, and it is kept.
        let batch: ArrayRef = Arc::new(Int64Array::from_iter_values(0..8192));
        file.offer(&key(0), &batch);
        assert_eq!(&file.get(&key(0)).unwrap(), &batch);
    }
}
