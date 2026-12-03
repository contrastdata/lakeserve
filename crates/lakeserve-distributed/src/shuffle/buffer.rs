//! The rows of one exchange partition between its writer's inputs and the writer.
//!
//! Every input of a writer routes rows to every partition, a few at a time: one flush of an input
//! holds about a hundred rows for each partition. Handing each such part to the partition's writer
//! through a queue costs a wakeup, the queue's synchronization and a batch freed on another thread,
//! per part, which the parts' rows do not repay. So the inputs coalesce the parts themselves, into
//! the partition's batch in progress, which they share, and the input whose part completes a batch
//! queues it for the writer. Velox's `PartitionedOutput` likewise has its drivers fill the
//! destinations' pages, and an output buffer hand full pages on.
//!
//! A full batch is encoded by whichever side has time for it, as the writer's state shows. An
//! input hands a writer that has nothing in hand the batch as it is, and the writer encodes it
//! while the input goes on routing; it encodes the batch itself while the writer is still busy
//! with what it was handed before. An input that routes most of a stage's rows, as one does after
//! a selective filter on clustered data, thus leaves the encoding of every partition to the
//! partitions' writers, on the cores that the other inputs leave idle, rather than doing it all
//! alone. A writer takes at most one batch to encode at a time, and the inputs encode all that it
//! cannot keep up with, so that the single writer of a gather never becomes the place where all
//! encoding happens; either way a batch costs one send.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::BatchCoalescer;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{Result, internal_datafusion_err};
use tokio::sync::mpsc;

/// Batches queued for a partition's writer before the inputs that complete more wait for it.
pub(super) const QUEUED_BATCHES: usize = 4;

/// What the inputs hold of a partition: its batch in progress, and the queue of its writer.
pub(super) type PartitionInput = (Arc<PartitionBuffer>, mpsc::Sender<Handed>);

/// What an input hands a partition's writer.
pub(super) enum Handed {
    /// A full batch that the input encoded, for the writer to send.
    Encoded(Bytes),
    /// A full batch for the writer to encode, handed when the writer had nothing in hand.
    Batch(RecordBatch),
}

/// One exchange partition's batch in progress, and what its writer has in hand.
pub(super) struct PartitionBuffer {
    /// The rows not yet in a full batch, from any input.
    rows: Mutex<BatchCoalescer>,
    /// Set once the partition's reader no longer reads it: its rows are dropped.
    unread: AtomicBool,
    /// What was handed to the writer and is not yet sent or dropped by it: queued, waiting for
    /// room in the queue, or in the writer's hands. None means that the writer is idle.
    handed: AtomicUsize,
    /// Where the partition's work was done, for the tests that check where it goes.
    #[cfg(test)]
    pub(super) work: Work,
}

/// Where a partition's work was done.
#[cfg(test)]
#[derive(Default, Debug)]
pub(super) struct Work {
    pub batches_encoded_by_inputs: AtomicUsize,
    pub batches_encoded_by_writer: AtomicUsize,
}

#[cfg(test)]
impl Work {
    pub(super) fn add(counter: &AtomicUsize) {
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

impl PartitionBuffer {
    /// A partition's buffer, and the queue that its writer reads.
    pub(super) fn new(
        schema: &SchemaRef,
        batch_size: usize,
    ) -> (Arc<Self>, mpsc::Sender<Handed>, mpsc::Receiver<Handed>) {
        let (queue, handed) = mpsc::channel(QUEUED_BATCHES);
        let buffer = Arc::new(Self {
            rows: Mutex::new(BatchCoalescer::new(Arc::clone(schema), batch_size)),
            unread: AtomicBool::new(false),
            handed: AtomicUsize::new(0),
            #[cfg(test)]
            work: Work::default(),
        });
        (buffer, queue, handed)
    }

    /// Whether the partition's rows are dropped, its reader having cancelled.
    pub(super) fn unread(&self) -> bool {
        self.unread.load(Ordering::Relaxed)
    }

    /// Drops the partition's rows from now on.
    pub(super) fn set_unread(&self) {
        self.unread.store(true, Ordering::Relaxed);
    }

    /// Whether the writer has nothing in hand; if so, what is handed next is counted as the
    /// writer's, and no other input finds the writer idle until the writer has dealt with it.
    pub(super) fn claim_idle_writer(&self) -> bool {
        self.handed
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
    }

    /// Counts an encoded batch handed to the writer, which is busy.
    pub(super) fn handing(&self) {
        self.handed.fetch_add(1, Ordering::AcqRel);
    }

    /// Records that the writer has sent or dropped what it was handed.
    pub(super) fn handled(&self) {
        self.handed.fetch_sub(1, Ordering::AcqRel);
    }

    /// Adds `part` to the batch in progress, and the batches it completes to `full`.
    pub(super) fn push(&self, part: RecordBatch, full: &mut Vec<RecordBatch>) -> Result<()> {
        let mut rows = self.lock()?;
        rows.push_batch(part)?;
        while let Some(batch) = rows.next_completed_batch() {
            full.push(batch);
        }
        Ok(())
    }

    /// The rows not yet in a full batch, as the last batches, once every input has ended.
    pub(super) fn finish(&self) -> Result<Vec<RecordBatch>> {
        let mut rows = self.lock()?;
        rows.finish_buffered_batch()?;
        let mut batches = vec![];
        while let Some(batch) = rows.next_completed_batch() {
            batches.push(batch);
        }
        Ok(batches)
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, BatchCoalescer>> {
        self.rows
            .lock()
            .map_err(|_| internal_datafusion_err!("an exchange partition's rows were poisoned"))
    }
}
