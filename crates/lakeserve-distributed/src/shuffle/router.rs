//! How the inputs of a shuffle writer filter their rows, group them by exchange partition and
//! add the groups to the partitions' batches in progress (see [`super::buffer`]).

use std::sync::{Arc, OnceLock};

use datafusion::arrow::array::{BooleanArray, RecordBatch};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::filter_record_batch;
use datafusion::common::{DataFusionError, Result, exec_datafusion_err};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder, Time};
use futures::StreamExt;
use tokio::sync::mpsc;

use super::buffer::{Handed, PartitionBuffer, PartitionInput};
use super::partition::{PartitionedRows, hash_partition_ids};
use crate::ipc::BatchEncoder;
use crate::runtime_filter::{RuntimeFilter, contains_by_owner, drop_unmatched, key_hashes};

/// Rows per partition an input groups before adding them to the partitions' batches: a part of a
/// few rows costs about as much to add as a large one.
const PART_ROWS: usize = 128;
/// Batches an input holds at most while grouping, since the rows held pin their buffers.
const MAX_GROUPED_BATCHES: usize = 4;

/// How the inputs of a writer filter and partition their rows, and where they send them.
pub(super) struct Router {
    hash_exprs: Vec<PhysicalExprRef>,
    /// Filters that hold every key, which check rows before they are partitioned.
    whole: Vec<(Arc<RuntimeFilter>, Vec<PhysicalExprRef>)>,
    /// Filters that check each row against the part of the owner of its partition.
    by_owner: Vec<(Arc<RuntimeFilter>, Vec<PhysicalExprRef>)>,
    /// Each partition's batch in progress, and the queue of its full batches, encoded.
    partitions: Vec<PartitionInput>,
    encoder: BatchEncoder,
    /// The rows an input groups before handing them over.
    group_rows: usize,
    /// The first error of a partition writer, which stops the inputs.
    writer_failed: Arc<OnceLock<Arc<DataFusionError>>>,
}

impl Router {
    pub(super) fn new(
        hash_exprs: Vec<PhysicalExprRef>,
        filters: &[(Arc<RuntimeFilter>, Vec<PhysicalExprRef>)],
        partitions: Vec<PartitionInput>,
        encoder: BatchEncoder,
        batch_size: usize,
        writer_failed: Arc<OnceLock<Arc<DataFusionError>>>,
    ) -> Self {
        let (whole, by_owner): (Vec<_>, Vec<_>) = filters
            .iter()
            .cloned()
            .partition(|(filter, _)| filter.whole());
        let group_rows =
            (partitions.len() * PART_ROWS).clamp(batch_size, MAX_GROUPED_BATCHES * batch_size);
        Self {
            hash_exprs,
            whole,
            by_owner,
            partitions,
            encoder,
            group_rows,
            writer_failed,
        }
    }
}

/// The metrics of one input of a writer, named as `RepartitionExec` names its own.
pub(super) struct InputMetrics {
    fetch_time: Time,
    filter_time: Time,
    repartition_time: Time,
    send_time: Time,
    input_rows: Count,
    output_rows: Count,
}

impl InputMetrics {
    pub(super) fn new(metrics: &ExecutionPlanMetricsSet, input: usize) -> Self {
        Self {
            fetch_time: MetricBuilder::new(metrics).subset_time("fetch_time", input),
            filter_time: MetricBuilder::new(metrics).subset_time("filter_time", input),
            repartition_time: MetricBuilder::new(metrics).subset_time("repartition_time", input),
            send_time: MetricBuilder::new(metrics).subset_time("send_time", input),
            input_rows: MetricBuilder::new(metrics).counter("input_rows", input),
            output_rows: MetricBuilder::new(metrics).output_rows(input),
        }
    }
}

/// One input partition of a writer: it filters its rows, groups them by exchange partition and
/// adds the groups to the partitions' batches.
pub(super) struct Input {
    router: Arc<Router>,
    rows: PartitionedRows,
    hashes: Vec<u64>,
    partition_ids: Vec<u32>,
    /// The partition this input adds its groups to first, which differs between inputs, so that
    /// inputs that flush at once do not wait for one another's batches in turn.
    first_partition: usize,
    /// Batches the groups completed, which wait for nothing while the input adds its groups.
    full: Vec<RecordBatch>,
    metrics: InputMetrics,
}

impl Input {
    pub(super) fn new(router: Arc<Router>, index: usize, metrics: InputMetrics) -> Self {
        let partitions = router.partitions.len();
        Self {
            rows: PartitionedRows::new(partitions),
            first_partition: index.wrapping_mul(partitions.div_ceil(8) | 1) % partitions.max(1),
            router,
            hashes: vec![],
            partition_ids: vec![],
            full: vec![],
            metrics,
        }
    }

    pub(super) async fn run(mut self, mut stream: SendableRecordBatchStream) -> Result<()> {
        loop {
            let timer = self.metrics.fetch_time.timer();
            let next = stream.next().await.transpose()?;
            timer.done();
            let Some(batch) = next else {
                break;
            };
            self.route(batch)?;
            if self.rows.rows() >= self.router.group_rows
                || self.rows.batches() >= MAX_GROUPED_BATCHES
            {
                self.flush().await?;
            }
        }
        self.flush().await
    }

    /// Filters `batch` and adds its rows to those held, with their exchange partitions.
    fn route(&mut self, batch: RecordBatch) -> Result<()> {
        self.metrics.input_rows.add(batch.num_rows());
        let batch = self.filter_whole(batch)?;
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let (batch, partitioned) = self.filter_by_owner(batch)?;
        if batch.num_rows() > 0 {
            if !partitioned {
                self.partition(&batch)?;
            }
            self.rows.push(batch, &self.partition_ids);
        }
        Ok(())
    }

    fn partition(&mut self, batch: &RecordBatch) -> Result<()> {
        let _timer = self.metrics.repartition_time.timer();
        hash_partition_ids(
            &self.router.hash_exprs,
            batch,
            self.router.partitions.len(),
            &mut self.hashes,
            &mut self.partition_ids,
        )
    }

    /// Drops the rows that the filters holding every key rule out.
    fn filter_whole(&mut self, mut batch: RecordBatch) -> Result<RecordBatch> {
        for (filter, keys) in &self.router.whole {
            let Some(parts) = filter.ready() else {
                continue;
            };
            let _timer = self.metrics.filter_time.timer();
            let checked = batch.num_rows();
            batch = drop_unmatched(batch, keys, &parts[0], &mut self.hashes)?;
            filter.record(checked, batch.num_rows());
        }
        Ok(batch)
    }

    /// Drops the rows that the part of their partition's owner rules out, for each filter whose
    /// parts have all arrived; returns whether the rows' partitions are found.
    fn filter_by_owner(&mut self, batch: RecordBatch) -> Result<(RecordBatch, bool)> {
        if !self
            .router
            .by_owner
            .iter()
            .any(|(f, _)| f.ready().is_some())
        {
            return Ok((batch, false));
        }
        self.partition(&batch)?;
        let mut keep: Option<BooleanBuffer> = None;
        for (filter, keys) in &self.router.by_owner {
            let Some(owners) = filter.ready() else {
                continue;
            };
            let _timer = self.metrics.filter_time.timer();
            key_hashes(keys, &batch, &mut self.hashes)?;
            let kept =
                contains_by_owner(owners, filter.owner_of(), &self.partition_ids, &self.hashes);
            filter.record(batch.num_rows(), kept.count_set_bits());
            keep = Some(match keep {
                Some(keep) => &keep & &kept,
                None => kept,
            });
        }
        let Some(keep) = keep.filter(|keep| keep.count_set_bits() < batch.num_rows()) else {
            return Ok((batch, true));
        };
        let batch = filter_record_batch(&batch, &BooleanArray::new(keep.clone(), None))?;
        let mut kept = 0;
        for row in keep.set_indices() {
            self.partition_ids[kept] = self.partition_ids[row];
            kept += 1;
        }
        self.partition_ids.truncate(kept);
        Ok((batch, true))
    }

    /// Adds the rows held to their partitions' batches, and queues the batches that they complete
    /// for the partitions' writers: as they are for a writer that has nothing in hand, encoded for
    /// one that is busy.
    async fn flush(&mut self) -> Result<()> {
        let timer = self.metrics.repartition_time.timer();
        let mut parts = self.rows.take()?;
        timer.done();
        if parts.is_empty() {
            return Ok(());
        }
        let _timer = self.metrics.send_time.timer();
        let first = parts
            .iter()
            .position(|(partition, _)| *partition >= self.first_partition)
            .unwrap_or(0);
        parts.rotate_left(first);
        let mut sent = 0;
        let mut full = std::mem::take(&mut self.full);
        for (partition, part) in parts {
            let (buffer, queue) = &self.router.partitions[partition];
            if buffer.unread() {
                continue;
            }
            sent += part.num_rows();
            buffer.push(part, &mut full)?;
            for batch in full.drain(..) {
                let handed = self.encoded_unless_idle(buffer, batch)?;
                self.hand(queue, handed).await?;
            }
        }
        self.full = full;
        self.metrics.output_rows.add(sent);
        Ok(())
    }

    /// A full batch for a partition's writer: as it is if the writer is idle, to encode it there
    /// while the input goes on, or else encoded here, since the writer is still busy.
    fn encoded_unless_idle(&self, buffer: &PartitionBuffer, batch: RecordBatch) -> Result<Handed> {
        if buffer.claim_idle_writer() {
            return Ok(Handed::Batch(batch));
        }
        let message = self.router.encoder.encode(&batch)?;
        #[cfg(test)]
        super::buffer::Work::add(&buffer.work.batches_encoded_by_inputs);
        buffer.handing();
        Ok(Handed::Encoded(message))
    }

    /// Queues `handed` for a partition's writer, waiting while its queue is full.
    async fn hand(&self, queue: &mpsc::Sender<Handed>, handed: Handed) -> Result<()> {
        // A writer that stopped reading failed, and its error ends the input.
        if queue.send(handed).await.is_err() {
            return Err(match self.router.writer_failed.get() {
                Some(e) => DataFusionError::from(e),
                None => exec_datafusion_err!("an exchange partition's writer stopped"),
            });
        }
        Ok(())
    }
}
