//! A buffered writer pulls one finite stream of Arrow batches. Its plan contains
//! no input bytes. A new attempt reads the original batches from the beginning.

use std::sync::{Arc, Mutex};

use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result, internal_datafusion_err, internal_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use futures::StreamExt;
use lakeserve_mesh::{MeshCompression, MeshError, StreamReceiver, StreamSender};
use tokio::sync::oneshot;

use crate::error::fail_stream;
use crate::ipc::{BatchDecoder, BatchEncoder};
use crate::stage_input::StageInputExec;

/// A replayable, single-partition memory scan. Execute it just as the local
/// writer would, including its projection and DataFusion's batch splitting.
/// Changing batch boundaries can change Parquet pages and dictionary choices.
#[derive(Debug, Clone)]
pub(crate) struct Source {
    pub(crate) scan: Arc<dyn ExecutionPlan>,
    pub(crate) rows: u64,
}

impl Source {
    pub(crate) async fn send(
        self,
        request: oneshot::Receiver<StreamSender>,
        context: Arc<TaskContext>,
        compression: MeshCompression,
    ) {
        let Ok(mut sender) = request.await else {
            return;
        };
        match self.upload(&mut sender, context, compression).await {
            Ok(()) => {
                let _ = sender.finish().await;
            }
            Err(error) => {
                let _ = fail_stream(sender, &error).await;
            }
        }
    }

    async fn upload(
        &self,
        sender: &mut StreamSender,
        context: Arc<TaskContext>,
        compression: MeshCompression,
    ) -> Result<()> {
        let encoder = BatchEncoder::new(compression);
        let mut input = self.scan.execute(0, context)?;
        while let Some(batch) = input.next().await {
            let batch = batch?;
            if batch.num_rows() > 0 {
                sender
                    .send_parts(encoder.encode_parts(&batch)?)
                    .await
                    .map_err(error)?;
            }
        }
        Ok(())
    }
}

// IPC batches may share a backing allocation. The Arrow slice size excludes
// out-of-line view data, which the mesh sends along with the views.
pub(crate) fn batch_bytes(batch: &RecordBatch) -> u64 {
    batch
        .columns()
        .iter()
        .map(|column| {
            let bytes = match column.data_type() {
                DataType::Utf8View => 16 * column.len() + column.as_string_view().total_bytes_len(),
                DataType::BinaryView => {
                    16 * column.len() + column.as_binary_view().total_bytes_len()
                }
                _ => column
                    .to_data()
                    .get_slice_memory_size()
                    .unwrap_or_else(|_| column.get_array_memory_size()),
            };
            bytes as u64
        })
        .sum()
}

pub(crate) fn error(error: MeshError) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

pub(crate) fn bind(
    plan: Arc<dyn ExecutionPlan>,
    input: StreamReceiver,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut input = Some(input);
    let plan = plan
        .transform_up(|node| {
            let Some(stage) = node.downcast_ref::<StageInputExec<usize>>() else {
                return Ok(Transformed::no(node));
            };
            if *stage.input() != 0 {
                return internal_err!("unexpected exchange in a buffered writer");
            }
            let receiver = input
                .take()
                .ok_or_else(|| internal_datafusion_err!("more than one buffered writer input"))?;
            let source = Input {
                schema: node.schema(),
                receiver: Mutex::new(Some(receiver)),
            };
            let scan = StreamingTableExec::try_new(
                node.schema(),
                vec![Arc::new(source)],
                None,
                [],
                false,
                None,
            )?;
            Ok(Transformed::yes(Arc::new(scan) as Arc<dyn ExecutionPlan>))
        })?
        .data;
    if input.is_some() {
        return internal_err!("missing buffered writer input");
    }
    Ok(plan)
}

#[derive(Debug)]
struct Input {
    schema: SchemaRef,
    receiver: Mutex<Option<StreamReceiver>>,
}

impl PartitionStream for Input {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let receiver = self
            .receiver
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let decoder = BatchDecoder::new(Arc::clone(&self.schema));
        let batches =
            futures::stream::try_unfold((receiver, decoder), |(receiver, decoder)| async move {
                let Some(mut receiver) = receiver else {
                    return internal_err!("buffered writer input executed twice");
                };
                let Some(message) = receiver.next().await else {
                    return Ok(None);
                };
                let batch = decoder.decode(message.map_err(error)?)?;
                Ok(Some((batch, (Some(receiver), decoder))))
            });
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        ))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int64Array, StringViewArray};

    use super::*;

    #[test]
    fn placement_counts_only_the_slice() -> Result<()> {
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from_iter_values(0..100)) as ArrayRef,
        )])?;
        let slice = batch.slice(23, 32);
        assert_eq!(batch_bytes(&slice), 8 * 32);
        Ok(())
    }

    #[test]
    fn out_of_line_view_values_count_towards_placement() -> Result<()> {
        let values = StringViewArray::from(vec!["a".repeat(4096), "b".repeat(8192)]);
        let batch = RecordBatch::try_from_iter([("body", Arc::new(values) as ArrayRef)])?;
        assert_eq!(batch_bytes(&batch.slice(1, 1)), 8192 + 16);
        Ok(())
    }
}
