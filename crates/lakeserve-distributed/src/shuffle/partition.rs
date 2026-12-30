//! Rows hashed into exchange partitions, as `RepartitionExec` hashes them.

use datafusion::arrow::array::{RecordBatch, UInt32Array};
use datafusion::arrow::compute::{interleave_record_batch, take_record_batch};
use datafusion::common::Result;
use datafusion::common::hash_utils::{RandomState, create_hashes};
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_expr_common::utils::evaluate_expressions_to_arrays;
use datafusion::physical_plan::repartition::REPARTITION_RANDOM_STATE;

/// Hashes the values of `exprs` in each row of `batch` into `hashes`.
pub(crate) fn hash_rows(
    exprs: &[PhysicalExprRef],
    batch: &RecordBatch,
    random_state: &RandomState,
    hashes: &mut Vec<u64>,
) -> Result<()> {
    let arrays = evaluate_expressions_to_arrays(exprs, batch)?;
    hashes.clear();
    hashes.resize(batch.num_rows(), 0);
    create_hashes(&arrays, random_state, hashes)?;
    Ok(())
}

/// The exchange partition of each row of `batch`, as `BatchPartitioner` assigns rows to
/// `partitions` partitions by `exprs`.
pub(crate) fn hash_partition_ids(
    exprs: &[PhysicalExprRef],
    batch: &RecordBatch,
    partitions: usize,
    hashes: &mut Vec<u64>,
    partition_ids: &mut Vec<u32>,
) -> Result<()> {
    hash_rows(
        exprs,
        batch,
        REPARTITION_RANDOM_STATE.random_state(),
        hashes,
    )?;
    let partitions = partitions as u64;
    partition_ids.clear();
    if partitions.is_power_of_two() {
        partition_ids.extend(hashes.iter().map(|hash| (hash & (partitions - 1)) as u32));
    } else {
        partition_ids.extend(hashes.iter().map(|hash| (hash % partitions) as u32));
    }
    Ok(())
}

/// The rows of several batches, grouped by exchange partition when taken.
pub(super) struct PartitionedRows {
    batches: Vec<RecordBatch>,
    /// The partition of each row held, batch after batch.
    partition_ids: Vec<u32>,
    /// How many rows each partition holds.
    counts: Vec<usize>,
    /// Where each partition's rows start in `order`.
    starts: Vec<usize>,
    /// The batch and row of each row held, partition after partition.
    order: Vec<(usize, usize)>,
}

impl PartitionedRows {
    pub(super) fn new(partitions: usize) -> Self {
        Self {
            batches: vec![],
            partition_ids: vec![],
            counts: vec![0; partitions],
            starts: Vec::with_capacity(partitions),
            order: vec![],
        }
    }

    pub(super) fn rows(&self) -> usize {
        self.partition_ids.len()
    }

    pub(super) fn batches(&self) -> usize {
        self.batches.len()
    }

    /// Adds `batch`, whose row `i` belongs to partition `partition_ids[i]`.
    pub(super) fn push(&mut self, batch: RecordBatch, partition_ids: &[u32]) {
        for partition in partition_ids {
            self.counts[*partition as usize] += 1;
        }
        self.partition_ids.extend_from_slice(partition_ids);
        self.batches.push(batch);
    }

    /// Each partition's rows as one batch, in the order they came, and no rows left: slices of
    /// one batch of all the rows held, grouped by partition, which is made in one pass rather
    /// than a batch per partition.
    pub(super) fn take(&mut self) -> Result<Vec<(usize, RecordBatch)>> {
        if self.batches.is_empty() {
            return Ok(vec![]);
        }
        // A counting sort of the rows by partition.
        self.starts.clear();
        let mut start = 0;
        for count in &self.counts {
            self.starts.push(start);
            start += count;
        }
        let grouped = if let [batch] = self.batches.as_slice()
            && u32::try_from(start).is_ok()
        {
            // A single batch needs only row indices. Keep it as is when every row
            // goes to the same destination.
            if self.counts.contains(&start) {
                batch.clone()
            } else {
                let mut order = vec![0_u32; start];
                for (row, partition) in self.partition_ids.iter().enumerate() {
                    let next = &mut self.starts[*partition as usize];
                    order[*next] = row as u32;
                    *next += 1;
                }
                take_record_batch(batch, &UInt32Array::from(order))?
            }
        } else {
            self.order.clear();
            self.order.resize(start, (0, 0));
            let mut partitions = self.partition_ids.iter();
            for (index, batch) in self.batches.iter().enumerate() {
                for (row, partition) in (0..batch.num_rows()).zip(&mut partitions) {
                    let next = &mut self.starts[*partition as usize];
                    self.order[*next] = (index, row);
                    *next += 1;
                }
            }
            let batches: Vec<&RecordBatch> = self.batches.iter().collect();
            interleave_record_batch(&batches, &self.order)?
        };
        let mut parts = vec![];
        let mut start = 0;
        for (partition, count) in self.counts.iter_mut().enumerate() {
            if *count > 0 {
                parts.push((partition, grouped.slice(start, *count)));
                start += *count;
                *count = 0;
            }
        }
        self.batches.clear();
        self.partition_ids.clear();
        Ok(parts)
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_expr::Partitioning;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::metrics::Time;
    use datafusion::physical_plan::repartition::BatchPartitioner;

    use super::*;

    #[test]
    fn rows_get_the_partitions_the_partitioner_gives_them() {
        let rows = 5_000;
        let schema = Arc::new(Schema::new(vec![
            Field::new("row", DataType::Int64, false),
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Utf8, true),
        ]));
        let keys = (0..rows as i64).map(|i| (i % 7 != 0).then_some(i.wrapping_mul(0x9e37_79b9)));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(0..rows as i64)),
                Arc::new(Int64Array::from_iter(keys)),
                Arc::new(StringArray::from_iter(
                    (0..rows).map(|i| (i % 5 != 0).then(|| format!("k{}", i % 1_000))),
                )),
            ],
        )
        .unwrap();
        let exprs: Vec<PhysicalExprRef> =
            vec![Arc::new(Column::new("a", 1)), Arc::new(Column::new("b", 2))];
        for partitions in [1, 7, 8, 240, 256] {
            let (mut hashes, mut partition_ids) = (vec![], vec![]);
            hash_partition_ids(&exprs, &batch, partitions, &mut hashes, &mut partition_ids)
                .unwrap();
            let mut partitioner = BatchPartitioner::try_new(
                Partitioning::Hash(exprs.clone(), partitions),
                Time::new(),
                0,
                1,
            )
            .unwrap();
            let mut seen = 0;
            for part in partitioner.partition_iter(batch.clone()).unwrap() {
                let (partition, part) = part.unwrap();
                let row = part
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for row in row.values() {
                    assert_eq!(partition_ids[*row as usize] as usize, partition);
                    seen += 1;
                }
            }
            assert_eq!(seen, rows);
        }
    }

    #[test]
    fn rows_come_out_one_batch_per_partition_in_the_order_they_came() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = |values: Vec<i64>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(values))],
            )
            .unwrap()
        };
        let mut rows = PartitionedRows::new(3);
        rows.push(batch(vec![10, 11, 12, 13]), &[2, 0, 2, 1]);
        rows.push(batch(vec![20, 21]), &[0, 2]);
        assert_eq!(rows.rows(), 6);
        let values = |part: &RecordBatch| {
            let column = part
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            column.values().to_vec()
        };
        let parts: Vec<(usize, Vec<i64>)> = rows
            .take()
            .unwrap()
            .iter()
            .map(|(partition, part)| (*partition, values(part)))
            .collect();
        assert_eq!(
            parts,
            vec![(0, vec![11, 20]), (1, vec![13]), (2, vec![10, 12, 21])]
        );
        assert_eq!(rows.rows(), 0);
        assert!(rows.take().unwrap().is_empty());
        rows.push(batch(vec![30]), &[1]);
        assert_eq!(values(&rows.take().unwrap()[0].1), vec![30]);
    }

    #[test]
    fn single_batch_routes_sliced_nullable_columns_like_several_batches() {
        use datafusion::arrow::array::{ArrayRef, DictionaryArray, StringViewArray};
        use datafusion::arrow::datatypes::Int8Type;

        let values = [
            Some("unused"),
            None,
            Some("a long value in the backing buffer"),
            Some("a"),
            Some("b"),
            None,
            Some("a"),
            Some("unused"),
        ];
        let batch = RecordBatch::try_from_iter(vec![
            (
                "row",
                Arc::new(Int64Array::from_iter_values(0..8)) as ArrayRef,
            ),
            (
                "view",
                Arc::new(StringViewArray::from_iter(values)) as ArrayRef,
            ),
            (
                "dict",
                Arc::new(DictionaryArray::<Int8Type>::from_iter(values)) as ArrayRef,
            ),
        ])
        .unwrap()
        .slice(1, 6);
        let mut rows = PartitionedRows::new(5);
        for ids in [[4, 2, 0, 2, 4, 4], [3; 6], [2, 0, 2, 1, 1, 3]] {
            rows.push(batch.clone(), &ids);
            let single = rows.take().unwrap();
            rows.push(batch.slice(0, 2), &ids[..2]);
            rows.push(batch.slice(2, 4), &ids[2..]);
            assert_eq!(single, rows.take().unwrap());
            assert!(rows.take().unwrap().is_empty());
        }
    }
}
