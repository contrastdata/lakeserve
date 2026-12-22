//! Returns the rows of a scan that reads sorted files backwards in the reverse of their order.
//!
//! A scan of Parquet files sorted ascending can read each file's row groups last to first, and
//! its files last to first, but reads the rows of each row group first to last: its rows come in
//! runs, each in the files' order, the runs in the reverse of it. [`ReverseRunsExec`] reverses
//! each run, which gives the rows in the reverse of the files' order: a `ORDER BY ... DESC` of
//! files sorted ascending, without a sort.

use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;

use datafusion::arrow::array::UInt32Array;
use datafusion::arrow::compute::take_record_batch;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::{OwnedRow, RowConverter, Rows, SortField};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::physical_plan::{FileScanConfig, ParquetSource};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{LexOrdering, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, CardinalityEffect, EmissionType};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use datafusion_common::utils::memory::get_record_batch_memory_size;
use datafusion_common::{Result, Statistics, internal_err};
use futures::TryStreamExt;

/// Whether the scan of `config` reads its files backwards for a [`ReverseRunsExec`]: in the order
/// it lists them, each file's row groups last to first, as they are in the file. The rows' order,
/// which the operator relies on, holds only while the scan's partitions keep their files, in
/// order, and no stage splits or regroups them.
pub fn reads_backwards(config: &FileScanConfig) -> bool {
    config.preserve_order
        && config
            .file_source
            .downcast_ref::<ParquetSource>()
            .is_some_and(|source| {
                source.reverse_row_groups() && source.sort_order_for_reorder().is_none()
            })
}

/// Returns each partition of its input's rows in `ordering`, where the input's rows of the
/// partition come as runs that are each in the reverse of `ordering` and follow one another in
/// it: where a row sorts before the one ahead of it in the reverse order, a new run starts, and
/// the operator returns each run reversed.
///
/// That gives the rows in `ordering` when the input reads blocks of rows (row groups) that are
/// each in the reverse of `ordering`, and are each at or after the block before it in `ordering`:
/// a run then starts at the start of a block, as where it does not, the row ahead of it, the last
/// of the block before, sorts before it in the reverse order, while bounding it in `ordering`.
/// A run of several blocks holds one value of the keys: rows that sort neither before nor after
/// one another, in any order. So each reversed run is in `ordering`, and each sorts at or after
/// the one before.
///
/// With a `fetch`, it returns that many rows at most, and holds that many of each run at most:
/// those at its end, which it returns first.
#[derive(Debug, Clone)]
pub struct ReverseRunsExec {
    input: Arc<dyn ExecutionPlan>,
    ordering: LexOrdering,
    fetch: Option<usize>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl ReverseRunsExec {
    /// Returns the rows of `input`, whose runs are each in the reverse of `ordering`, in
    /// `ordering`.
    pub fn new(input: Arc<dyn ExecutionPlan>, ordering: LexOrdering, fetch: Option<usize>) -> Self {
        let mut equivalences = input.equivalence_properties().clone();
        equivalences.clear_orderings();
        equivalences.add_ordering(ordering.clone());
        let properties = Arc::new(PlanProperties::new(
            equivalences,
            input.output_partitioning().clone(),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            input,
            ordering,
            fetch,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    /// The order of the rows it returns.
    pub fn ordering(&self) -> &LexOrdering {
        &self.ordering
    }
}

impl DisplayAs for ReverseRunsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ReverseRunsExec: expr=[{}]", self.ordering)?;
        if let Some(fetch) = self.fetch {
            write!(f, ", fetch={fetch}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for ReverseRunsExec {
    fn name(&self) -> &'static str {
        "ReverseRunsExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let mut recursion = TreeNodeRecursion::Continue;
        for sort in self.ordering.iter() {
            recursion = f(&sort.expr)?;
            if recursion == TreeNodeRecursion::Stop {
                break;
            }
        }
        Ok(recursion)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.as_slice() else {
            return internal_err!("ReverseRunsExec requires exactly one child");
        };
        Ok(Arc::new(Self::new(
            Arc::clone(input),
            self.ordering.clone(),
            self.fetch,
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, Arc::clone(&context))?;
        let schema = self.schema();
        let fields = self
            .ordering
            .iter()
            .map(|sort| {
                Ok(SortField::new_with_options(
                    sort.expr.data_type(&schema)?,
                    sort.options,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let runs = Runs {
            exprs: self
                .ordering
                .iter()
                .map(|sort| Arc::clone(&sort.expr))
                .collect(),
            converter: RowConverter::new(fields)?,
            run: VecDeque::new(),
            run_rows: 0,
            last: None,
            remaining: self.fetch,
            reservation: MemoryConsumer::new(format!("ReverseRunsExec[{partition}]"))
                .register(context.memory_pool()),
        };
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let stream = futures::stream::try_unfold(
            (input, runs, VecDeque::new(), false),
            |(mut input, mut runs, mut ready, mut ended)| async move {
                loop {
                    if let Some(batch) = ready.pop_front() {
                        return Ok(Some((batch, (input, runs, ready, ended))));
                    }
                    if ended || runs.remaining == Some(0) {
                        return Ok(None);
                    }
                    match input.try_next().await? {
                        Some(batch) => runs.push(batch, &mut ready)?,
                        None => {
                            runs.finish(&mut ready)?;
                            ended = true;
                        }
                    }
                }
            },
        )
        .inspect_ok(move |batch| metrics.record_output(batch.num_rows()));
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let [input] = input_stats else {
            return internal_err!("ReverseRunsExec requires exactly one child");
        };
        Ok(Arc::new(
            input.as_ref().clone().with_fetch(self.fetch, 0, 1)?,
        ))
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        Some(Arc::new(Self::new(
            Arc::clone(&self.input),
            self.ordering.clone(),
            limit,
        )))
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        if self.fetch.is_some() {
            CardinalityEffect::LowerEqual
        } else {
            CardinalityEffect::Equal
        }
    }
}

/// The run of a partition's rows that a [`ReverseRunsExec`] holds until it ends.
struct Runs {
    exprs: Vec<Arc<dyn PhysicalExpr>>,
    /// Encodes the keys so that rows in the operator's ordering encode in ascending order.
    converter: RowConverter,
    /// The rows of the current run, in their input order: slices of input batches.
    run: VecDeque<RecordBatch>,
    run_rows: usize,
    /// The keys of the last row of the run.
    last: Option<OwnedRow>,
    /// The rows still to return, with a fetch.
    remaining: Option<usize>,
    reservation: MemoryReservation,
}

impl Runs {
    /// Takes `batch` into the run, and puts the runs it ends, reversed, in `ready`.
    fn push(&mut self, batch: RecordBatch, ready: &mut VecDeque<RecordBatch>) -> Result<()> {
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(());
        }
        let keys = self.keys(&batch)?;
        let mut start = 0;
        for index in 0..rows {
            let row = keys.row(index);
            // A row before the one ahead of it in the input's order, after it in the
            // operator's, starts a run.
            let starts = match index {
                0 => self.last.as_ref().is_some_and(|last| row > last.row()),
                _ => row > keys.row(index - 1),
            };
            if starts {
                self.extend(batch.slice(start, index - start));
                self.finish(ready)?;
                start = index;
                if self.remaining == Some(0) {
                    return Ok(());
                }
            }
        }
        self.extend(batch.slice(start, rows - start));
        self.last = Some(keys.row(rows - 1).owned());
        self.trim();
        self.reserve()
    }

    /// The encoded keys of `batch`.
    fn keys(&self, batch: &RecordBatch) -> Result<Rows> {
        let columns = self
            .exprs
            .iter()
            .map(|expr| expr.evaluate(batch)?.into_array(batch.num_rows()))
            .collect::<Result<Vec<_>>>()?;
        Ok(self.converter.convert_columns(&columns)?)
    }

    fn extend(&mut self, rows: RecordBatch) {
        if rows.num_rows() > 0 {
            self.run_rows += rows.num_rows();
            self.run.push_back(rows);
        }
    }

    /// Drops the rows of the run that come after the fetch in the order it returns them: the
    /// first of the input's.
    fn trim(&mut self) {
        let Some(remaining) = self.remaining else {
            return;
        };
        while let Some(first) = self.run.front() {
            let excess = self.run_rows.saturating_sub(remaining);
            if excess == 0 {
                break;
            }
            if first.num_rows() <= excess {
                self.run_rows -= first.num_rows();
                self.run.pop_front();
            } else {
                let kept = first.num_rows() - excess;
                let first = first.slice(excess, kept);
                self.run_rows -= excess;
                self.run[0] = first;
            }
        }
    }

    fn reserve(&mut self) -> Result<()> {
        let bytes = self.run.iter().map(get_record_batch_memory_size).sum();
        self.reservation.try_resize(bytes)
    }

    /// Ends the run, and puts its rows, reversed, in `ready`.
    fn finish(&mut self, ready: &mut VecDeque<RecordBatch>) -> Result<()> {
        self.trim();
        while let Some(rows) = self.run.pop_back() {
            let count = match self.remaining {
                Some(remaining) => rows.num_rows().min(remaining),
                None => rows.num_rows(),
            };
            let last = u32::try_from(rows.num_rows()).map_err(|_| {
                datafusion_common::DataFusionError::Internal(
                    "ReverseRunsExec: a batch of more than u32::MAX rows".to_string(),
                )
            })?;
            let indices = UInt32Array::from_iter_values((0..last).rev().take(count));
            ready.push_back(take_record_batch(&rows, &indices)?);
            if let Some(remaining) = &mut self.remaining {
                *remaining -= count;
                if *remaining == 0 {
                    self.run.clear();
                    break;
                }
            }
        }
        self.run_rows = 0;
        self.reservation.free();
        Ok(())
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{Array, AsArray, Int64Array, StringArray};
    use datafusion::arrow::compute::SortOptions;
    use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_expr::expressions::Column;

    use super::*;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("j", DataType::Int64, true),
            Field::new("v", DataType::Utf8, true),
        ]))
    }

    /// A batch of rows `(k, j)`, each with a value that names its place in the input.
    fn batch(rows: &[(Option<i64>, i64)], first: usize) -> RecordBatch {
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|(_, j)| *j).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    (first..first + rows.len())
                        .map(|i| format!("r{i}"))
                        .collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    }

    fn key(name: &str, index: usize, descending: bool, nulls_first: bool) -> PhysicalSortExpr {
        PhysicalSortExpr::new(
            Arc::new(Column::new(name, index)),
            SortOptions {
                descending,
                nulls_first,
            },
        )
    }

    /// The rows the operator returns over `partitions` of batches, in `ordering`.
    async fn run(
        partitions: Vec<Vec<RecordBatch>>,
        ordering: Vec<PhysicalSortExpr>,
        fetch: Option<usize>,
    ) -> Vec<Vec<(Option<i64>, i64)>> {
        let input = MemorySourceConfig::try_new_exec(&partitions, schema(), None).unwrap();
        let exec = Arc::new(ReverseRunsExec::new(
            input,
            LexOrdering::new(ordering).unwrap(),
            fetch,
        ));
        let context = Arc::new(TaskContext::default());
        let mut out = vec![];
        for partition in 0..partitions.len() {
            let stream = exec.execute(partition, Arc::clone(&context)).unwrap();
            let batches = stream.try_collect::<Vec<_>>().await.unwrap();
            let mut rows = vec![];
            for batch in batches {
                let k = batch.column(0).as_primitive::<Int64Type>();
                let j = batch.column(1).as_primitive::<Int64Type>();
                for i in 0..batch.num_rows() {
                    rows.push((k.is_valid(i).then(|| k.value(i)), j.value(i)));
                }
            }
            out.push(rows);
        }
        out
    }

    /// Row groups of keys, ascending within each, read last to first.
    fn row_groups(groups: &[&[i64]]) -> Vec<RecordBatch> {
        let mut first = 0;
        groups
            .iter()
            .map(|group| {
                let rows = group.iter().map(|k| (Some(*k), 0)).collect::<Vec<_>>();
                let batch = batch(&rows, first);
                first += rows.len();
                batch
            })
            .collect()
    }

    fn keys(rows: &[(Option<i64>, i64)]) -> Vec<Option<i64>> {
        rows.iter().map(|(k, _)| *k).collect()
    }

    #[tokio::test]
    async fn reverses_each_run() {
        let desc = vec![key("k", 0, true, false)];
        // Row groups [7, 8, 9], [4, 5, 6], [1, 2, 3], read last to first.
        let input = row_groups(&[&[7, 8, 9], &[4, 5, 6], &[1, 2, 3]]);
        let out = run(vec![input.clone()], desc.clone(), None).await;
        assert_eq!(
            keys(&out[0]),
            [9, 8, 7, 6, 5, 4, 3, 2, 1].map(Some).to_vec()
        );
        // A run that spans batches.
        let split = vec![
            batch(&[(Some(7), 0)], 0),
            batch(&[(Some(8), 0), (Some(9), 0), (Some(4), 0)], 1),
            batch(&[(Some(5), 0)], 4),
        ];
        let out = run(vec![split], desc.clone(), None).await;
        assert_eq!(keys(&out[0]), [9, 8, 7, 5, 4].map(Some).to_vec());
        // With a fetch, which ends within a run.
        for fetch in 0..=10 {
            let out = run(vec![input.clone()], desc.clone(), Some(fetch)).await;
            let expected = [9, 8, 7, 6, 5, 4, 3, 2, 1]
                .into_iter()
                .take(fetch)
                .map(Some)
                .collect::<Vec<_>>();
            assert_eq!(keys(&out[0]), expected, "fetch {fetch}");
        }
    }

    #[tokio::test]
    async fn ties_between_blocks_keep_the_order() {
        let desc = vec![key("k", 0, true, false)];
        // Equal keys across row groups: the blocks [5, 5] and [5, 5] make one run, as do a
        // constant block and the one after it that starts at its key.
        let input = row_groups(&[&[5, 7], &[5, 5], &[5, 5], &[3, 5], &[1, 1]]);
        let out = run(vec![input], desc.clone(), None).await;
        assert_eq!(
            keys(&out[0]),
            [7, 5, 5, 5, 5, 5, 5, 3, 1, 1].map(Some).to_vec()
        );
        // Every row the same key.
        let input = row_groups(&[&[2, 2], &[2, 2, 2]]);
        for fetch in [None, Some(1), Some(4), Some(9)] {
            let out = run(vec![input.clone()], desc.clone(), fetch).await;
            assert_eq!(out[0].len(), fetch.unwrap_or(5).min(5));
        }
    }

    #[tokio::test]
    async fn orders_by_every_key_and_places_nulls() {
        // Files sorted by `k ASC NULLS FIRST, j ASC`, read backwards for
        // `k DESC NULLS LAST, j DESC`.
        let ordering = vec![key("k", 0, true, false), key("j", 1, true, false)];
        let input = vec![
            batch(&[(Some(5), 4), (Some(5), 6), (Some(6), 0)], 0),
            batch(&[(Some(5), 1), (Some(5), 2), (Some(5), 3)], 3),
            batch(&[(None, 2), (None, 3), (Some(1), 0), (Some(5), 0)], 6),
        ];
        let out = run(vec![input], ordering, None).await;
        assert_eq!(
            out[0],
            vec![
                (Some(6), 0),
                (Some(5), 6),
                (Some(5), 4),
                (Some(5), 3),
                (Some(5), 2),
                (Some(5), 1),
                (Some(5), 0),
                (Some(1), 0),
                (None, 3),
                (None, 2),
            ]
        );
    }

    #[tokio::test]
    async fn partitions_reverse_on_their_own() {
        let desc = vec![key("k", 0, true, false)];
        let out = run(
            vec![
                row_groups(&[&[3, 4], &[1, 2]]),
                vec![],
                row_groups(&[&[9], &[8]]),
            ],
            desc,
            Some(3),
        )
        .await;
        assert_eq!(keys(&out[0]), [4, 3, 2].map(Some).to_vec());
        assert!(out[1].is_empty());
        assert_eq!(keys(&out[2]), [9, 8].map(Some).to_vec());
    }

    /// The operator returns what a sort of the same rows does, for any blocks of rows in the
    /// reverse of the ordering, each at or after the one before in it, with ties.
    #[tokio::test]
    async fn matches_a_sort_of_blocks_with_ties() {
        let desc = vec![key("k", 0, true, false), key("j", 1, true, false)];
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        for _ in 0..200 {
            // Ascending rows of few distinct keys, cut into blocks, read last block first.
            let len = usize::try_from(next(40)).unwrap() + 1;
            let mut rows = (0..len)
                .map(|_| {
                    let k = i64::try_from(next(4)).unwrap();
                    let j = i64::try_from(next(3)).unwrap();
                    (k, j)
                })
                .collect::<Vec<_>>();
            rows.sort_unstable();
            let mut blocks = vec![];
            let mut start = 0;
            while start < len {
                let end = (start + usize::try_from(next(6)).unwrap() + 1).min(len);
                blocks.push(rows[start..end].to_vec());
                start = end;
            }
            let mut first = 0;
            let mut batches = vec![];
            for block in blocks.iter().rev() {
                // A block may come as several batches.
                let mut at = 0;
                while at < block.len() {
                    let end = (at + usize::try_from(next(4)).unwrap() + 1).min(block.len());
                    let part = block[at..end]
                        .iter()
                        .map(|(k, j)| (Some(*k), *j))
                        .collect::<Vec<_>>();
                    batches.push(batch(&part, first));
                    first += part.len();
                    at = end;
                }
            }
            let fetch = match next(3) {
                0 => None,
                _ => Some(usize::try_from(next(50)).unwrap()),
            };
            let out = run(vec![batches], desc.clone(), fetch).await;
            let mut expected = rows.iter().map(|(k, j)| (Some(*k), *j)).collect::<Vec<_>>();
            expected.reverse();
            expected.truncate(fetch.unwrap_or(usize::MAX));
            assert_eq!(out[0], expected, "blocks {blocks:?}, fetch {fetch:?}");
        }
    }

    #[test]
    fn declares_its_ordering() {
        let input = MemorySourceConfig::try_new_exec(&[vec![]], schema(), None).unwrap();
        let ordering = LexOrdering::new([key("k", 0, true, false)]).unwrap();
        let exec = ReverseRunsExec::new(input, ordering.clone(), Some(5));
        assert_eq!(exec.properties().output_ordering(), Some(&ordering));
        assert_eq!(exec.fetch(), Some(5));
        assert!(
            datafusion::physical_plan::displayable(&exec)
                .one_line()
                .to_string()
                .contains("ReverseRunsExec: expr=[k@0 DESC NULLS LAST], fetch=5")
        );
    }
}
