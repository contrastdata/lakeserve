//! Runtime filters applied in a producer's scans, as a join's dynamic filter is in one process.
//!
//! A join's dynamic filter reaches the scans under its probe side when the plan is optimized, with
//! the join's keys as the scans see them. When the join runs in a later stage than the scans, the
//! coordinator keeps the filter in the producer's scans for the runtime filters that it plans for
//! the join (`RuntimeFilterUse.scan_filter`). Before the scans read, the producer waits a little
//! for the join's keys, then fills the dynamic filter with them: the summaries of the keys, which
//! the scans test the bounds of their row groups and pages against, and a test of each row's keys
//! that the scans apply while they decode: a list of the keys themselves if they are few. A filter whose summaries the scans can prune by is
//! waited for longest (`runtime_filter_scan_summary_wait_ms`), as Impala, Doris and Trino's
//! Iceberg connector wait about a second for theirs.
//!
//! A filter still missing when the wait is over is applied as it arrives, as by a producer that
//! waits for none, so that how soon the build ends against the wait never decides between a scan
//! that prunes and one that reads everything: under load, or from a cold cache, a build that
//! misses the wait still prunes the files the scans open after it arrives.
//!
//! A producer that waits for no filter applies it as it arrives: the scans test each row against
//! its parts, which keep every row until they have all arrived, so that the scans read on as they
//! would with any filter and drop the rows it rules out from the moment it arrives, before the
//! operators above them. The writer drops those that came before. Once the filter arrives the
//! producer fills the dynamic filter with it whole, summaries included, for the files the scans
//! open after; a filter still missing when the writer ends leaves it `true`.

use std::collections::HashMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use datafusion::arrow::array::BooleanArray;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, KeySetExpr, lit};
use datafusion::physical_expr::utils::conjunction;
use datafusion::physical_expr::{PhysicalExpr, PhysicalExprRef};
use datafusion::physical_plan::ExecutionPlan;

use super::bloom::contains_by_owner;
use super::registry::{MAX_KEPT, SAMPLE_ROWS};
use super::{RuntimeFilter, key_hashes};
use crate::extension::ExecutionCodecs;
use crate::scan_predicates::FilteredScan;
use crate::shuffle::hash_partition_ids;

/// A dynamic filter in a producer's scans that a runtime filter fills.
#[derive(Clone)]
pub(crate) struct ScanFilter {
    filter: Arc<RuntimeFilter>,
    /// The join's dynamic filter as the producer's scans read it.
    dynamic: PhysicalExprRef,
    /// How long the producer waits for the runtime filter before its scans read.
    wait: Duration,
    /// The partitions of the exchange, by which a row's keys find the owner whose part of a
    /// partitioned join's filter holds them.
    partitions: usize,
    /// Whether a runtime filter that comes after the wait is still applied as it arrives
    /// (`RuntimeFilterUse.apply_late`); else the scans read on without it, which the writer
    /// applies.
    apply_late: bool,
    /// Set once the dynamic filter is complete, filled or not.
    completed: Arc<AtomicBool>,
}

impl ScanFilter {
    pub(crate) fn new(
        filter: Arc<RuntimeFilter>,
        dynamic: PhysicalExprRef,
        wait: Duration,
        partitions: usize,
    ) -> Self {
        Self {
            filter,
            dynamic,
            wait,
            partitions,
            apply_late: true,
            completed: Arc::default(),
        }
    }

    /// The same, applying a runtime filter that comes after the wait only if `apply_late`.
    pub(crate) fn applied_late(self, apply_late: bool) -> Self {
        Self { apply_late, ..self }
    }

    /// Waits for the runtime filter, at most for the producer's wait, and fills the dynamic filter
    /// with it if it is complete by then, or completes it unfilled if its build abandoned it. A
    /// filter still missing by then has the dynamic filter test rows against the parts as they
    /// arrive, until [`Self::fill_late`], if the producer waits for none of it or applies it
    /// late; returns whether it does. Else the scans read on without it.
    pub(crate) async fn settle(&self) -> Result<bool> {
        let started = Instant::now();
        if !self.wait.is_zero() {
            self.filter.settled_within(self.wait).await;
        }
        if self.filter.is_settled() || (!self.wait.is_zero() && !self.apply_late) {
            self.fill(started)?;
            return Ok(false);
        }
        log::debug!(
            "scan filter {:?} late after {:?}",
            self.dynamic.expression_id(),
            started.elapsed()
        );
        self.test_on_arrival()?;
        Ok(true)
    }

    /// Has the dynamic filter test each row's keys against the runtime filter's parts, which keep
    /// every row until all have arrived. A dynamic filter still `true` would leave the scans
    /// waiting for its first test before they plan their next files.
    fn test_on_arrival(&self) -> Result<()> {
        let Some(dynamic) = self.dynamic.downcast_ref::<DynamicFilterPhysicalExpr>() else {
            return Ok(());
        };
        let keys = dynamic.original_children().to_vec();
        let summaries = vec![None; keys.len()];
        let probe = self.probe(keys.clone());
        dynamic.update_original(Arc::new(KeySetExpr::try_new(keys, summaries, Some(probe))?))
    }

    /// Fills the dynamic filter once the runtime filter arrives, for the rows the scans have yet
    /// to read, or completes it unfilled once the runtime filter is abandoned.
    pub(crate) async fn fill_late(&self) -> Result<()> {
        let started = Instant::now();
        self.filter.until_settled().await;
        self.fill(started)
    }

    /// Completes the dynamic filter `true` unless the runtime filter filled it: the scans ended
    /// before it arrived, and the rows they output are what they read.
    pub(crate) fn complete_unfilled(&self) -> Result<()> {
        let Some(dynamic) = self.dynamic.downcast_ref::<DynamicFilterPhysicalExpr>() else {
            return Ok(());
        };
        if self.completed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        dynamic.update_original(lit(true))?;
        dynamic.mark_complete();
        Ok(())
    }

    /// Fills the dynamic filter with the runtime filter if it is complete, else leaves it `true`,
    /// and completes it, unless it is complete already.
    fn fill(&self, started: Instant) -> Result<()> {
        let Some(dynamic) = self.dynamic.downcast_ref::<DynamicFilterPhysicalExpr>() else {
            return Ok(());
        };
        if self.completed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let filled = self.filled(dynamic)?;
        log::debug!(
            "scan filter {:?} after {:?}: {}",
            dynamic.expression_id(),
            started.elapsed(),
            match &filled {
                Some(filled) => format!("filled with {filled}"),
                None => "not filled".to_string(),
            }
        );
        dynamic.update_original(filled.unwrap_or_else(|| lit(true)))?;
        dynamic.mark_complete();
        Ok(())
    }

    /// The test of the scans' rows by the runtime filter, if it is complete.
    fn filled(&self, dynamic: &DynamicFilterPhysicalExpr) -> Result<Option<PhysicalExprRef>> {
        let Some((_, summaries)) = self.filter.complete() else {
            return Ok(None);
        };
        // The join's probe keys, as it created the filter: each instance of the filter in the
        // stage, in a scan or above one, sees them with its own children.
        let keys = dynamic.original_children().to_vec();
        let summaries = match summaries.len() == keys.len() {
            true => summaries.to_vec(),
            false => vec![None; keys.len()],
        };
        let exact = summaries
            .iter()
            .all(|summary| summary.as_ref().is_some_and(|summary| summary.is_exact()));
        // Few keys are listed, for scans that find rows by key, as a join in one process lists
        // them. Else exact summaries of one key test each row themselves, and otherwise each
        // row's keys are looked up in the part of the owner of their partition (summaries of
        // several keys test each key alone). Rows of several keys cost more to find in a list than
        // in the parts, which spare it most of them.
        let inner = match self.filter.listed() {
            Some(list) if keys.len() == 1 => Some(list.test(&keys)?),
            Some(list) => Some(conjunction([self.probe(keys.clone()), list.test(&keys)?])),
            None if exact && keys.len() == 1 => None,
            None => Some(self.probe(keys.clone())),
        };
        Ok(Some(Arc::new(KeySetExpr::try_new(keys, summaries, inner)?)))
    }

    /// The test of each row's `keys` in the runtime filter's part of the owner of its partition.
    fn probe(&self, keys: Vec<PhysicalExprRef>) -> PhysicalExprRef {
        Arc::new(BloomProbe {
            keys,
            filter: Arc::clone(&self.filter),
            partitions: self.partitions,
            kept: Arc::default(),
        })
    }
}

/// The dynamic filters that the scans of `plan` read and that no node of `plan` fills, by id.
pub(crate) fn unfilled_scan_filters(
    plan: &Arc<dyn ExecutionPlan>,
    codecs: &ExecutionCodecs,
) -> Result<HashMap<u64, PhysicalExprRef>> {
    let mut produced = std::collections::HashSet::new();
    let mut read = HashMap::new();
    plan.apply(|node| {
        produced.extend(
            node.dynamic_expressions_produced()
                .iter()
                .filter_map(|expr| expr.expression_id()),
        );
        let scan = FilteredScan::of(node, codecs);
        for conjunct in scan.iter().flat_map(FilteredScan::conjuncts) {
            conjunct.apply(|expr| {
                if expr.downcast_ref::<DynamicFilterPhysicalExpr>().is_some()
                    && let Some(id) = expr.expression_id()
                {
                    read.entry(id).or_insert_with(|| Arc::clone(expr));
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    read.retain(|id, _| !produced.contains(id));
    Ok(read)
}

/// Completes a dynamic filter that nothing will fill, so that the scans that read it read at once.
pub(crate) fn complete_unfilled(dynamic: &PhysicalExprRef) {
    if let Some(dynamic) = dynamic.downcast_ref::<DynamicFilterPhysicalExpr>() {
        dynamic.mark_complete();
    }
}

/// Whether a row's keys may be among the build keys of a runtime filter: the test of the writer,
/// in the scans. A partitioned join's filter has a part per owner of the exchange's partitions,
/// which holds the keys of the rows of its partitions.
struct BloomProbe {
    keys: Vec<PhysicalExprRef>,
    filter: Arc<RuntimeFilter>,
    /// The partitions of the exchange.
    partitions: usize,
    /// The rows it checked and kept, in every scan that reads it.
    kept: Arc<Kept>,
}

/// The rows a scan's test of a runtime filter checked and kept: like the writer, the scans stop
/// testing a filter that keeps more than `MAX_KEPT` of the first `SAMPLE_ROWS` rows, which costs
/// a lookup or two per row and rules out little.
#[derive(Debug, Default)]
struct Kept {
    checked: AtomicU64,
    kept: AtomicU64,
    unselective: AtomicBool,
}

impl Kept {
    fn record(&self, checked: usize, kept: usize) {
        let checked = self.checked.fetch_add(checked as u64, Ordering::Relaxed) + checked as u64;
        let kept = self.kept.fetch_add(kept as u64, Ordering::Relaxed) + kept as u64;
        if checked >= SAMPLE_ROWS && kept as f64 > MAX_KEPT * checked as f64 {
            self.unselective.store(true, Ordering::Relaxed);
        }
    }
}

impl fmt::Debug for BloomProbe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BloomProbe")
            .field("keys", &self.keys)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for BloomProbe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "runtime_filter_bloom(")?;
        for (index, key) in self.keys.iter().enumerate() {
            if index > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{key}")?;
        }
        write!(f, ")")
    }
}

impl PartialEq for BloomProbe {
    fn eq(&self, other: &Self) -> bool {
        self.keys == other.keys && Arc::ptr_eq(&self.filter, &other.filter)
    }
}

impl Eq for BloomProbe {}

impl Hash for BloomProbe {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.keys.hash(state);
        (Arc::as_ptr(&self.filter) as *const () as usize).hash(state);
    }
}

impl PhysicalExpr for BloomProbe {
    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(false)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let all = || Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))));
        if self.kept.unselective.load(Ordering::Relaxed) {
            return all();
        }
        let Some((parts, _)) = self.filter.complete() else {
            return all();
        };
        let mut hashes = vec![];
        let keep = match parts {
            [bloom] => {
                key_hashes(&self.keys, batch, &mut hashes)?;
                bloom.contains_each(&hashes)
            }
            owners => {
                // The rows' partitions as the producer's writer hashes them, by the same keys.
                let mut partition_ids = vec![];
                hash_partition_ids(
                    &self.keys,
                    batch,
                    self.partitions,
                    &mut hashes,
                    &mut partition_ids,
                )?;
                key_hashes(&self.keys, batch, &mut hashes)?;
                contains_by_owner(owners, self.filter.owner_of(), &partition_ids, &hashes)
            }
        };
        self.kept.record(batch.num_rows(), keep.count_set_bits());
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(
            keep, None,
        ))))
    }

    fn children(&self) -> Vec<&PhysicalExprRef> {
        self.keys.iter().collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<PhysicalExprRef>,
    ) -> Result<PhysicalExprRef> {
        Ok(Arc::new(Self {
            keys: children,
            filter: Arc::clone(&self.filter),
            partitions: self.partitions,
            kept: Arc::clone(&self.kept),
        }))
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self}")
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::arrow::datatypes::Field;
    use datafusion::common::key_summary::KeySummary;
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_expr::expressions::{Column, lit};
    use datafusion::physical_expr::utils::reassign_expr_columns;
    use datafusion::physical_plan::ExecutionPlan;

    use super::*;
    use crate::extension::BUILTINS;
    use crate::runtime_filter::registry::SUMMARY_INTERVALS;
    use crate::runtime_filter::{FilterKey, RuntimeFilterRegistry};
    use crate::shuffle::ExchangeKey;

    fn key() -> FilterKey {
        FilterKey {
            exchange: ExchangeKey {
                query: "q".into(),
                attempt: 0,
                exchange: 1,
            },
            filter: 0,
        }
    }

    /// A Parquet scan of `a` whose predicate is a join's dynamic filter on `a`, still `true`.
    fn scan_with_filter() -> (Arc<dyn ExecutionPlan>, PhysicalExprRef) {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let dynamic: PhysicalExprRef = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("a", 0)) as PhysicalExprRef],
            lit(true),
        ));
        let source = ParquetSource::new(Arc::clone(&schema)).with_predicate(Arc::clone(&dynamic));
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .build();
        (DataSourceExec::from_data_source(config), dynamic)
    }

    fn batch(values: Vec<i64>) -> RecordBatch {
        let a: ArrayRef = Arc::new(Int64Array::from(values));
        RecordBatch::try_from_iter([("a", a)]).unwrap()
    }

    fn kept(expr: &PhysicalExprRef, values: Vec<i64>) -> Vec<bool> {
        let rows = batch(values);
        let kept = expr
            .evaluate(&rows)
            .unwrap()
            .into_array(rows.num_rows())
            .unwrap();
        let kept = kept.as_any().downcast_ref::<BooleanArray>().unwrap();
        kept.iter().map(|k| k.unwrap_or(false)).collect()
    }

    #[tokio::test]
    async fn a_scan_filter_is_filled_with_the_build_keys_or_completed_without_them() {
        let (scan, dynamic) = scan_with_filter();
        let unfilled = unfilled_scan_filters(&scan, &BUILTINS).unwrap();
        let id = dynamic.expression_id().unwrap();
        assert!(Arc::ptr_eq(&unfilled[&id], &dynamic));

        // The keys 3 and 7, summarized exactly: the summaries test each row.
        let filters = RuntimeFilterRegistry::default();
        let filter = filters.filter(&key(), 1);
        let keys: ArrayRef = Arc::new(Int64Array::from(vec![3, 7]));
        let summary = KeySummary::try_new(&[keys], SUMMARY_INTERVALS).unwrap();
        let mut bloom = crate::runtime_filter::bloom::Bloom::for_keys(2);
        let mut hashes = vec![];
        key_hashes(
            &[Arc::new(Column::new("a", 0)) as PhysicalExprRef],
            &batch(vec![3, 7]),
            &mut hashes,
        )
        .unwrap();
        hashes.iter().for_each(|&hash| bloom.insert(hash));
        filters.add(&key(), 0, 1, bloom, vec![summary]);
        let scan_filter = ScanFilter::new(
            Arc::clone(&filter),
            Arc::clone(&dynamic),
            Duration::from_secs(1),
            1,
        );
        assert!(!scan_filter.settle().await.unwrap());
        let filled = dynamic.downcast_ref::<DynamicFilterPhysicalExpr>().unwrap();
        assert!(filled.is_complete());
        assert_eq!(
            kept(&filled.current().unwrap(), vec![1, 3, 5, 7]),
            [false, true, false, true]
        );

        // Without summaries, each row's key is looked up in the filter's Bloom filter.
        let (_, dynamic) = scan_with_filter();
        let other = FilterKey { filter: 1, ..key() };
        let filter = filters.filter(&other, 1);
        let mut bloom = crate::runtime_filter::bloom::Bloom::for_keys(2);
        hashes.iter().for_each(|&hash| bloom.insert(hash));
        filters.add(&other, 0, 1, bloom, vec![]);
        ScanFilter::new(filter, Arc::clone(&dynamic), Duration::from_secs(1), 1)
            .settle()
            .await
            .unwrap();
        let filled = dynamic.downcast_ref::<DynamicFilterPhysicalExpr>().unwrap();
        let kept_rows = kept(&filled.current().unwrap(), vec![3, 7]);
        assert_eq!(kept_rows, [true, true]);

        // A filter the join created with its key at index 1, which the scan reads at index 0 and
        // a node above the scan at index 1: each sees the filled filter with its own columns.
        let joined = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Int64, true),
            Field::new("a", DataType::Int64, true),
        ]));
        let created = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("a", 1)) as PhysicalExprRef],
            lit(true),
        ));
        let scanned = reassign_expr_columns(
            Arc::clone(&created) as PhysicalExprRef,
            &Schema::new(vec![Field::new("a", DataType::Int64, true)]),
        )
        .unwrap();
        let keyed = FilterKey { filter: 3, ..key() };
        let filter = filters.filter(&keyed, 1);
        let mut bloom = crate::runtime_filter::bloom::Bloom::for_keys(2);
        hashes.iter().for_each(|&hash| bloom.insert(hash));
        filters.add(&keyed, 0, 1, bloom, vec![]);
        ScanFilter::new(filter, Arc::clone(&scanned), Duration::from_secs(1), 1)
            .settle()
            .await
            .unwrap();
        let in_scan = scanned.downcast_ref::<DynamicFilterPhysicalExpr>().unwrap();
        assert_eq!(kept(&in_scan.current().unwrap(), vec![3, 7]), [true, true]);
        let above = RecordBatch::try_new(
            joined,
            vec![
                Arc::new(Int64Array::from(vec![1, 5])),
                Arc::new(Int64Array::from(vec![3, 7])),
            ],
        )
        .unwrap();
        let kept_above = created.current().unwrap().evaluate(&above).unwrap();
        let kept_above = kept_above.into_array(2).unwrap();
        let kept_above = kept_above.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!(
            kept_above.iter().collect::<Vec<_>>(),
            [Some(true), Some(true)]
        );

        // A filter that does not arrive in time is applied as it arrives: the scan's filter stays
        // pending, testing rows already, and is filled, summaries and all, once it comes.
        let (_, dynamic) = scan_with_filter();
        let late_key = FilterKey { filter: 2, ..key() };
        let late = ScanFilter::new(
            filters.filter(&late_key, 1),
            Arc::clone(&dynamic),
            Duration::from_millis(10),
            1,
        );
        assert!(late.settle().await.unwrap());
        let pending = dynamic.downcast_ref::<DynamicFilterPhysicalExpr>().unwrap();
        assert!(!pending.is_complete());
        assert_eq!(kept(&pending.current().unwrap(), vec![1, 3]), [true, true]);
        let keys: ArrayRef = Arc::new(Int64Array::from(vec![3, 7]));
        let summary = KeySummary::try_new(&[keys], SUMMARY_INTERVALS).unwrap();
        let mut bloom = crate::runtime_filter::bloom::Bloom::for_keys(2);
        hashes.iter().for_each(|&hash| bloom.insert(hash));
        filters.add(&late_key, 0, 1, bloom, vec![summary]);
        late.fill_late().await.unwrap();
        assert!(pending.is_complete());
        assert_eq!(
            kept(&pending.current().unwrap(), vec![1, 3, 5, 7]),
            [false, true, false, true]
        );

        // One without summaries, which the writer applies, is not applied late: the scans read
        // on without it, as its rows' test would only repeat the writer's.
        let (_, dynamic) = scan_with_filter();
        let unsummarized_key = FilterKey { filter: 8, ..key() };
        let unsummarized = ScanFilter::new(
            filters.filter(&unsummarized_key, 1),
            Arc::clone(&dynamic),
            Duration::from_millis(10),
            1,
        )
        .applied_late(false);
        assert!(!unsummarized.settle().await.unwrap());
        let read_on = dynamic.downcast_ref::<DynamicFilterPhysicalExpr>().unwrap();
        assert!(read_on.is_complete());
        assert_eq!(kept(&read_on.current().unwrap(), vec![1, 3]), [true, true]);

        // One that its build abandons while the producer waits completes the scan's filter
        // unfilled, at once.
        let (_, dynamic) = scan_with_filter();
        let given_up_key = FilterKey { filter: 7, ..key() };
        let given_up = filters.filter(&given_up_key, 1);
        filters.abandon(&given_up_key, 1);
        let started = Instant::now();
        let waited = ScanFilter::new(given_up, Arc::clone(&dynamic), Duration::from_secs(60), 1)
            .settle()
            .await
            .unwrap();
        assert!(!waited);
        assert!(started.elapsed() < Duration::from_secs(10));
        let settled = dynamic.downcast_ref::<DynamicFilterPhysicalExpr>().unwrap();
        assert!(settled.is_complete());
        assert_eq!(kept(&settled.current().unwrap(), vec![1]), [true]);

        // A producer that waits for none leaves the scan's filter pending, testing rows already
        // so that the scans do not wait for its first test, and fills it once it arrives.
        let (_, dynamic) = scan_with_filter();
        let arriving_key = FilterKey { filter: 6, ..key() };
        let arriving = ScanFilter::new(
            filters.filter(&arriving_key, 1),
            Arc::clone(&dynamic),
            Duration::ZERO,
            1,
        );
        assert!(arriving.settle().await.unwrap());
        let pending = dynamic.downcast_ref::<DynamicFilterPhysicalExpr>().unwrap();
        assert!(!pending.is_complete());
        let testing = pending.current().unwrap();
        assert!(testing.downcast_ref::<KeySetExpr>().is_some());
        assert_eq!(kept(&testing, vec![1, 3]), [true, true]);
        let filling = tokio::spawn({
            let arriving = arriving.clone();
            async move { arriving.fill_late().await }
        });
        let keys: ArrayRef = Arc::new(Int64Array::from(vec![3, 7]));
        let summary = KeySummary::try_new(&[keys], SUMMARY_INTERVALS).unwrap();
        let mut bloom = crate::runtime_filter::bloom::Bloom::for_keys(2);
        hashes.iter().for_each(|&hash| bloom.insert(hash));
        filters.add(&arriving_key, 0, 1, bloom, vec![summary]);
        filling.await.unwrap().unwrap();
        assert!(pending.is_complete());
        assert_eq!(
            kept(&pending.current().unwrap(), vec![1, 3, 5, 7]),
            [false, true, false, true]
        );

        // One whose scans end before it arrives leaves their filter `true`, which a part arriving
        // after does not change.
        let (_, dynamic) = scan_with_filter();
        let ended_key = FilterKey { filter: 5, ..key() };
        let ended = ScanFilter::new(
            filters.filter(&ended_key, 1),
            Arc::clone(&dynamic),
            Duration::ZERO,
            1,
        );
        assert!(ended.settle().await.unwrap());
        ended.complete_unfilled().unwrap();
        let mut bloom = crate::runtime_filter::bloom::Bloom::for_keys(2);
        hashes.iter().for_each(|&hash| bloom.insert(hash));
        filters.add(&ended_key, 0, 1, bloom, vec![]);
        ended.fill_late().await.unwrap();
        let unfilled = dynamic.downcast_ref::<DynamicFilterPhysicalExpr>().unwrap();
        assert!(unfilled.is_complete());
        assert_eq!(kept(&unfilled.current().unwrap(), vec![1, 3]), [true, true]);

        // One that its build abandons completes the scan's filter unfilled.
        let (_, dynamic) = scan_with_filter();
        let abandoned_key = FilterKey { filter: 4, ..key() };
        let abandoned = ScanFilter::new(
            filters.filter(&abandoned_key, 1),
            Arc::clone(&dynamic),
            Duration::ZERO,
            1,
        );
        assert!(abandoned.settle().await.unwrap());
        filters.abandon(&abandoned_key, 1);
        abandoned.fill_late().await.unwrap();
        let settled = dynamic.downcast_ref::<DynamicFilterPhysicalExpr>().unwrap();
        assert!(settled.is_complete());
        assert_eq!(kept(&settled.current().unwrap(), vec![1]), [true]);
    }

    #[tokio::test]
    async fn a_partitioned_filter_tests_each_row_in_the_part_of_its_partitions_owner() {
        let a = || vec![Arc::new(Column::new("a", 0)) as PhysicalExprRef];
        let partitions = 4;
        let keys = batch(vec![3, 7, 11, 19]);
        let (mut partition_hashes, mut partition_ids, mut hashes) = (vec![], vec![], vec![]);
        hash_partition_ids(
            &a(),
            &keys,
            partitions,
            &mut partition_hashes,
            &mut partition_ids,
        )
        .unwrap();
        key_hashes(&a(), &keys, &mut hashes).unwrap();
        // Each key in the part of its partition's owner, of two; key 11 in the other one's.
        let filters = RuntimeFilterRegistry::default();
        let mut parts = [
            crate::runtime_filter::bloom::Bloom::for_keys(4),
            crate::runtime_filter::bloom::Bloom::for_keys(4),
        ];
        for (row, (&partition, &hash)) in partition_ids.iter().zip(&hashes).enumerate() {
            let owner = partition as usize % 2;
            let owner = if row == 2 { 1 - owner } else { owner };
            parts[owner].insert(hash);
        }
        let key = FilterKey { filter: 7, ..key() };
        let filter = filters.filter(&key, 2);
        let [first, second] = parts;
        filters.add(&key, 0, 2, first, vec![]);
        filters.add(&key, 1, 2, second, vec![]);
        let (_, dynamic) = scan_with_filter();
        ScanFilter::new(
            filter,
            Arc::clone(&dynamic),
            Duration::from_secs(1),
            partitions,
        )
        .settle()
        .await
        .unwrap();
        let filled = dynamic.downcast_ref::<DynamicFilterPhysicalExpr>().unwrap();
        assert_eq!(
            kept(&filled.current().unwrap(), vec![3, 7, 11, 19]),
            [true, true, false, true]
        );
    }

    #[tokio::test]
    async fn a_scan_stops_testing_a_filter_that_keeps_most_rows() {
        // The filter holds keys 0 to 99, every key of the rows checked.
        let filters = RuntimeFilterRegistry::default();
        let key = FilterKey { filter: 9, ..key() };
        let filter = filters.filter(&key, 1);
        let all: Vec<i64> = (0..100).collect();
        let mut hashes = vec![];
        let a = [Arc::new(Column::new("a", 0)) as PhysicalExprRef];
        key_hashes(&a, &batch(all.clone()), &mut hashes).unwrap();
        let mut bloom = crate::runtime_filter::bloom::Bloom::for_keys(100);
        hashes.iter().for_each(|&hash| bloom.insert(hash));
        filters.add(&key, 0, 1, bloom, vec![]);
        let probe = BloomProbe {
            keys: a.to_vec(),
            filter,
            partitions: 1,
            kept: Arc::default(),
        };
        let rows = batch((0..100_000).map(|i| i % 100).collect());
        for _ in 0..(SAMPLE_ROWS as usize).div_ceil(rows.num_rows()) {
            assert!(matches!(
                probe.evaluate(&rows).unwrap(),
                ColumnarValue::Array(_)
            ));
        }
        // Past the sample, it keeps every row without a lookup.
        assert!(matches!(
            probe.evaluate(&batch(vec![1_000])).unwrap(),
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)))
        ));
    }
}
