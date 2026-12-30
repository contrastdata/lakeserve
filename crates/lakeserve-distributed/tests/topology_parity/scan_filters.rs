//! A scan of an embedding server that finds rows by key takes the filter of a join above it, in
//! one process and across an exchange alike.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{AsArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, Result, Statistics, plan_err};
use datafusion::config::ConfigOptions;
use datafusion::datasource::TableType;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, col};
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, InListExpr};
use datafusion::physical_expr::{
    EquivalenceProperties, KeyGroupedPartitioning, Partitioning, PhysicalExpr, PhysicalExprRef,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream, common,
    displayable,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_distributed::{
    DistributedScan, ExecutionCodec, ExecutionCodecs, ExecutionPlacement, ScanUnit,
};
use lakeserve_execution::options::default_session_options;

use super::common::start_cluster_with_codecs;

const NAME: &str = "KeyedScan";
const UNITS: usize = 8;
/// The keys of a unit, one row each.
const KEYS: usize = 50;

/// What the scans of a process read.
#[derive(Debug, Default)]
struct Reads {
    keys: AtomicUsize,
    /// Whether each scan got its keys as a list.
    listed: Mutex<Vec<bool>>,
}

/// A table of `id` and `n`, whose units each look the keys they hold up before reading them. One
/// of `few` holds every hundredth key only, and names its columns `d_id` and `m`.
#[derive(Debug, Clone)]
struct Keyed {
    few: bool,
    /// Whether it says that a unit holds the same ids in every such scan.
    grouped: bool,
    assigned: Vec<usize>,
    units: Vec<ScanUnit>,
    predicates: Vec<PhysicalExprRef>,
    properties: Arc<PlanProperties>,
    reads: Arc<Reads>,
}

/// An id too long for a summary of the keys to hold whole.
fn id(key: usize) -> String {
    format!("{:08}-a-long-shared-middle-{key:08}", key * 7919 % 100_003)
}

impl Keyed {
    fn new(few: bool, grouped: bool, assigned: Vec<usize>, reads: &Arc<Reads>) -> Self {
        let (id, n) = if few { ("d_id", "m") } else { ("id", "n") };
        let schema = Schema::new(vec![
            Field::new(id, DataType::Utf8, false),
            Field::new(n, DataType::Int64, false),
        ]);
        let unit = |unit: &usize| ScanUnit {
            locality: format!("unit-{unit}"),
            bytes: 1 << 20,
            rows: Some(if few { 1 } else { KEYS as u64 }),
        };
        let units = assigned.iter().map(unit).collect::<Vec<_>>();
        let key = Arc::new(Column::new(id, 0)) as PhysicalExprRef;
        let groups = KeyGroupedPartitioning::try_new(vec![key], vec!["unit".into()], units.len());
        let partitioning = match grouped {
            true => Partitioning::KeyGrouped(groups.unwrap()),
            false => Partitioning::UnknownPartitioning(units.len()),
        };
        let properties = PlanProperties::new(
            EquivalenceProperties::new(Arc::new(schema)),
            partitioning,
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self {
            few,
            grouped,
            assigned,
            units,
            predicates: vec![],
            properties: Arc::new(properties),
            reads: Arc::clone(reads),
        }
    }

    fn read(&self, unit: usize) -> Result<RecordBatch> {
        let keys = (unit * KEYS..(unit + 1) * KEYS).filter(|key| !self.few || key % 100 == 3);
        let ids = StringArray::from_iter_values(keys.clone().map(id));
        // The number of one of the few keys matches no row.
        let n = keys.map(|key| key as i64 % 10 + i64::from(self.few && key > 300));
        let n = Int64Array::from_iter_values(n);
        let mut batch = RecordBatch::try_new(
            ExecutionPlan::schema(self),
            vec![Arc::new(ids), Arc::new(n)],
        )?;
        for predicate in &self.predicates {
            let now = match predicate.downcast_ref::<DynamicFilterPhysicalExpr>() {
                Some(dynamic) => dynamic.current()?,
                None => Arc::clone(predicate),
            };
            let listed = now.exists(|expr| Ok(expr.is::<InListExpr>()))?;
            self.reads.listed.lock().unwrap().push(listed);
            let kept = now.evaluate(&batch)?.into_array(batch.num_rows())?;
            batch = datafusion::arrow::compute::filter_record_batch(&batch, kept.as_boolean())?;
        }
        if !self.few {
            self.reads
                .keys
                .fetch_add(batch.num_rows(), Ordering::SeqCst);
        }
        Ok(batch)
    }
}

impl DistributedScan for Keyed {
    fn units(&self) -> &[ScanUnit] {
        &self.units
    }

    fn with_units(&self, indices: &[usize]) -> Result<Arc<dyn ExecutionPlan>> {
        let assigned = indices.iter().map(|&i| self.assigned[i]).collect();
        Self::new(self.few, self.grouped, assigned, &self.reads)
            .with_predicates(self.predicates.clone())
    }

    fn predicates(&self) -> Option<&[PhysicalExprRef]> {
        Some(&self.predicates)
    }

    fn with_predicates(&self, predicates: Vec<PhysicalExprRef>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            predicates,
            ..self.clone()
        }))
    }
}

impl DisplayAs for Keyed {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{NAME}: predicates={}", self.predicates.len())
    }
}

impl ExecutionPlan for Keyed {
    fn name(&self) -> &'static str {
        NAME
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        for predicate in &self.predicates {
            f(predicate)?;
        }
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn handle_child_pushdown_result(
        &self,
        _: FilterPushdownPhase,
        pushed: ChildPushdownResult,
        _: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let filters = pushed.parent_filters.iter().map(|parent| &parent.filter);
        let dynamic = filters.filter(|filter| filter.is::<DynamicFilterPhysicalExpr>());
        let predicates = self.predicates.iter().chain(dynamic).cloned().collect();
        // The join still tests every row.
        let kept = vec![PushedDown::No; pushed.parent_filters.len()];
        let scan = self.with_predicates(predicates)?;
        Ok(FilterPushdownPropagation::with_parent_pushdown_result(kept).with_updated_node(scan))
    }

    /// Joins build on the smaller side, and producers wait for the filter of a small build.
    fn statistics_from_inputs(
        &self,
        _: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let units = args.partition().map_or(self.units.len(), |_| 1) as u64;
        let mut statistics = Statistics::new_unknown(&ExecutionPlan::schema(self));
        statistics.num_rows =
            Precision::Inexact((units * self.units[0].rows.unwrap_or_default()) as usize);
        Ok(Arc::new(statistics))
    }

    fn execute(&self, partition: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (scan, unit) = (self.clone(), self.assigned[partition]);
        let read = futures::stream::once(async move { scan.read(unit) });
        let stream = RecordBatchStreamAdapter::new(ExecutionPlan::schema(self), read);
        Ok(Box::pin(stream))
    }
}

#[async_trait::async_trait]
impl TableProvider for Keyed {
    fn schema(&self) -> SchemaRef {
        ExecutionPlan::schema(self)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&[usize]>,
        _: &[Expr],
        _: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match projection.is_none_or(|columns| columns == [0, 1]) {
            true => Ok(Arc::new(self.clone())),
            false => plan_err!("the test reads both columns"),
        }
    }
}

#[derive(Debug)]
struct Codec(Arc<Reads>);

impl ExecutionCodec for Codec {
    fn name(&self) -> &'static str {
        NAME
    }

    fn version(&self) -> u32 {
        1
    }

    fn placement<'a>(&self, plan: &'a dyn ExecutionPlan) -> Option<ExecutionPlacement<'a>> {
        Some(ExecutionPlacement::Scan(plan.downcast_ref::<Keyed>()?))
    }

    fn encode(&self, plan: &dyn ExecutionPlan) -> Result<Vec<u8>> {
        let scan = plan.downcast_ref::<Keyed>().unwrap();
        let units = scan.assigned.iter().map(|&unit| unit as u8);
        let flags = [scan.few, scan.grouped].map(u8::from);
        Ok(flags.into_iter().chain(units).collect())
    }

    fn decode(
        &self,
        bytes: &[u8],
        _: &[Arc<dyn ExecutionPlan>],
        _: &TaskContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let assigned = bytes[2..].iter().map(|&unit| usize::from(unit)).collect();
        let (few, grouped) = (bytes[0] == 1, bytes[1] == 1);
        Ok(Arc::new(Keyed::new(few, grouped, assigned, &self.0)))
    }
}

fn codecs(reads: &Arc<Reads>) -> Arc<ExecutionCodecs> {
    let codec = Arc::new(Codec(Arc::clone(reads))) as Arc<dyn ExecutionCodec>;
    Arc::new(ExecutionCodecs::try_new([codec]).unwrap())
}

/// A session whose joins exchange both sides.
fn session(settings: &[(&str, &str)]) -> SessionContext {
    let mut options = default_session_options();
    let fixed = [
        ("lakeserve.distributed.single_worker_threshold", "0"),
        ("lakeserve.distributed.costed_join_distribution", "false"),
        ("lakeserve.distributed.adaptive_join_distribution", "false"),
        (
            "lakeserve.distributed.runtime_filter_scan_partitioned_wait_ms",
            "10000",
        ),
        (
            "datafusion.optimizer.hash_join_single_partition_threshold",
            "0",
        ),
        (
            "datafusion.optimizer.hash_join_single_partition_threshold_rows",
            "0",
        ),
        ("datafusion.execution.target_partitions", "4"),
    ];
    for (option, value) in fixed.iter().chain(settings) {
        options.set(option, value).unwrap();
    }
    SessionContext::new_with_config(SessionConfig::from(options))
}

/// The rows of a scan of every key that match one of a few by the first `keys` columns.
async fn rows(
    runner: &dyn JobRunner,
    ctx: &SessionContext,
    local: &Arc<Reads>,
    keys: usize,
    grouped: bool,
) -> String {
    let scan = |few| {
        let scan = Keyed::new(few, grouped, (0..UNITS).collect(), local);
        ctx.read_table(Arc::new(scan)).unwrap()
    };
    let (d, f) = (scan(true), scan(false));
    let plan = d
        .join(
            f,
            JoinType::Inner,
            &["d_id", "m"][..keys],
            &["id", "n"][..keys],
            None,
        )
        .unwrap()
        .select(vec![col("id"), col("n"), col("m")])
        .unwrap();
    let plan = plan.create_physical_plan().await.unwrap();
    let shown = displayable(plan.as_ref()).indent(false).to_string();
    // The join of scans with the same groups runs where it reads them.
    assert_eq!(shown.contains("RepartitionExec"), !grouped, "{shown}");
    let stream = runner.execute(ctx, plan).await.unwrap();
    let batches = common::collect(stream).await.unwrap();
    // Without an order that the join must keep, its outputs may help each other.
    let shown = pretty_format_batches(&batches).unwrap().to_string();
    let mut rows = shown.lines().collect::<Vec<_>>();
    rows.sort_unstable();
    rows.join("\n")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_narrows_a_scan_by_key_on_other_workers() {
    let local = Arc::new(Reads::default());
    let remote = [0; 2].map(|_| Arc::new(Reads::default()));
    let workers = remote.iter().map(codecs).collect();
    let (clustered, _cluster) = start_cluster_with_codecs(codecs(&local), workers).await;
    let (alone, _) = start_cluster_with_codecs(codecs(&local), vec![]).await;
    let unlisted = (
        "datafusion.optimizer.hash_join_inlist_pushdown_max_distinct_values",
        "0",
    );
    let not_pushed = (
        "datafusion.optimizer.enable_join_dynamic_filter_pushdown",
        "false",
    );
    let off = ("lakeserve.distributed.enable_runtime_filters", "false");
    for (columns, keys, settings, listed, grouped) in [
        (1, 4, &[][..], true, false),
        (2, 3, &[], true, false),
        // The coordinator places the filter where no dynamic filter reached the scan.
        (2, 3, &[not_pushed], true, false),
        // Past the most keys a list may hold, the scan tests the keys it looks up.
        (1, 4, &[unlisted], false, false),
        (1, UNITS * KEYS, &[off], false, false),
        // No exchange carries the filter of a join in the stage of its scans.
        (1, 4, &[], true, true),
    ] {
        let ctx = session(settings);
        let expected = rows(alone.as_ref(), &ctx, &local, columns, grouped).await;
        local.keys.store(0, Ordering::SeqCst);
        assert_eq!(
            rows(clustered.as_ref(), &ctx, &local, columns, grouped).await,
            expected
        );
        let read = remote.each_ref().map(|r| r.keys.swap(0, Ordering::SeqCst));
        let lists = remote
            .each_ref()
            .map(|r| std::mem::take(&mut *r.listed.lock().unwrap()));
        assert_eq!(local.keys.load(Ordering::SeqCst), 0, "the workers scan");
        let total: usize = read.iter().sum();
        // A Bloom filter may keep a few other keys.
        let most = if listed { keys } else { keys + UNITS };
        assert!(
            (keys..=most).contains(&total),
            "{total} keys read of {keys} by {columns}"
        );
        if listed {
            let lists = lists.concat();
            // A join by group does not read a unit that its small side has no key for.
            let scans = if grouped { keys } else { UNITS };
            assert_eq!(lists, vec![true; scans], "by {columns}");
        }
    }
}
