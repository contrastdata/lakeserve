#![expect(clippy::expect_used)]

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::stats::Precision;
use datafusion::common::{JoinType, NullEquality, Result, Statistics};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::object_store::ObjectStoreExt;
use datafusion::object_store::memory::InMemory;
use datafusion::object_store::path::Path;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::collect;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::prelude::{SessionConfig, SessionContext};
use lakeserve_common_datafusion::scan::ScanTable;
use lakeserve_common_datafusion::session::topology::Role;

use super::shape::tests::plan;
use super::{Plan, ScreenedScan, Source, match_shape, prune, strings};

#[derive(Clone, Copy)]
enum Fixture {
    Mixed,
    RankedTiebreak,
    OversizedKey,
    TiedDistinctCounts,
}

fn fixture(case: Fixture) -> Result<RecordBatch> {
    let mut items = Vec::new();
    let mut ids = Vec::new();
    let mut groups = Vec::new();
    let mut add = |part: Option<&str>, item: Option<&str>, id: Option<i64>| {
        groups.push(part.map(str::to_owned));
        items.push(item.map(str::to_owned));
        ids.push(id);
    };
    for n in 0..160 {
        let tail = format!("tail{n:03}");
        // A strict gap in one partition and a tie across the shortlist cutoff in the other.
        add(Some("wins"), Some(&tail), Some(n));
        add(Some("ties"), Some(&tail), Some(n));
    }
    if matches!(case, Fixture::RankedTiebreak) {
        for n in 0..9000 {
            add(Some("wins"), Some(&format!("uncommon-{n}")), Some(n));
        }
    }
    // The distinct count ties for these items, but tail005 has an extra occurrence.
    add(Some("ties"), Some("tail005"), Some(5));
    for (item, count) in [
        (Some("red"), 30),
        (Some("green"), 20),
        (Some("blue"), 9),
        (None, 10),
    ] {
        for n in 0..count {
            add(Some("wins"), item, Some(n));
            add(Some("wins"), item, Some(n));
            add(Some("wins"), item, None);
        }
    }
    add(Some("small"), Some("all-null"), None);
    add(Some("outside"), Some("filtered-by-semi"), Some(8));
    add(None, Some("null-country"), Some(9));
    if matches!(case, Fixture::TiedDistinctCounts) {
        for (id, title) in (0..).zip(["tail000", "tail001", "tail002"]) {
            for _ in 0..30 {
                add(Some("ties"), Some(title), Some(id));
            }
        }
    }
    if matches!(case, Fixture::OversizedKey) {
        add(Some(&"x".repeat(1025)), Some("uncacheable"), Some(1));
    }
    let schema = Schema::new(vec![
        Field::new("item", DataType::Utf8, true),
        Field::new("id", DataType::Int64, true),
        Field::new("part", DataType::Utf8, true),
    ]);
    Ok(RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(StringArray::from(items)),
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(groups)),
        ],
    )?)
}

async fn probe(ctx: &SessionContext, case: Fixture) -> Result<Plan> {
    probe_with_source(ctx, case, |source, _| source).await
}

async fn probe_with_source(
    ctx: &SessionContext,
    case: Fixture,
    configure: impl FnOnce(ParquetSource, Arc<InMemory>) -> ParquetSource,
) -> Result<Plan> {
    let batch = fixture(case)?;
    let store = Arc::new(InMemory::new());
    let snapshot = match case {
        Fixture::Mixed => 1,
        Fixture::RankedTiebreak => 4,
        Fixture::OversizedKey => 2,
        Fixture::TiedDistinctCounts => 3,
    };
    let url = ObjectStoreUrl::parse(format!("memory://ranked-distinct-{snapshot}"))?;
    ctx.runtime_env()
        .register_object_store(url.as_ref(), Arc::clone(&store) as _);
    let mut groups = Vec::new();
    let half = batch.num_rows() / 2;
    for (i, batch) in [
        batch.slice(0, half),
        batch.slice(half, batch.num_rows() - half),
    ]
    .into_iter()
    .enumerate()
    {
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None)?;
        writer.write(&batch)?;
        writer.close()?;
        let path = format!("data-{i}.parquet");
        let mut file = PartitionedFile::new(path.clone(), bytes.len() as u64);
        store.put(&Path::from(path), bytes.into()).await?;
        // Only the size estimates select the optimization. The reader still uses the real file
        // length.
        let mut stats = Statistics::new_unknown(&batch.schema());
        for col in &mut stats.column_statistics {
            col.byte_size = Precision::Inexact(128 << 20);
        }
        file = file.with_statistics(Arc::new(stats));
        file.extensions.insert(ScanTable {
            table: "test".into(),
            snapshot,
            rows: Some(200_000_000),
        });
        groups.push(vec![file].into());
    }
    let source = configure(ParquetSource::new(batch.schema()), store);
    let config = FileScanConfigBuilder::new(url, Arc::new(source))
        .with_file_groups(groups)
        .build();
    Ok(DataSourceExec::from_data_source(config))
}

fn semi(probe: Plan) -> Result<Plan> {
    let keys: ArrayRef = Arc::new(StringArray::from(vec![
        Some("wins"),
        Some("ties"),
        Some("small"),
        Some("wins"),
        Some("missing"),
        None,
    ]));
    let build_batch = RecordBatch::try_from_iter([("selected", keys)])?;
    let build =
        MemorySourceConfig::try_new_exec(&[vec![build_batch.clone()]], build_batch.schema(), None)?;
    Ok(Arc::new(HashJoinExec::try_new(
        build,
        probe,
        vec![(
            Arc::new(Column::new("selected", 0)),
            Arc::new(Column::new("part", 2)),
        )],
        None,
        &JoinType::RightSemi,
        None,
        PartitionMode::CollectLeft,
        NullEquality::NullEqualsNothing,
        false,
    )?))
}

type Output = (Option<String>, Option<String>, i64, u64);

async fn result(plan: Plan, ctx: Arc<TaskContext>) -> Result<Vec<Output>> {
    rows(collect(plan, ctx).await?)
}

fn rows(batches: Vec<RecordBatch>) -> Result<Vec<Output>> {
    let mut rows = Vec::new();
    for batch in batches {
        let groups = strings(batch.column(0))?;
        let items = strings(batch.column(1))?;
        let counts = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count array");
        let ranks = batch
            .column(3)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("row number array");
        for (index, (part, item)) in groups.zip(items).enumerate() {
            rows.push((
                part.map(str::to_owned),
                item.map(str::to_owned),
                counts.value(index),
                ranks.value(index),
            ));
        }
    }
    rows.sort();
    Ok(rows)
}

fn stealing_session() -> SessionContext {
    let mut config = SessionConfig::new();
    config
        .options_mut()
        .execution
        .enable_file_stream_work_stealing = true;
    SessionContext::new_with_config(config)
}

#[tokio::test]
async fn only_certified_groups_drop_rows_with_the_original_rank_and_semijoin() -> Result<()> {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    let ctx = stealing_session();
    let probe = probe(&ctx, Fixture::Mixed).await?;
    for joined in [false, true] {
        let input = || {
            let scan = Arc::clone(&probe).reset_state()?;
            if joined { semi(scan) } else { Ok(scan) }
        };
        let expected = result(plan(input()?, true, 3)?, ctx.task_ctx()).await?;
        let original = plan(input()?, true, 3)?;
        let shape = match_shape(&original).expect("grouped distinct plan");
        let optimized = prune(original)?;
        let mut cell = None;
        optimized.apply(|node| {
            if let Some(screen) = node.downcast_ref::<ScreenedScan>()
                && let Source::Prepare(_, state) = &screen.source
            {
                cell = Some(Arc::clone(state));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let actual = result(optimized, ctx.task_ctx()).await?;
        assert_eq!(actual, expected);
        assert!(actual.contains(&(Some("wins".into()), None, 10, 3)));
        assert!(actual.contains(&(Some("small".into()), Some("all-null".into()), 0, 1)));
        assert_eq!(
            actual.iter().any(|(group, _, _, _)| group.is_none()),
            !joined
        );
        assert_eq!(
            actual
                .iter()
                .any(|(group, _, _, _)| group.as_deref() == Some("outside")),
            !joined
        );
        let state = cell.expect("optimized scan");
        let allowed = state
            .get()
            .expect("completed preparation")
            .as_ref()
            .expect("certified country");
        assert!(allowed.cached.certified > 0);
        if joined {
            assert_eq!(build_rows(&shape.partial_input), 0);
            assert_eq!(build_rows(&allowed.output), 6);
        }
    }
    Ok(())
}

#[tokio::test]
async fn abandoned_prepass_preserves_all_work_stealing_files() -> Result<()> {
    let ctx = stealing_session();
    let scan = probe(&ctx, Fixture::OversizedKey).await?;
    let make_plan = || plan(Arc::clone(&scan).reset_state()?, true, 3);
    let expected = result(make_plan()?, ctx.task_ctx()).await?;
    assert!(
        expected
            .iter()
            .any(|(group, _, _, _)| group.as_ref().is_some_and(|s| s.len() == 1025))
    );
    let original = make_plan()?;
    let shape = match_shape(&original).expect("runtime fallback, after matching the plan");
    assert!(
        super::sketch::prepare(&shape, ctx.task_ctx())
            .await?
            .is_none()
    );
    assert_eq!(result(prune(original)?, ctx.task_ctx()).await?, expected);
    Ok(())
}

fn build_rows(plan: &Plan) -> usize {
    plan.metrics()
        .and_then(|metrics| metrics.sum_by_name("build_input_rows"))
        .map_or(0, |metric| metric.as_usize())
}

#[tokio::test]
async fn inconclusive_exact_counts_run_the_original_semijoin_once() -> Result<()> {
    let ctx = stealing_session();
    let scan = probe(&ctx, Fixture::TiedDistinctCounts).await?;
    let make = || plan(semi(Arc::clone(&scan).reset_state()?)?, true, 3);
    let expected = result(make()?, ctx.task_ctx()).await?;
    let original = make()?;
    let shape = match_shape(&original).expect("grouped distinct plan");
    assert!(
        super::sketch::prepare(&shape, ctx.task_ctx())
            .await?
            .is_none()
    );
    assert_eq!(build_rows(&shape.partial_input), 0);
    let actual = result(prune(original)?, ctx.task_ctx()).await?;
    assert_eq!(actual, expected);
    assert_eq!(build_rows(&shape.partial_input), 6);
    Ok(())
}

#[tokio::test]
async fn local_planning_preserves_the_preparation_and_its_spill_policy() -> Result<()> {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use lakeserve_execution::options::default_session_options;

    let ctx = SessionContext::new_with_config(
        SessionConfig::from(default_session_options()).with_target_partitions(4),
    );
    let scan = probe(&ctx, Fixture::Mixed).await?;
    let make = || plan(semi(Arc::clone(&scan).reset_state()?)?, true, 3);
    let expected = result(make()?, ctx.task_ctx()).await?;
    let planned = super::super::local::prepare_here(&ctx, make()?, Role::Local, 4).await?;
    let mut state = None;
    planned.apply(|node| {
        if let Some(screen) = node.downcast_ref::<ScreenedScan>()
            && let Source::Prepare(shape, cell) = &screen.source
        {
            let join = shape
                .partial_input
                .downcast_ref::<HashJoinExec>()
                .expect("membership join");
            state = Some((Arc::clone(cell), join.spill_level()));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let (state, spill) = state.expect("local ranked distinct aggregate");
    assert_eq!(
        result(Arc::clone(&planned), ctx.task_ctx()).await?,
        expected
    );
    let prepared = state.get().expect("executed").as_ref().expect("certified");
    assert!(prepared.cached.certified > 0);
    let mut membership = false;
    prepared.output.apply(|node| {
        if let Some(join) = node.downcast_ref::<HashJoinExec>() {
            assert_eq!(join.spill_level(), spill);
            membership = true;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert!(membership);
    let planned = super::super::local::prepare_here(&ctx, make()?, Role::Local, 4).await?;
    let runner = lakeserve_execution::job_runner::LocalJobRunner::new("ranked".into());
    let (ran, stream) = runner.execute_as_run(&ctx, planned, None, None)?;
    use futures::TryStreamExt;
    assert_eq!(rows(stream.try_collect().await?)?, expected);
    let mut certified = 0;
    ran.apply(|node| {
        certified += node
            .metrics()
            .and_then(|m| m.sum_by_name("certified_groups"))
            .map_or(0, |m| m.as_usize());
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert!(certified > 0);
    Ok(())
}

#[tokio::test]
async fn a_replaced_aggregate_prepares_only_its_new_input() -> Result<()> {
    use datafusion::common::tree_node::TreeNode;
    use datafusion::physical_plan::empty::EmptyExec;

    let ctx = stealing_session();
    let old = probe(&ctx, Fixture::Mixed).await?;
    let ranked = prune(plan(semi(old)?, true, 3)?)?;
    let mut found = None;
    ranked.apply(|node| {
        if node.downcast_ref::<ScreenedScan>().is_some() {
            found = Some(Arc::clone(node));
            return Ok(datafusion::common::tree_node::TreeNodeRecursion::Stop);
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    })?;
    let screen = found.expect("prepared aggregate");
    let new = probe(&ctx, Fixture::TiedDistinctCounts).await?;
    let make = || plan(semi(Arc::clone(&new).reset_state()?)?, true, 3);
    let expected = result(make()?, ctx.task_ctx()).await?;
    let shape = match_shape(&make()?).expect("replacement aggregate");
    let options = super::ReplaceChildrenOptions::new(super::ChildrenPropertiesMode::Recompute);
    let replacement = Arc::clone(&screen).replace_children(vec![shape.final_aggregate], options)?;
    let actual = result(
        super::substitute(ranked, &screen, &replacement)?,
        ctx.task_ctx(),
    )
    .await?;
    assert_eq!(actual, expected);
    let unsupported: Plan = Arc::new(EmptyExec::new(screen.schema()));
    let fallback = screen.replace_children(vec![Arc::clone(&unsupported)], options)?;
    assert!(Arc::ptr_eq(&fallback, &unsupported));
    Ok(())
}

#[tokio::test]
async fn ranks_by_exact_users_then_hits_then_item() -> Result<()> {
    use datafusion::common::utils::expr::COUNT_STAR_EXPANSION;
    use datafusion::physical_expr::expressions::lit;

    use super::shape::tests::plan_with_tiebreak;

    let mut opts = lakeserve_execution::options::default_session_options();
    opts.execution.enable_file_stream_work_stealing = true;
    let ctx = SessionContext::new_with_config(SessionConfig::from(opts).with_target_partitions(4));
    let scan = probe(&ctx, Fixture::RankedTiebreak).await?;
    let make = || {
        plan_with_tiebreak(
            semi(Arc::clone(&scan).reset_state()?)?,
            true,
            3,
            Some(lit(COUNT_STAR_EXPANSION)),
        )
    };
    let query = make()?;
    assert_eq!(
        match_shape(&query)
            .expect("count-distinct ranked before hits")
            .final_distinct,
        3
    );
    let collect_rows = |batches: Vec<RecordBatch>| {
        let mut rows = Vec::new();
        for batch in batches {
            let groups = strings(batch.column(0))?;
            let items = strings(batch.column(1))?;
            let users = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("users");
            let hits = batch
                .column(3)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("hits");
            let ranks = batch
                .column(4)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("rank");
            for (i, (g, t)) in groups.zip(items).enumerate() {
                rows.push((
                    g.map(str::to_owned),
                    ranks.value(i),
                    t.map(str::to_owned),
                    users.value(i),
                    hits.value(i),
                ));
            }
        }
        rows.sort();
        Ok::<_, datafusion::common::DataFusionError>(rows)
    };
    let expected = collect_rows(collect(query, ctx.task_ctx()).await?)?;
    let planned = super::super::local::prepare_here(&ctx, make()?, Role::Local, 4).await?;
    let runner = lakeserve_execution::job_runner::LocalJobRunner::new("ranked".into());
    let (ran, stream) = runner.execute_as_run(&ctx, planned, None, None)?;
    use futures::TryStreamExt;
    let actual = collect_rows(stream.try_collect().await?)?;
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    let mut certified = 0;
    ran.apply(|node| {
        certified += node
            .metrics()
            .and_then(|m| m.sum_by_name("certified_groups"))
            .map_or(0, |m| m.as_usize());
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert!(certified > 0);
    assert_eq!(actual, expected);
    assert!(actual.contains(&(Some("ties".into()), 1, Some("tail005".into()), 1, 2)));
    assert!(actual.contains(&(Some("ties".into()), 2, Some("tail000".into()), 1, 1)));
    assert!(actual.contains(&(Some("wins".into()), 1, Some("red".into()), 30, 90)));
    Ok(())
}

#[tokio::test]
async fn both_ranked_distinct_passes_open_parquet_in_the_query_scope() -> Result<()> {
    use std::process::Command;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::common::runtime::set_join_set_tracer;
    use datafusion::datasource::physical_plan::parquet::{
        DefaultParquetFileReaderFactory, ParquetFileReaderFactory,
    };
    use datafusion::parquet::arrow::async_reader::AsyncFileReader;
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use lakeserve_execution::memory_pool::MemoryJoinSetTracer;
    use lakeserve_memory::{QueryMemory, Tracked, works_for};
    use lakeserve_telemetry::DefaultJoinSetTracer;

    // DataFusion installs one tracer per process. Other tests must retain their own tracer.
    const CHILD: &str = "LAKESERVE_TEST_RANKED_DISTINCT_SCOPE_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let thread = std::thread::current();
        let output = Command::new(std::env::current_exe()?)
            .arg("--exact")
            .arg(thread.name().expect("libtest names the test thread"))
            .env(CHILD, "1")
            .output()?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return Ok(());
    }
    static TRACER: MemoryJoinSetTracer = MemoryJoinSetTracer::new(&DefaultJoinSetTracer);
    set_join_set_tracer(&TRACER).expect("isolated test process");

    #[derive(Debug)]
    struct ScopedReader {
        query: Arc<QueryMemory>,
        opens: Arc<AtomicUsize>,
        inner: DefaultParquetFileReaderFactory,
    }

    impl ParquetFileReaderFactory for ScopedReader {
        fn create_reader(
            &self,
            partition: usize,
            file: PartitionedFile,
            hint: Option<usize>,
            metrics: &ExecutionPlanMetricsSet,
        ) -> Result<Box<dyn AsyncFileReader + Send>> {
            assert!(
                works_for(&self.query),
                "Parquet reader lost its query scope"
            );
            self.opens.fetch_add(1, Ordering::Relaxed);
            self.inner.create_reader(partition, file, hint, metrics)
        }
    }

    let ctx = stealing_session();
    let query = QueryMemory::new();
    let opens = Arc::new(AtomicUsize::new(0));
    let scan = probe_with_source(&ctx, Fixture::Mixed, |source, store| {
        source.with_parquet_file_reader_factory(Arc::new(ScopedReader {
            query: Arc::clone(&query),
            opens: Arc::clone(&opens),
            inner: DefaultParquetFileReaderFactory::new(store),
        }))
    })
    .await?;
    let original = plan(scan, true, 3)?;
    let shape = match_shape(&original).expect("grouped distinct plan");
    let cached = Tracked::new(super::sketch::prepare(&shape, ctx.task_ctx()), query)
        .await?
        .expect("certified fixture");
    assert!(cached.certified > 0);
    assert_eq!(opens.load(Ordering::Relaxed), 4, "two files on both passes");
    Ok(())
}
