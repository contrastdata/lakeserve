//! A multi-bound aggregate must not disable pruning in an independent scan.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int32Array, RecordBatch};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_plan::{collect, displayable};
use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, rows_of};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_single_bound_survives_a_sibling_with_multiple_nullable_bounds() -> Result<()> {
    let tables = Tables::new()?;
    let root = tables.dir.path();
    // An early partition can establish both bounds for a while b has none.
    // Both extrema of b then come from rows strictly inside the bounds for a.
    for (i, b) in [Some([None, None]), None, Some([Some(5), Some(7)])]
        .into_iter()
        .enumerate()
    {
        let a = if i == 0 { [1, 8] } else { [2, 3] };
        let mut columns = vec![("a", Arc::new(Int32Array::from_iter_values(a)) as ArrayRef)];
        if let Some(b) = b {
            columns.push(("b", Arc::new(Int32Array::from_iter(b))));
        }
        let batch = RecordBatch::try_from_iter(columns)?;
        let file = std::fs::File::create(root.join(format!("{i}.parquet")))?;
        let mut writer = ArrowWriter::try_new(file, batch.schema(), None)?;
        writer.write(&batch)?;
        writer.close()?;
    }

    // A residual filter prevents answering the aggregates from file statistics.
    let sql = format!(
        "SELECT min(a), max(a), min(b), max(b) FROM parquet.`{}` WHERE a % 10 > 0",
        root.display()
    );
    let frame = tables.dataframe(&sql, PlanConfig::default()).await?;
    let plan = frame.create_physical_plan().await?;
    let text = displayable(plan.as_ref()).indent(false).to_string();
    assert!(!text.contains("DynamicFilter"), "{text}");
    let batches = collect(plan, tables.session.task_ctx()).await?;
    assert_eq!(rows_of(&batches)?, ["1|8|5|7"]);
    let sql = format!(
        "SELECT min(a) AS x FROM parquet.`{0}` WHERE a % 3 > 0 \
         UNION ALL \
         SELECT min(a)+max(a)+min(b)+max(b) AS x FROM parquet.`{0}` WHERE a % 10 > 0",
        root.display()
    );
    let frame = tables.dataframe(&sql, PlanConfig::default()).await?;
    let plan = frame.create_physical_plan().await?;
    let text = displayable(plan.as_ref()).indent(false).to_string();
    let scans = text
        .lines()
        .filter(|line| line.contains("DataSourceExec"))
        .collect::<Vec<_>>();
    assert_eq!(scans.len(), 2, "{text}");
    assert!(scans[0].contains("DynamicFilter"), "{text}");
    assert!(!scans[1].contains("DynamicFilter"), "{text}");
    let batches = collect(plan, tables.session.task_ctx()).await?;
    let mut rows = rows_of(&batches)?;
    rows.sort();
    assert_eq!(rows, ["1", "21"]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn estimated_extrema_never_replace_qualifying_values() -> Result<()> {
    use datafusion::execution::cache::cache_manager::CacheManagerConfig;
    use datafusion::execution::cache::condition_cache::ConditionCache;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::execution::session_state::SessionStateBuilder;
    use datafusion::parquet::file::properties::WriterProperties;
    use datafusion::prelude::SessionContext;

    let mut tables = Tables::new()?;
    let cache = Arc::new(ConditionCache::new(1 << 20));
    let runtime = RuntimeEnvBuilder::default()
        .with_cache_manager(CacheManagerConfig::default().with_condition_cache(Some(cache)))
        .build()?;
    tables.session = SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(tables.session.state())
            .with_runtime_env(Arc::new(runtime))
            .build(),
    );
    {
        let state = tables.session.state_ref();
        let mut state = state.write();
        let options = state.config_mut().options_mut();
        options.execution.target_partitions = 2;
        options.execution.parquet.adaptive_row_filters = true;
        options.set("datafusion.execution.batch_size", "256")?;
    }

    // The files at both extremes qualify by statistics, but no row in either matches.
    // The first file has matches. Both misleading bounds occur early in the queue.
    let root = tables.dir.path();
    for (i, part) in [1, 0, 15].into_iter().chain(2..15).enumerate() {
        let start = part * 2048;
        let values = Int32Array::from_iter_values(start..start + 2048);
        // On both outer files the predicate falls between the minimum and
        // maximum of j even though the value 1 never occurs.
        let tags = Int32Array::from_iter_values((0..2048).map(|row| {
            if part != 0 && part != 15 && matches!(row % 4, 0 | 3) {
                1
            } else {
                4 * (row % 2)
            }
        }));
        let batch = RecordBatch::try_from_iter([
            ("k", Arc::new(values) as ArrayRef),
            ("j", Arc::new(tags) as ArrayRef),
        ])?;
        let file = std::fs::File::create(root.join(format!("{i:02}.parquet")))?;
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .build();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props))?;
        writer.write(&batch)?;
        writer.close()?;
    }
    // Only a reader observation can enable the point predicate. Even
    // then, a projection cast or a compound filter should keep it off.
    for (expr, predicate, pushed, answer) in [
        ("max(k)", "j = 1", false, "30719|2048"),
        ("max(k)", "j = 1", true, "30719|2048"),
        ("max(CAST(k AS SMALLINT))", "j = 1", false, "30719|2048"),
        ("max(k)", "j % 2 = 1", false, "30719|2048"),
        ("max(k)", "j = 1 AND k > 0", false, "30719|2048"),
        (
            "max(k)",
            "k % 32768 BETWEEN 2048 AND 30719",
            false,
            "30719|2048",
        ),
        // No row has j=3, including in the first file. A repeat
        // should leave this work to the predicate cache alone.
        ("max(k)", "j = 3", false, "|"),
        ("max(k)", "j = 3", false, "|"),
        ("max(k)", "j >= 1", true, "32767|1"),
    ] {
        let sql = format!(
            "SELECT {expr}, min(k) FROM parquet.`{}` WHERE {predicate}",
            root.display()
        );
        let frame = tables.dataframe(&sql, PlanConfig::default()).await?;
        let plan = frame.create_physical_plan().await?;
        let plan = lakeserve_physical_optimizer::prune_extrema(
            plan,
            tables.session.state().config().options(),
        )?;
        let text = displayable(plan.as_ref()).indent(false).to_string();
        assert_eq!(text.contains("DynamicFilter"), pushed, "{text}");
        let batches = collect(plan, tables.session.task_ctx()).await?;
        assert_eq!(rows_of(&batches)?, [answer], "{sql}");
    }
    Ok(())
}
