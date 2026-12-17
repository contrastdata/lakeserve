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
