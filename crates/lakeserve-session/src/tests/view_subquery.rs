//! A view created by a separate statement has its own internal column numbering.

use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;

use super::tables::{Result, Tables, on_server_stack, rows_of};
use crate::optimizer::{default_analyzer_rules, default_optimizer_rules};

#[test]
fn correlated_average_over_a_parquet_view_uses_one_window() -> Result<()> {
    on_server_stack(correlated_average)
}

async fn correlated_average() -> Result<()> {
    let mut tables = Tables::new()?;
    tables.session = SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(tables.session.state())
            .with_analyzer_rules(default_analyzer_rules())
            .with_optimizer_rules(default_optimizer_rules())
            .build(),
    );
    tables
        .create("lines", "k BIGINT, qty DECIMAL(15,2)", "parquet")
        .await?;
    tables
        .sql("INSERT INTO lines VALUES (1, 1), (1, 19), (1, NULL), (2, 8), (NULL, 1)")
        .await?;
    tables.create("products", "id BIGINT", "parquet").await?;
    tables
        .sql("INSERT INTO products VALUES (1), (1), (2), (NULL)")
        .await?;
    for name in ["lines", "products"] {
        let path = tables.dir.path().join(name);
        tables.sql(&format!(
            "CREATE TEMPORARY VIEW v_{name} AS SELECT * FROM read_files('{}', format => 'parquet')",
            path.display()
        )).await?;
    }
    let query = "SELECT count(*) FROM v_lines, v_products
                 WHERE id = k AND qty < (SELECT 0.2 * avg(qty) FROM v_lines WHERE k = id)";
    let plan = rows_of(&tables.sql(&format!("EXPLAIN {query}")).await?)?.join("\n");
    assert_eq!(plan.matches("WindowAggExec").count(), 1, "{plan}");
    assert_eq!(plan.matches("DataSourceExec").count(), 2, "{plan}");
    assert_eq!(rows_of(&tables.sql(query).await?)?, ["2"]);
    // The outer restriction excludes the large quantity from the join only.
    let filtered = format!("{query} AND qty < 5");
    let plan = rows_of(&tables.sql(&format!("EXPLAIN {filtered}")).await?)?.join("\n");
    assert!(!plan.contains("WindowAggExec"), "{plan}");
    assert_eq!(rows_of(&tables.sql(&filtered).await?)?, ["2"]);
    Ok(())
}
