use datafusion::arrow::datatypes::DataType;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;

use super::tables::{Result, Tables, on_server_stack, rows_of};
use crate::optimizer::{default_analyzer_rules, default_optimizer_rules};

#[test]
fn sum_of_qualifying_groups_preserves_duplicates_and_precision() -> Result<()> {
    on_server_stack(qualifying_groups)
}

async fn qualifying_groups() -> Result<()> {
    let mut tables = Tables::new()?;
    tables.session = SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(tables.session.state())
            .with_analyzer_rules(default_analyzer_rules())
            .with_optimizer_rules(default_optimizer_rules())
            .build(),
    );
    tables
        .create(
            "lines",
            "k BIGINT, qty DECIMAL(15,2), price DECIMAL(15,2)",
            "parquet",
        )
        .await?;
    tables
        .sql(
            "INSERT INTO lines VALUES (1, 150, 10), (1, 151, 400), (1, NULL, NULL),
        (2, 300, 1), (3, 302, 10), (4, NULL, NULL), (5, 400, 20), (NULL, 400, 20)",
        )
        .await?;
    tables
        .create("orders", "id BIGINT, customer BIGINT", "parquet")
        .await?;
    tables
        .sql("INSERT INTO orders VALUES (1, 7), (1, 7), (2, 7), (3, 7), (4, 8), (NULL, 8)")
        .await?;
    tables
        .create(
            "other_lines",
            "k BIGINT, qty DECIMAL(15,2), price DECIMAL(15,2)",
            "parquet",
        )
        .await?;
    tables
        .sql("INSERT INTO other_lines VALUES (3, 500, 1)")
        .await?;
    for name in ["lines", "orders", "other_lines"] {
        let path = tables.dir.path().join(name);
        tables.sql(&format!(
            "CREATE TEMPORARY VIEW v_{name} AS SELECT * FROM read_files('{}', format => 'parquet')",
            path.display()
        )).await?;
    }
    let sql = "SELECT customer, sum(qty) AS total FROM v_orders, v_lines
        WHERE id IN (SELECT k FROM v_lines GROUP BY k HAVING sum(qty) > 300)
        AND id = k GROUP BY customer";
    let plan = rows_of(&tables.sql(&format!("EXPLAIN EXTENDED {sql}")).await?)?.join("\n");
    assert_eq!(plan.matches("DataSourceExec").count(), 2, "{plan}");
    let result = tables.sql(sql).await?;
    assert_eq!(rows_of(&result)?, ["7|904.00"]);
    let schema = result[0].schema();
    let field = schema.field(1);
    assert_eq!(field.name(), "total");
    assert!(field.is_nullable());
    assert_eq!(field.data_type(), &DataType::Decimal128(25, 2));

    for (query, expected) in [
        (sql.replace("id = k", "id = k AND qty > 150"), "7|604.00"),
        (
            sql.replace("HAVING sum(qty)", "HAVING sum(price)"),
            "7|602.00",
        ),
        (sql.replace("id IN", "id NOT IN"), ""),
        (
            sql.replace("SELECT k FROM v_lines", "SELECT k FROM v_other_lines"),
            "7|302.00",
        ),
        (
            sql.replace("v_lines GROUP BY k", "v_lines WHERE qty > 150 GROUP BY k"),
            "7|302.00",
        ),
        (
            sql.replace("sum(qty) AS", "sum(DISTINCT qty) AS"),
            "7|603.00",
        ),
    ] {
        let plan = rows_of(&tables.sql(&format!("EXPLAIN {query}")).await?)?.join("\n");
        assert_eq!(plan.matches("DataSourceExec").count(), 3, "{plan}");
        assert_eq!(
            rows_of(&tables.sql(&query).await?)?.join(","),
            expected,
            "{query}"
        );
    }
    Ok(())
}
