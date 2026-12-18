use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;

use super::tables::{Result, Tables, on_server_stack, rows_of};
use crate::optimizer::{default_analyzer_rules, default_optimizer_rules};

#[test]
fn disjoint_tags_select_their_own_range() -> Result<()> {
    on_server_stack(join_ranges)
}

async fn join_ranges() -> Result<()> {
    let mut tables = Tables::new()?;
    tables.session = SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(tables.session.state())
            .with_analyzer_rules(default_analyzer_rules())
            .with_optimizer_rules(default_optimizer_rules())
            .build(),
    );
    tables
        .create("items", "id BIGINT, kind STRING, size BIGINT", "parquet")
        .await?;
    tables
        .sql(
            "INSERT INTO items VALUES (1, 'a', 2), (1, 'a', NULL), (1, 'a', 3),
        (2, 'b', 4), (2, 'b', 4), (2, NULL, 1), (3, 'c', 1)",
        )
        .await?;
    tables
        .create(
            "sales",
            "k BIGINT, qty DECIMAL(15,2), channel BIGINT",
            "parquet",
        )
        .await?;
    tables
        .sql(
            "INSERT INTO sales VALUES (1, NULL, 1), (1, 1, 1), (1, 5, 2), (1, 6, 1),
        (2, 3, 1), (2, 4, 1), (2, 8, 2), (3, 4, NULL)",
        )
        .await?;
    let sql = "SELECT id, qty FROM items, sales WHERE
        (id = k AND kind = 'a' AND size <= 2 AND qty >= 1 AND qty <= 5)
        OR (id = k AND kind = 'b' AND size <= 4 AND qty >= 4 AND qty <= 8)
        ORDER BY id, qty";
    let plan = rows_of(&tables.sql(&format!("EXPLAIN EXTENDED {sql}")).await?)?.join("\n");
    assert!(plan.contains("CASE"), "{plan}");
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        ["1|1.00", "1|5.00", "2|4.00", "2|4.00", "2|8.00", "2|8.00"]
    );
    // With an independent equality, keep testing the exact range at
    // the join, including 6 outside the range for a and 3 outside b.
    let filtered = sql
        .replace("WHERE", "WHERE channel = 1 AND (")
        .replace("ORDER BY", ") ORDER BY");
    let plan = rows_of(&tables.sql(&format!("EXPLAIN {filtered}")).await?)?.join("\n");
    assert!(plan.contains("CASE"), "{plan}");
    assert_eq!(
        rows_of(&tables.sql(&filtered).await?)?,
        ["1|1.00", "2|4.00", "2|4.00"]
    );
    // Reusing a tag cannot select between different local predicates.
    let repeated = sql.replace("kind = 'b'", "kind = 'a'");
    let plan = rows_of(&tables.sql(&format!("EXPLAIN {repeated}")).await?)?.join("\n");
    assert!(!plan.contains("CASE"), "{plan}");
    assert_eq!(
        rows_of(&tables.sql(&repeated).await?)?,
        ["1|1.00", "1|5.00", "1|5.00", "1|6.00", "1|6.00"]
    );
    // A gap between intervals must remain available for pruning.
    let gap = sql.replace("qty >= 4", "qty >= 7");
    let plan = rows_of(&tables.sql(&format!("EXPLAIN {gap}")).await?)?.join("\n");
    assert!(!plan.contains("CASE"), "{plan}");
    Ok(())
}
