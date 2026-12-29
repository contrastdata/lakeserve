//! NaNs that functions compute. The rows are those of Spark 4.1.1.

use super::tables::{Result, Tables, rows_of};

/// A NaN is greater than any number, whatever computed it.
#[tokio::test]
async fn a_computed_nan_is_greater_than_any_number() -> Result<()> {
    let tables = Tables::new()?;
    let values = "VALUES (1, -1.0D), (2, 4.0D), (3, 9.0D), (4, NULL) AS t(k, x)";
    for (query, expected) in [
        (
            format!("SELECT k FROM {values} WHERE sqrt(x) > 2.5 ORDER BY k"),
            vec!["1", "3"],
        ),
        (
            format!("SELECT k, sqrt(x) FROM {values} ORDER BY sqrt(x), k"),
            vec!["4|", "2|2.0", "3|3.0", "1|NaN"],
        ),
        (
            format!("SELECT max(sqrt(x)), min(sqrt(x)), max_by(k, sqrt(x)) FROM {values}"),
            vec!["NaN|2.0|1"],
        ),
        (
            format!("SELECT max(pow(x, 0.5)), greatest(sqrt(-1), 5.0D) FROM {values}"),
            vec!["NaN|NaN"],
        ),
        (
            "SELECT acosh(x) > 5, atanh(x + 3) > 5, sin(y) > 5, cos(y) > 5, tan(y) > 5, \
             cot(y) > 5, sec(y) > 5, csc(y) > 5, sqrt(-0.0D) \
             FROM VALUES (-1.0D, double('Infinity')) AS t(x, y)"
                .to_string(),
            vec!["true|true|true|true|true|true|true|true|-0.0"],
        ),
    ] {
        assert_eq!(rows_of(&tables.sql(&query).await?)?, expected, "{query}");
    }
    Ok(())
}
