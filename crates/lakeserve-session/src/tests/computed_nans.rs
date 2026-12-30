//! NaNs that functions compute. The rows are those of Spark 4.1.1.

use std::fs::File;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Float32Array, Float64Array, RecordBatch};
use datafusion::parquet::arrow::ArrowWriter;

use super::tables::{Result, Tables, on_server_stack, rows_of};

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

/// x86 returns a NaN with the sign bit set for `inf - inf` and `0.0 * inf`, and negating a NaN
/// gives one everywhere.
#[test]
fn a_nan_with_its_sign_bit_set_is_greater_than_any_number() -> Result<()> {
    on_server_stack(nans_with_their_sign_bit_set)
}

async fn nans_with_their_sign_bit_set() -> Result<()> {
    let tables = Tables::new()?;
    let values = "VALUES (1, double('Infinity')), (2, 5.0D), (3, -1.0D), (4, NULL), \
                  (5, double('NaN')), (6, double('-Infinity')) AS t(k, x)";
    let check = async |query: String, expected: &[&str]| -> Result<()> {
        assert_eq!(rows_of(&tables.sql(&query).await?)?, expected, "{query}");
        Ok(())
    };
    // Arithmetic, negation and casts.
    for condition in ["x - x > 5", "x * 0 > 5"] {
        let query = format!("SELECT k FROM {values} WHERE {condition} ORDER BY k");
        check(query, &["1", "5", "6"]).await?;
    }
    check(
        format!("SELECT k FROM {values} ORDER BY -x, k"),
        &["4", "1", "2", "3", "6", "5"],
    )
    .await?;
    check(
        format!(
            "SELECT max(x - x), max(-x), max_by(k, -x), max(float(x) - float(x)) AS f FROM {values}"
        ),
        &["NaN|NaN|5|NaN"],
    )
    .await?;
    check(
        "SELECT greatest(-double('NaN'), 5.0D), least(-double('NaN'), 5.0D), \
         array_max(array(-double('NaN'), 1.0D)), cast('-NaN' AS DOUBLE) > 5"
            .to_string(),
        &["NaN|5.0|NaN|true"],
    )
    .await?;
    check(
        format!(
            "SELECT count(*) FROM (SELECT -x AS n FROM {values}) a \
             JOIN (SELECT x - x AS n FROM {values}) b ON a.n = b.n"
        ),
        &["3"],
    )
    .await?;
    // Aggregates and windows.
    check(
        format!("SELECT sum(x) > 5, avg(x) > 5 FROM {values} WHERE k <> 5"),
        &["true|true"],
    )
    .await?;
    check(
        format!(
            "SELECT g, s FROM (SELECT g, sum(x) AS s FROM (SELECT 1 AS g, x FROM {values} \
             WHERE k <> 5 UNION ALL SELECT 2, 7.0D) GROUP BY g) ORDER BY s DESC"
        ),
        &["1|NaN", "2|7.0"],
    )
    .await?;
    check(
        format!(
            "SELECT k FROM (SELECT k, sum(x) OVER (ORDER BY k DESC) AS s FROM {values} \
             WHERE k <> 5) WHERE s > 5 ORDER BY k"
        ),
        &["1"],
    )
    .await
}

/// Files that pandas and DuckDB write on x86 hold NaNs with the sign bit set, and leave NaNs out
/// of the bounds in their footers.
#[tokio::test]
async fn a_nan_of_a_parquet_file_is_greater_than_any_number() -> Result<()> {
    let tables = Tables::new()?;
    let doubles: ArrayRef = Arc::new(Float64Array::from(vec![1.5, -f64::NAN, 7.0]));
    let floats: ArrayRef = Arc::new(Float32Array::from(vec![f32::NAN, 2.5, -f32::NAN]));
    let batch = RecordBatch::try_from_iter([("x", doubles), ("y", floats)])?;
    let path = tables.dir.path().join("nans.parquet");
    let mut writer = ArrowWriter::try_new(File::create(&path)?, batch.schema(), None)?;
    writer.write(&batch)?;
    writer.close()?;
    let table = format!("parquet.`{}`", path.display());
    for (query, expected) in [
        ("SELECT max(x), min(x), max(y), min(y)", "NaN|1.5|NaN|2.5"),
        ("SELECT count_if(x > 5), count_if(y > 5)", "2|2"),
    ] {
        let query = format!("{query} FROM {table}");
        assert_eq!(rows_of(&tables.sql(&query).await?)?, [expected], "{query}");
    }
    let query = format!("SELECT x FROM {table} WHERE x > 5 ORDER BY x DESC");
    assert_eq!(rows_of(&tables.sql(&query).await?)?, ["NaN", "7.0"]);
    Ok(())
}
