//! `overlay`, whose position can be anywhere. The expected rows are Spark 4.1.1's.

use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, on_server_stack, rows_of};

/// Runs a query and gives its rows as text.
async fn rows(tables: &Tables, ansi_mode: bool, query: &str) -> Result<Vec<String>> {
    let config = PlanConfig {
        ansi_mode,
        ..Default::default()
    };
    let sql = format!("SELECT string(struct(*)) FROM ({query})");
    let mut rows = rows_of(&tables.sql_with_config(&sql, config).await?)?;
    rows.sort();
    Ok(rows)
}

#[test]
fn overlay_starts_anywhere() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 0)",
                vec!["{_Spark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 0 FOR 0)",
                vec!["{_Spark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 0 FOR 4)",
                vec!["{_rk SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 0 FOR 20)",
                vec!["{_}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM -1)",
                vec!["{_Spark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM -1 FOR 0)",
                vec!["{_L}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM -1 FOR 4)",
                vec!["{_ark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM -1 FOR 20)",
                vec!["{_}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM -3)",
                vec!["{_QL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM -3 FOR 0)",
                vec!["{_SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM -3 FOR 4)",
                vec!["{_Spark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM -3 FOR 20)",
                vec!["{_}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM -9)",
                vec!["{_park SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM -9 FOR 0)",
                vec!["{_Spark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM -9 FOR 4)",
                vec!["{_k SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM -9 FOR 20)",
                vec!["{_}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM -12)",
                vec!["{_Spark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM -12 FOR 0)",
                vec!["{_Spark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM -12 FOR 4)",
                vec!["{_park SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM -12 FOR 20)",
                vec!["{_QL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 1)",
                vec!["{_park SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 1 FOR 0)",
                vec!["{_Spark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 1 FOR 4)",
                vec!["{_k SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 1 FOR 20)",
                vec!["{_}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 9)",
                vec!["{Spark SQ_}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 9 FOR 0)",
                vec!["{Spark SQ_L}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 9 FOR 4)",
                vec!["{Spark SQ_}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 9 FOR 20)",
                vec!["{Spark SQ_}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 10)",
                vec!["{Spark SQL_}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 10 FOR 0)",
                vec!["{Spark SQL_}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 10 FOR 4)",
                vec!["{Spark SQL_}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 10 FOR 20)",
                vec!["{Spark SQL_}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 20)",
                vec!["{Spark SQL_}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 20 FOR 0)",
                vec!["{Spark SQL_}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 20 FOR 4)",
                vec!["{Spark SQL_}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 20 FOR 20)",
                vec!["{Spark SQL_}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 0)",
                vec!["{abpark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 0 FOR 0)",
                vec!["{abSpark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 0 FOR 4)",
                vec!["{abrk SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 0 FOR 20)",
                vec!["{ab}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM -1)",
                vec!["{abSpark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM -1 FOR 0)",
                vec!["{abL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM -1 FOR 4)",
                vec!["{abark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM -1 FOR 20)",
                vec!["{ab}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM -3)",
                vec!["{abL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM -3 FOR 0)",
                vec!["{abSQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM -3 FOR 4)",
                vec!["{abSpark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM -3 FOR 20)",
                vec!["{ab}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM -9)",
                vec!["{abark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM -9 FOR 0)",
                vec!["{abSpark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM -9 FOR 4)",
                vec!["{abk SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM -9 FOR 20)",
                vec!["{ab}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM -12)",
                vec!["{abSpark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM -12 FOR 0)",
                vec!["{abSpark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM -12 FOR 4)",
                vec!["{abpark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM -12 FOR 20)",
                vec!["{abQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 1)",
                vec!["{abark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 1 FOR 0)",
                vec!["{abSpark SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 1 FOR 4)",
                vec!["{abk SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 1 FOR 20)",
                vec!["{ab}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 9)",
                vec!["{Spark SQab}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 9 FOR 0)",
                vec!["{Spark SQabL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 9 FOR 4)",
                vec!["{Spark SQab}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 9 FOR 20)",
                vec!["{Spark SQab}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 10)",
                vec!["{Spark SQLab}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 10 FOR 0)",
                vec!["{Spark SQLab}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 10 FOR 4)",
                vec!["{Spark SQLab}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 10 FOR 20)",
                vec!["{Spark SQLab}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 20)",
                vec!["{Spark SQLab}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 20 FOR 0)",
                vec!["{Spark SQLab}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 20 FOR 4)",
                vec!["{Spark SQLab}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING 'ab' FROM 20 FOR 20)",
                vec!["{Spark SQLab}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 3 FOR -1)",
                vec!["{Sp_rk SQL}"],
            ),
            (
                "SELECT overlay('Spark SQL' PLACING '_' FROM 3 FOR -5)",
                vec!["{Sp_rk SQL}"],
            ),
            (
                "SELECT hex(overlay(encode('Spark SQL', 'utf-8') PLACING encode('_', 'utf-8') FROM 0 FOR 2))",
                vec!["{5F7061726B2053514C}"],
            ),
            ("SELECT overlay('é😀x' PLACING 'ñ' FROM 2)", vec!["{éñx}"]),
            (
                "SELECT overlay(NULL PLACING 'x' FROM 1), overlay('a' PLACING NULL FROM 1), overlay('a' PLACING 'x' FROM NULL)",
                vec!["{null, null, null}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}
