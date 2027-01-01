//! The types of arguments: what Spark's functions take, what they cast and what they refuse. The
//! expected rows and errors are those of Spark 4.1.1.

use lakeserve_common::error_condition::ErrorDescription;
use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, on_server_stack, rows_of};

const VALUES: &str = "FROM VALUES (7, 2.5D, 3.9BD, true, DATE '2024-05-06', TIMESTAMP '2024-05-06 07:08:09', INTERVAL '3' DAY, parse_json('\"v1\"'), array(1), X'61') t(i, d, n, b, dt, ts, dy, v, a, bin)";

#[test]
fn functions_cast_their_arguments() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for ansi_mode in [true, false] {
            let config = PlanConfig {
                ansi_mode,
                ..Default::default()
            };
            for (call, expected) in [
                ("levenshtein(i, 75)", "1"),
                ("regexp_replace(dt, 5, 'x')", "2024-0x-06"),
                ("split(ts, ' ')[1]", "07:08:09"),
                ("trim(b)", "true"),
                ("upper(v)", "V1"),
                ("length(v)", "2"),
                ("url_encode(ts)", "2024-05-06+07%3A08%3A09"),
                ("instr(dt, 5)", "7"),
                ("replace(i, 7, 8)", "8"),
                ("hex(b)", "74727565"),
                ("rpad('a', d, 'b')", "ab"),
                ("hex(lpad(bin, 2))", "0061"),
                ("hex(rpad(bin, 2, bin))", "6161"),
                ("substr('abcdef', n, d)", "cd"),
                ("space(d) || '|'", "  |"),
                ("chr(65.9D)", "A"),
                ("string(make_interval(d))", "2 years"),
                ("format_string(i)", "7"),
                ("repeat(dt, '1')", "2024-05-06"),
                ("split_part(dt, '-', '2')", "05"),
                ("regexp_extract(i, NULL)", ""),
                ("width_bucket(d, 0, 10, '5')", "2"),
                ("contains(bin, 'a')", "true"),
                ("startswith(bin, bin)", "true"),
                ("sqrt(4Y)", "2.0"),
                ("bit_length(i)", "8"),
                ("next_day(ts, 'MON')", "2024-05-13"),
                ("hour(TIME '07:08:09')", "7"),
            ] {
                let sql = format!("SELECT {call} {VALUES}");
                let rows = tables.sql_with_config(&sql, config.clone()).await;
                let rows = rows.map_err(|error| format!("{call}: {error}"))?;
                assert_eq!(rows_of(&rows)?, [expected], "{call}");
            }
        }
        Ok(())
    })
}

#[test]
fn functions_refuse_other_types() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (call, position, required, input, data_type) in [
            ("upper(a)", "first", "\"STRING\"", "a", "ARRAY<INT>"),
            ("sqrt(b)", "first", "\"DOUBLE\"", "b", "BOOLEAN"),
            ("size(i)", "first", "(\"ARRAY\" or \"MAP\")", "i", "INT"),
            (
                "date_add(dt, d)",
                "second",
                "(\"INT\" or \"SMALLINT\" or \"TINYINT\")",
                "d",
                "DOUBLE",
            ),
            (
                "sum(b)",
                "first",
                "\"NUMERIC\" or \"ANSI INTERVAL\"",
                "b",
                "BOOLEAN",
            ),
            ("json_object_keys(i)", "first", "\"STRING\"", "i", "INT"),
            ("year(i)", "first", "\"DATE\"", "i", "INT"),
            ("bit_and(d)", "first", "\"INTEGRAL\"", "d", "DOUBLE"),
            ("array_distinct(i)", "first", "\"ARRAY\"", "i", "INT"),
            ("log2(dy)", "first", "\"DOUBLE\"", "dy", "INTERVAL DAY"),
        ] {
            let Err(error) = tables.sql(&format!("SELECT {call} {VALUES}")).await else {
                return Err(format!("{call} is not refused").into());
            };
            let error = error.to_string();
            let Some(error) = ErrorDescription::of(&error) else {
                return Err(format!("{call}: {error}").into());
            };
            assert_eq!(error.condition, "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE");
            let expected = [
                ("inputSql", format!("\"{input}\"")),
                ("inputType", format!("\"{data_type}\"")),
                ("paramIndex", position.to_string()),
                ("requiredType", required.to_string()),
                ("sqlExpr", format!("\"{call}\"")),
            ];
            assert!(
                error
                    .parameters
                    .iter()
                    .map(|(name, value)| (*name, value.clone()))
                    .eq(expected),
                "{call}: {:?}",
                error.parameters
            );
        }
        Ok(())
    })
}
