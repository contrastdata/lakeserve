//! The options of a read of CSV files. The expected rows are those of Spark 4.1.

use super::tables::{Result, rows_of};
use super::text_files::TextFiles;

/// The rows with NULL as such, to tell it from an empty string.
async fn rows(files: &TextFiles, name: &str, options: &str) -> Result<Vec<String>> {
    files.rows("string(struct(*))", name, options).await
}

const BAD: &str = "a,b,c\n1,x,2.5\nq,y,3.5\n3\n4,z,1.5,extra\n\n5,w,\n,,\n";

#[tokio::test]
async fn malformed_rows_are_read_by_the_mode() -> Result<()> {
    let files = TextFiles::new("csv", &[("bad.csv", BAD)])?;
    let schema = "schema => 'a INT, b STRING, c DOUBLE'";
    let good = ["{1, x, 2.5}", "{4, z, 1.5}", "{5, w, null}"];
    let [first, extra, last] = good;
    let all = [first, "{null, y, 3.5}", "{3, null, null}", extra, last];
    let all = [&all[..], &["{null, null, null}"]].concat();
    assert_eq!(rows(&files, "bad.csv", schema).await?, all);
    assert_eq!(
        rows(
            &files,
            "bad.csv",
            "schema => 'a INT, b STRING, c DOUBLE, _corrupt_record STRING'"
        )
        .await?,
        [
            "{1, x, 2.5, null}",
            "{null, y, 3.5, q,y,3.5}",
            "{3, null, null, 3}",
            "{4, z, 1.5, 4,z,1.5,extra}",
            "{5, w, null, null}",
            "{null, null, null, null}",
        ]
    );
    let drop = format!("{schema}, mode => 'DROPMALFORMED'");
    assert_eq!(
        rows(&files, "bad.csv", &drop).await?,
        [first, last, "{null, null, null}"]
    );
    // Only the columns that a query needs count, unless they all have to.
    assert_eq!(
        files.rows("b", "bad.csv", &drop).await?,
        ["x", "y", "", "z", "w", ""]
    );
    assert_eq!(files.rows("count(*)", "bad.csv", &drop).await?, ["6"]);
    let all_columns = format!("{drop}, columnPruning => false");
    assert_eq!(
        files.rows("b", "bad.csv", &all_columns).await?,
        ["x", "y", "w", ""]
    );

    let fail = format!("{schema}, mode => 'FAILFAST'");
    let failed = rows(&files, "bad.csv", &fail).await;
    assert!(failed.is_err_and(|e| e.to_string().contains("MALFORMED_RECORD_IN_PARSING")));
    assert_eq!(
        files.rows("c", "bad.csv", &fail).await?,
        ["2.5", "3.5", "", "1.5", "", ""]
    );
    Ok(())
}

#[tokio::test]
async fn rows_of_strings_can_be_short_or_long() -> Result<()> {
    let files = TextFiles::new("csv", &[("ragged.csv", "a,b\n1\n2,y,z\n3,w\n,\n")])?;
    let strings = "inferSchema => false";
    let all = ["{1, null}", "{2, y}", "{3, w}", "{null, null}"];
    assert_eq!(rows(&files, "ragged.csv", strings).await?, all);
    assert_eq!(rows(&files, "ragged.csv", "").await?, all);
    let drop = format!("{strings}, mode => 'DROPMALFORMED'");
    assert_eq!(
        rows(&files, "ragged.csv", &drop).await?,
        ["{3, w}", "{null, null}"]
    );
    for strict in ["mode => 'FAILFAST'", "allowTruncatedRows => false"] {
        for infer_schema in [true, false] {
            let options = format!("{strict}, inferSchema => {infer_schema}");
            assert!(
                rows(&files, "ragged.csv", &options).await.is_err(),
                "{options}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn types_are_those_that_all_rows_have() -> Result<()> {
    let values = [
        ("i", "1", "INT"),
        ("l", "3000000000", "BIGINT"),
        ("d", "12345678901234567890", "DECIMAL(20,0)"),
        ("f", "1.5", "DOUBLE"),
        ("b", "True", "BOOLEAN"),
        ("da", "2024-01-02", "DATE"),
        ("ts", "2024-01-02 03:04:05", "TIMESTAMP"),
        ("tz", "2024-01-02T03:04:05+02:00", "TIMESTAMP"),
        ("s", "x", "STRING"),
        ("n", "", "STRING"),
        ("neg", "-5", "INT"),
        ("sci", "1e3", "DOUBLE"),
        ("inf", "-Inf", "DOUBLE"),
        ("sp", " 1", "DOUBLE"),
        ("plus", "+5", "INT"),
        ("date2", "02/01/2024", "STRING"),
        (
            "big",
            "123456789012345678901234567890123456789012",
            "DOUBLE",
        ),
        ("comma", "\"1,234\"", "STRING"),
    ];
    let line = |column: fn(&(&'static str, &'static str, &'static str)) -> &'static str| {
        values.iter().map(column).collect::<Vec<_>>().join(",")
    };
    let text = format!("{}\n{}\n", line(|v| v.0), line(|v| v.1));
    // A value far from the start of the file changes the type as well.
    let long = format!("a,b\n{}x,1.5\n", "1,2024-01-01\n".repeat(200_000));
    let merged = "a,b,c,d,e,f\n1,2024,3000000000,2024-01-01,2024-01-01 00:00:00,true\n\
                  12345678901,2024-01-01 00:00:00,2.5,2024-01-01 01:00:00,2024,1\n";
    let files = TextFiles::new(
        "csv",
        &[
            ("types.csv", text.as_str()),
            ("long.csv", long.as_str()),
            ("merged.csv", merged),
        ],
    )?;
    let types = async |name: &str, options: &str| {
        let comma = if options.is_empty() { "" } else { ", " };
        let path = files.path(name);
        let sql = format!("DESCRIBE QUERY SELECT * FROM read_csv('{path}'{comma}{options})");
        let rows = rows_of(&files.tables.sql(&sql).await?)?;
        let types = rows.iter().filter_map(|row| row.split('|').nth(1));
        Result::Ok(types.collect::<Vec<_>>().join(" ").to_uppercase())
    };
    let expected: Vec<_> = values.iter().map(|v| v.2).collect();
    assert_eq!(types("types.csv", "").await?, expected.join(" "));
    let timestamps = expected.join(" ").replace(" DATE ", " TIMESTAMP ");
    assert_eq!(types("types.csv", "preferDate => false").await?, timestamps);
    assert_eq!(types("long.csv", "").await?, "STRING STRING");
    assert_eq!(
        types("long.csv", "schemaInferMaxRecords => 5").await?,
        "INT DATE"
    );
    assert_eq!(
        types("merged.csv", "").await?,
        "BIGINT STRING DOUBLE TIMESTAMP TIMESTAMP STRING"
    );
    Ok(())
}

#[tokio::test]
async fn names_are_those_of_the_first_header() -> Result<()> {
    let files = TextFiles::new(
        "csv",
        &[
            ("names.csv", "\n \na,A,b,,\"\",a b,a\n1,2,3,4,5,6,7\n"),
            ("two/1.csv", "a,b\n1,x\n"),
            ("two/2.csv", "a,b\n2,y\na,b\n3,z\n"),
            ("marked.csv", "\u{feff}a,b\n1,2\n"),
            ("header.csv", "a,b\n"),
            ("empty.csv", ""),
        ],
    )?;
    assert_eq!(
        files
            .rows("a0, A1, b, _c3, _c4, `a b`, a6", "names.csv", "")
            .await?,
        ["1|2|3|4|5|6|7"]
    );
    assert_eq!(rows(&files, "marked.csv", "").await?, ["{1, 2}"]);
    assert_eq!(files.rows("sum(a), max(b)", "two", "").await?, ["6|z"]);
    assert!(rows(&files, "header.csv", "").await?.is_empty());
    assert_eq!(
        rows(&files, "header.csv", "header => false").await?,
        ["{a, b}"]
    );

    let schema = "header => true, enforceSchema => false, schema =>";
    let named = format!("{schema} 'A INT, b STRING'");
    assert_eq!(rows(&files, "two/1.csv", &named).await?, ["{1, x}"]);
    for other in ["a INT, c STRING", "a INT", "a INT, b STRING, c INT"] {
        let failed = rows(&files, "two/1.csv", &format!("{schema} '{other}'")).await;
        assert!(
            failed.is_err_and(|e| e.to_string().contains("header")),
            "{other}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn options_say_how_values_are_written() -> Result<()> {
    let files = TextFiles::new(
        "csv",
        &[
            (
                "dates.csv",
                "d,t,n\n02/01/2024,02/01/2024 03:04,1.5\nxx,,Inf\n2024-01-05,2024-01-05 01:02,-Inf\n",
            ),
            ("infinite.csv", "a\n1\nnone\nmax\nmin\n"),
            ("space.csv", "a,b\n 1 , x \n  2,\"  y  \"\n3 ,   \n\"\",z\n"),
            ("wide.csv", "a||b\n1||x|y\n2||z\n"),
            ("tab.csv", "a\tb\n1\tx\n"),
            ("quotes.csv", "a,b\n'1','it''s'\n\"2\",'x,y'\n"),
            ("comments.csv", "#c1\na,b\n#c2\n1,x\n  \n2,y #n\n"),
            ("money.csv", "a,b\n\"1,234\",1e3\n5.50,+2\n"),
        ],
    )?;
    for (name, options, expected) in [
        (
            "dates.csv",
            "schema => 'd DATE, t TIMESTAMP, n DOUBLE', dateFormat => 'dd/MM/yyyy', timestampFormat => 'dd/MM/yyyy HH:mm'",
            vec![
                "{2024-01-02, 2024-01-02 03:04:00, 1.5}",
                "{null, null, Infinity}",
                "{null, null, -Infinity}",
            ],
        ),
        (
            "infinite.csv",
            "nanValue => 'none', positiveInf => 'max', negativeInf => 'min'",
            vec!["{1.0}", "{NaN}", "{Infinity}", "{-Infinity}"],
        ),
        (
            "space.csv",
            "schema => 'a INT, b STRING', ignoreLeadingWhiteSpace => true, ignoreTrailingWhiteSpace => true",
            vec!["{1, x}", "{2,   y  }", "{3, null}", "{null, z}"],
        ),
        (
            "space.csv",
            "inferSchema => false, nullValue => 'z', emptyValue => 'E'",
            vec!["{ 1 ,  x }", "{  2,   y  }", "{3 ,    }", "{E, null}"],
        ),
        ("wide.csv", "sep => '||'", vec!["{1, x|y}", "{2, z}"]),
        (r"tab.csv", r"sep => '\t'", vec!["{1, x}"]),
        (
            "quotes.csv",
            "quote => \"'\", inferSchema => false",
            vec!["{1, it's}", "{\"2\", x,y}"],
        ),
        (
            "comments.csv",
            "comment => '#'",
            vec!["{1, x}", "{2, y #n}"],
        ),
        (
            "money.csv",
            "schema => 'a DECIMAL(10,2), b DOUBLE'",
            vec!["{1234.00, 1000.0}", "{5.50, 2.0}"],
        ),
    ] {
        assert_eq!(
            rows(&files, name, options).await?,
            expected,
            "{name} {options}"
        );
    }
    for refused in [
        "encoding => 'UTF-16'",
        "header => 'maybe'",
        "comment => '##'",
        "sep => ''",
        "schema => 'a ARRAY<INT>'",
    ] {
        assert!(
            rows(&files, "wide.csv", refused).await.is_err(),
            "{refused}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn quoted_values_can_have_line_ends() -> Result<()> {
    let text = "a,b\r\n\"x\r\ny\",1\r\n\"p\r\n\r\n#q\",z\r\n\r\n3,4\r\n";
    // A record that spans the batches of lines.
    let long = format!("a,b\n1,\"{}\"\n2,y\n", "line\n".repeat(20_000));
    let files = TextFiles::new(
        "csv",
        &[
            ("lines.csv", text),
            ("long.csv", long.as_str()),
            ("open.csv", "a,b\n1,\"x\n2,y\n"),
            ("header.csv", "\"a\nb\",c\n1,2\n"),
        ],
    )?;
    let multi_line = "multiLine => true, comment => '#'";
    assert_eq!(
        rows(&files, "lines.csv", multi_line).await?,
        ["{x\ny, 1}", "{p\n\n#q, z}", "{3, 4}"]
    );
    let corrupt = format!("{multi_line}, schema => 'a STRING, b INT, _corrupt_record STRING'");
    assert_eq!(
        rows(&files, "lines.csv", &corrupt).await?,
        [
            "{x\ny, 1, null}",
            "{p\n\n#q, null, \"p\n\n#q\",z}",
            "{3, 4, null}"
        ]
    );
    assert_eq!(
        files.rows("count(*)", "lines.csv", multi_line).await?,
        ["3"]
    );
    assert_eq!(
        files.rows("a, length(b)", "long.csv", multi_line).await?,
        ["1|100000", "2|1"]
    );
    assert_eq!(rows(&files, "open.csv", multi_line).await?, ["{1, x\n2,y}"]);
    assert_eq!(
        files.rows("`a\nb`, c", "header.csv", multi_line).await?,
        ["1|2"]
    );
    Ok(())
}

#[tokio::test]
async fn a_table_reads_bad_values_as_null() -> Result<()> {
    let files = TextFiles::new(
        "csv",
        &[("bad/p=1/a.csv", BAD), ("bad/p=2/b.csv", "a,b,c\n9,v,1\n")],
    )?;
    let path = files.path("bad");
    files
        .tables
        .sql(&format!(
            "CREATE TABLE bad (a INT, b STRING, c DOUBLE, p INT) USING csv \
             OPTIONS (header 'true') PARTITIONED BY (p) LOCATION '{path}'"
        ))
        .await?;
    let sql = "SELECT p, a, b FROM bad WHERE a IS NULL OR a > 4 ORDER BY ALL";
    assert_eq!(
        rows_of(&files.tables.sql(sql).await?)?,
        ["1||", "1||y", "1|5|w", "2|9|v"]
    );
    Ok(())
}
