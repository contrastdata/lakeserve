//! `from_json`, `from_csv` and `from_xml` read the same values from text as Spark.
//! The expected values are those of Spark 4.3 in the session time zone America/Los_Angeles.

use std::sync::Arc;

use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::cast::as_string_array;
use lakeserve_plan::config::PlanConfig;
use serde::Deserialize;

use super::tables::{Result, Tables};

#[derive(Deserialize)]
struct Group {
    /// The call that reads the column `v`.
    call: String,
    /// Each text, with the struct that is read from it as a string or `ERROR`.
    rows: Vec<(String, Option<String>)>,
}

/// The calls and texts that Lakeserve reads in another way.
const DIFFERENCES: [(&str, &str); 24] = [
    // Only ASCII digits are read as numbers, and a hexadecimal or doubly signed one is not.
    ("from_json(v, 'a DECIMAL(5,2)')", r#"{"a":"１"}"#),
    ("from_csv(v, 'a TINYINT')", "１"),
    ("from_csv(v, 'a SMALLINT')", "１"),
    ("from_csv(v, 'a INT')", "１"),
    ("from_csv(v, 'a BIGINT')", "１"),
    ("from_csv(v, 'a DECIMAL(7,2)')", "１"),
    ("from_xml(v, 'a DOUBLE')", "<p><a>--1</a></p>"),
    ("from_xml(v, 'a DOUBLE')", "<p><a>0x1p3</a></p>"),
    ("from_xml(v, 'a DOUBLE')", "<p><a>१</a></p>"),
    // Dates past the year 262143, and daylight saving time after 2099.
    ("from_json(v, 'a DATE')", r#"{"a":"1704164645"}"#),
    ("from_json(v, 'a TIMESTAMP')", r#"{"a":1704164645123}"#),
    (
        "from_json(v, 'a DATE, b TIMESTAMP')",
        r#"{"a":"-5","b":-9223372036854}"#,
    ),
    (
        "from_json(v, 'a DATE, b TIMESTAMP')",
        r#"{"a":"99999999999","b":9223372036854}"#,
    ),
    (
        "from_json(v, 'a DATE, b TIMESTAMP')",
        r#"{"b":9223372036855}"#,
    ),
    // Intervals are read as in a cast, without their type.
    (
        "from_json(v, 'a INTERVAL DAY TO SECOND, b INTERVAL YEAR TO MONTH')",
        r#"{"a":"INTERVAL '1 02:03:04' DAY TO SECOND","b":"INTERVAL '1-2' YEAR TO MONTH"}"#,
    ),
    (
        "from_json(v, 'a INTERVAL DAY TO SECOND, b INTERVAL YEAR TO MONTH')",
        r#"{"a":"1","b":"2"}"#,
    ),
    (
        "from_csv(v, 'a INTERVAL DAY TO SECOND')",
        "INTERVAL '1 02:03:04' DAY TO SECOND",
    ),
    ("from_csv(v, 'a INTERVAL DAY TO SECOND')", "1"),
    // CHAR and VARCHAR have no length.
    (
        "from_json(v, 'a CHAR(3), b VARCHAR(2)')",
        r#"{"a":"x","b":"yyyy"}"#,
    ),
    // The attributes before a bad `valueTag` are kept, as other fields are.
    (
        "from_xml(v, '_VALUE INT, _k INT, b INT')",
        r#"<p k="1">z<b>2</b></p>"#,
    ),
    // An empty element in a map is a struct of NULLs, as it is elsewhere.
    (
        "from_xml(v, 'a MAP<STRING, STRUCT<b: INT>>')",
        "<p><a><x><b>1</b></x><y/></a></p>",
    ),
    // The first of two fields that differ in case is set.
    ("from_xml(v, 'a INT, A INT')", "<p><a>1</a></p>"),
    // A field before `_corrupt_record` is found, and an element with its name is ignored.
    (
        "from_xml(v, '_corrupt_record STRING, a INT')",
        "<p><_corrupt_record>5</_corrupt_record></p>",
    ),
    (
        "from_xml(v, '_corrupt_record STRING, a INT')",
        "<p><a>1</a></p>",
    ),
];

fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// The value of `expression` for each text in the column `v`.
async fn read(tables: &Tables, expression: &str, texts: &[&str]) -> Result<Vec<Option<String>>> {
    let rows = (texts.iter().enumerate())
        .map(|(row, text)| format!("({row}, {})", literal(text)))
        .collect::<Vec<_>>();
    let sql = format!(
        "SELECT CAST({expression} AS STRING) FROM VALUES {} AS t(i, v) ORDER BY i",
        rows.join(", ")
    );
    let config = PlanConfig {
        session_timezone: Arc::from("America/Los_Angeles"),
        ..Default::default()
    };
    let mut values = vec![];
    for batch in tables.sql_with_config(&sql, config).await? {
        let strings = cast(batch.column(0), &DataType::Utf8)?;
        let strings = as_string_array(&strings)?;
        values.extend(strings.iter().map(|value| value.map(str::to_string)));
    }
    assert_eq!(values.len(), texts.len(), "{expression}");
    Ok(values)
}

#[tokio::test]
async fn structs_are_read_as_in_spark() -> Result<()> {
    let tables = Tables::new()?;
    let groups: Vec<Group> = serde_json::from_str(include_str!("text_readers/structs.json"))?;
    let mut wrong = vec![];
    for Group { call, rows } in &groups {
        let (failing, passing): (Vec<_>, Vec<_>) =
            (rows.iter()).partition(|(_, expected)| expected.as_deref() == Some("ERROR"));
        for (text, _) in failing {
            let known = DIFFERENCES.contains(&(call.as_str(), text.as_str()));
            if let Ok(value) = read(&tables, call, &[text]).await
                && !known
            {
                wrong.push(format!("{call} of {text:?}: {value:?} not an error"));
            }
        }
        let texts = passing
            .iter()
            .map(|(text, _)| text.as_str())
            .collect::<Vec<_>>();
        if texts.is_empty() {
            continue;
        }
        match read(&tables, call, &texts).await {
            Ok(values) => {
                for ((text, expected), value) in passing.iter().zip(values) {
                    let known = DIFFERENCES.contains(&(call.as_str(), text.as_str()));
                    if value != *expected && !known {
                        wrong.push(format!("{call} of {text:?}: {value:?} not {expected:?}"));
                    }
                }
            }
            Err(error) => wrong.push(format!("{call}: {error}")),
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}

/// Texts with a few characters taken out, doubled or replaced.
fn damaged(texts: &[&str]) -> Vec<String> {
    const MARKS: [char; 20] = [
        '"', '\\', '{', '}', '[', ']', '<', '>', '/', '&', ';', ',', ':', '=', '-', '.', '0', '\n',
        'é', '猫',
    ];
    let mut state = 7_u64;
    let mut below = |limit: usize| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) as usize % limit
    };
    let mut damaged = vec![];
    for text in texts {
        for _ in 0..4 {
            let mut chars = text.chars().collect::<Vec<_>>();
            for _ in 0..=below(3) {
                let at = below(chars.len() + 1);
                match below(4) {
                    0 if at < chars.len() => drop(chars.remove(at)),
                    1 => chars.truncate(at),
                    2 if at < chars.len() => chars[at] = MARKS[below(MARKS.len())],
                    _ => chars.insert(at, MARKS[below(MARKS.len())]),
                }
            }
            damaged.push(chars.into_iter().collect());
        }
    }
    damaged
}

#[tokio::test]
async fn damaged_texts_do_not_change_other_rows() -> Result<()> {
    let tables = Tables::new()?;
    let groups: Vec<Group> = serde_json::from_str(include_str!("text_readers/structs.json"))?;
    let (mut wrong, mut read_groups) = (vec![], 0);
    for Group { call, rows } in &groups {
        let texts = rows
            .iter()
            .map(|(text, _)| text.as_str())
            .collect::<Vec<_>>();
        let texts = damaged(&texts);
        let mut texts = texts.iter().map(String::as_str).collect::<Vec<_>>();
        let forwards = read(&tables, call, &texts).await;
        texts.reverse();
        let backwards = read(&tables, call, &texts).await;
        match (forwards, backwards) {
            (Ok(forwards), Ok(backwards)) => {
                read_groups += 1;
                for ((text, one), other) in
                    texts.iter().zip(forwards.into_iter().rev()).zip(backwards)
                {
                    if one != other {
                        wrong.push(format!("{call} of {text:?}: {one:?} and {other:?}"));
                    }
                }
            }
            // A text can fail the query, such as any that is damaged with FAILFAST.
            (Err(one), Err(other)) => {
                for error in [one.to_string(), other.to_string()] {
                    if error.contains("panic") || error.contains("Internal error") {
                        wrong.push(format!("{call}: {error}"));
                    }
                }
            }
            (one, other) => wrong.push(format!("{call}: {one:?} and {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    assert!(
        read_groups * 2 > groups.len(),
        "{read_groups} groups were read"
    );
    Ok(())
}
