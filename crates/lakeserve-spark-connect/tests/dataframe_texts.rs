//! `spark.read.json` and `spark.read.csv` of a DataFrame of strings, and the text of `df.show`. The
//! expected answers are those of Spark 4.2.
#![expect(clippy::unwrap_used)]

mod dataframe;

use dataframe::{Client, relation, sql, with_client};
use lakeserve_spark_connect::spark::connect as sc;
use lakeserve_spark_connect::spark::connect::parse::ParseFormat;
use lakeserve_spark_connect::spark::connect::relation::RelType;

/// A query of one column with `texts`, in their order.
fn texts(texts: &[&str]) -> String {
    let rows = texts.iter().enumerate();
    let rows = rows.map(|(at, text)| format!("({at}, {text})"));
    let rows = rows.collect::<Vec<_>>().join(", ");
    format!("SELECT v FROM VALUES {rows} AS t(at, v) ORDER BY at")
}

fn parse(
    format: ParseFormat,
    query: &str,
    schema: Option<&str>,
    options: &[(&str, &str)],
) -> sc::Relation {
    let schema = schema.map(|schema| sc::DataType {
        kind: Some(sc::data_type::Kind::Unparsed(sc::data_type::Unparsed {
            data_type_string: schema.to_string(),
        })),
    });
    let options = options.iter().map(|(k, v)| (k.to_string(), v.to_string()));
    relation(RelType::Parse(Box::new(sc::Parse {
        input: Some(Box::new(sql(query))),
        format: format.into(),
        schema,
        options: options.collect(),
    })))
}

/// The rows of `input` as JSON, with the names of their columns.
fn named(input: sc::Relation) -> sc::Relation {
    let expression = sc::expression::ExprType::ExpressionString(sc::expression::ExpressionString {
        expression: "to_json(struct(*), map('ignoreNullFields', 'false'))".to_string(),
    });
    relation(RelType::Project(Box::new(sc::Project {
        input: Some(Box::new(input)),
        expressions: vec![sc::Expression {
            common: None,
            expr_type: Some(expression),
        }],
    })))
}

struct Reader {
    client: Client,
    format: ParseFormat,
}

impl Reader {
    async fn reads(
        &mut self,
        lines: &[&str],
        schema: Option<&str>,
        options: &[(&str, &str)],
        expected: &[&str],
    ) {
        let relation = named(parse(self.format, &texts(lines), schema, options));
        let rows = self.client.rows(relation).await;
        assert_eq!(rows.unwrap(), expected, "{lines:?} {options:?}");
    }

    async fn refuses(&mut self, query: &str, options: &[(&str, &str)], expected: &str) {
        let schema = (!options.is_empty()).then_some("p int, q string");
        let relation = parse(self.format, query, schema, options);
        let error = self.client.rows(relation).await.unwrap_err();
        assert!(error.contains(expected), "{query}: {error}");
    }
}

#[tokio::test]
async fn json_texts_are_parsed() {
    with_client(|client| async move {
        let format = ParseFormat::Json;
        let mut json = Reader { client, format };
        let one = r#"'{"a":1}'"#;
        // A text that is NULL has a row, and a blank one has none.
        let lines = [one, "NULL", "''", "'  '", r#"'{"a":2}'"#];
        let rows = [r#"{"a":1}"#, r#"{"a":null}"#, r#"{"a":2}"#];
        json.reads(&lines, Some("a INT"), &[], &rows).await;

        let lines = [
            r#"'[{"a":1},{"a":2}]'"#,
            r#"'{"b":true}'"#,
            r#"'{"a":\n3}'"#,
        ];
        let rows = [
            r#"{"a":1,"b":null}"#,
            r#"{"a":2,"b":null}"#,
            r#"{"a":null,"b":true}"#,
            r#"{"a":3,"b":null}"#,
        ];
        json.reads(&lines, None, &[], &rows).await;

        let broken = [one, r#"'{"a":'"#];
        let rows = [
            r#"{"_corrupt_record":null,"a":1}"#,
            r#"{"_corrupt_record":"{\"a\":","a":null}"#,
        ];
        json.reads(&broken, None, &[], &rows).await;
        let drop = [("mode", "DROPMALFORMED")];
        json.reads(&broken, None, &drop, &[r#"{"a":1}"#]).await;

        let quoted = [r#"'{"a":1,"b":[1.5]}'"#, r#"'{\'a\':2}'"#];
        let options = [
            ("primitivesAsString", "true"),
            ("allowSingleQuotes", "false"),
        ];
        let rows = [
            r#"{"_corrupt_record":null,"a":"1","b":["1.5"]}"#,
            r#"{"_corrupt_record":"{'a':2}","a":null,"b":null}"#,
        ];
        json.reads(&quoted, None, &options, &rows).await;

        // A text may lack what the schema says is not null.
        let lacks = [r#"'{"b":1}'"#];
        let schema = Some("a INT NOT NULL");
        json.reads(&lacks, schema, &[], &[r#"{"a":null}"#]).await;

        let two = r#"SELECT '{"a":1}', '{"b":2}'"#;
        let error = "[DATAFRAME_INPUT_NOT_SINGLE_COLUMN] Input DataFrame must have exactly one column, but got 2.";
        json.refuses(two, &[], error).await;
        let error = r#"[DATAFRAME_INPUT_NOT_STRING_TYPE] Input DataFrame column must be StringType, but got "BIGINT"."#;
        json.refuses("SELECT 1L", &[], error).await;
        let fail = [("mode", "FAILFAST")];
        let error = "[MALFORMED_RECORD_IN_PARSING";
        json.refuses(&texts(&broken), &fail, error).await;
    })
    .await;
}

#[tokio::test]
async fn csv_texts_are_parsed() {
    with_client(|mut client| async move {
        client.run(&["SET spark.sql.session.timeZone = UTC"]).await;
        let format = ParseFormat::Csv;
        let mut csv = Reader { client, format };
        // A line without a record has no row.
        let lines = ["'1,a'", "NULL", "''", "'  '", "'2'"];
        let rows = [r#"{"_c0":"1","_c1":"a"}"#, r#"{"_c0":"2","_c1":null}"#];
        csv.reads(&lines, None, &[], &rows).await;

        // Every line that is the same as the header is one.
        let header = ("header", "true");
        let lines = ["''", "'x,y'", "'1,a'", "'x,y'", "'2,b'"];
        let rows = [r#"{"x":"1","y":"a"}"#, r#"{"x":"2","y":"b"}"#];
        csv.reads(&lines, None, &[header], &rows).await;
        let rows = [r#"{"p":1,"q":"a"}"#, r#"{"p":2,"q":"b"}"#];
        csv.reads(&lines, Some("p INT, q STRING"), &[header], &rows)
            .await;
        let options = [header, ("enforceSchema", "false")];
        let error = "CSV header does not conform to the schema";
        csv.refuses(&texts(&lines), &options, error).await;
        let lines = ["'a,a,'", "'1,2,3'"];
        let rows = [r#"{"a0":"1","a1":"2","_c2":"3"}"#];
        csv.reads(&lines, None, &[header], &rows).await;

        let lines = ["'#c'", "'x,y'", "'#d'", "'1,a'"];
        let options = [header, ("comment", "#")];
        csv.reads(&lines, None, &options, &[r#"{"x":"1","y":"a"}"#])
            .await;

        let lines = ["'1,2024-01-02,x,1.5'", "'2,2024-01-03,,2'"];
        let rows = [
            r#"{"_c0":1,"_c1":"2024-01-02","_c2":"x","_c3":1.5}"#,
            r#"{"_c0":2,"_c1":"2024-01-03","_c2":null,"_c3":2.0}"#,
        ];
        csv.reads(&lines, None, &[("inferSchema", "true")], &rows)
            .await;

        // A quoted value that is open at the end of a text ends there.
        let lines = [r#"'1,"a\nb"'"#, r#"'2,"c'"#, r#"'3,d"'"#];
        let rows = [
            r#"{"_c0":"1","_c1":"a\nb"}"#,
            r#"{"_c0":"2","_c1":"c"}"#,
            r#"{"_c0":"3","_c1":"d\""}"#,
        ];
        for options in [&[][..], &[("multiLine", "true")]] {
            csv.reads(&lines, None, options, &rows).await;
        }

        let lines = ["'1'", "'x'"];
        let schema = Some("a INT, _corrupt_record STRING");
        let rows = [
            r#"{"a":1,"_corrupt_record":null}"#,
            r#"{"a":null,"_corrupt_record":"x"}"#,
        ];
        csv.reads(&lines, schema, &[], &rows).await;
    })
    .await;
}

#[tokio::test]
async fn show_gives_intervals_in_their_units() {
    with_client(|mut client| async move {
        let input = "SELECT INTERVAL 1 YEAR AS a, INTERVAL 1 MONTH + INTERVAL 1 YEAR AS b, INTERVAL 90 SECOND AS c, array(INTERVAL 1 DAY) AS d";
        let show = relation(RelType::ShowString(Box::new(sc::ShowString {
            input: Some(Box::new(sql(input))),
            num_rows: 20,
            truncate: 0,
            vertical: true,
        })));
        let rows = client.rows(show).await.unwrap();
        let expected = "-RECORD 0---------------------------
 a   | INTERVAL '1' YEAR
 b   | INTERVAL '1-1' YEAR TO MONTH
 c   | INTERVAL '90' SECOND
 d   | [INTERVAL '1' DAY]
";
        let trimmed: Vec<_> = rows[0].lines().map(str::trim_end).collect();
        assert_eq!(trimmed[1..], expected.lines().collect::<Vec<_>>()[1..]);
    })
    .await;
}

#[tokio::test]
async fn xml_texts_are_parsed() {
    with_client(|client| async move {
        let format = ParseFormat::Xml;
        let mut xml = Reader { client, format };
        // A text is one row, whatever the name of its element.
        let one = "'<p><a>1</a></p>'";
        let rows = [r#"{"_b":null,"a":"1"}"#, r#"{"_b":2,"a":"x"}"#];
        let named = [one, "'<q b=\"2\"><a>x</a></q>'"];
        xml.reads(&named, None, &[], &rows).await;
        let nested = ["'<r><p><a>1</a></p></r>'"];
        let rows = [r#"{"p":{"a":1}}"#];
        for options in [&[][..], &[("rowTag", "p"), ("multiLine", "true")]] {
            xml.reads(&nested, None, options, &rows).await;
        }

        let broken = [one, "'<q'", "NULL", "''"];
        let rows = [
            r#"{"_corrupt_record":null,"a":1}"#,
            r#"{"_corrupt_record":"<q","a":null}"#,
            r#"{"_corrupt_record":null,"a":null}"#,
            r#"{"_corrupt_record":"","a":null}"#,
        ];
        xml.reads(&broken, None, &[], &rows).await;
        let broken = &broken[..2];
        let rows = [r#"{"a":1}"#, r#"{"a":null}"#];
        xml.reads(broken, Some("a INT"), &[], &rows).await;
        let drop = [("mode", "DROPMALFORMED")];
        xml.reads(broken, None, &drop, &rows[..1]).await;
        let fail = [("mode", "FAILFAST")];
        let error = "[MALFORMED_RECORD_IN_PARSING";
        xml.refuses(&texts(broken), &fail, error).await;
    })
    .await;
}
