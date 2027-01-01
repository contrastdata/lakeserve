//! `df.to(schema)` and schemas that are given as a text. The expected answers are those of Spark
//! 4.2.
#![expect(clippy::unwrap_used)]

mod dataframe;

use dataframe::{Client, relation, sql, with_client};
use lakeserve_spark_connect::spark::connect as sc;
use lakeserve_spark_connect::spark::connect::analyze_plan_request::{
    Analyze, DdlParse, JsonToDdl, TreeString,
};
use lakeserve_spark_connect::spark::connect::analyze_plan_response::Result as Analyzed;
use lakeserve_spark_connect::spark::connect::data_type::Kind;
use lakeserve_spark_connect::spark::connect::relation::RelType;

fn unparsed(schema: &str) -> sc::DataType {
    sc::DataType {
        kind: Some(Kind::Unparsed(sc::data_type::Unparsed {
            data_type_string: schema.to_string(),
        })),
    }
}

async fn analyze(client: &mut Client, analyze: Analyze) -> Result<Analyzed, String> {
    let request = sc::AnalyzePlanRequest {
        session_id: client.session.clone(),
        analyze: Some(analyze),
        ..Default::default()
    };
    let response = client.service.analyze_plan(request).await;
    let response = response.map_err(|status| status.message().to_string())?;
    Ok(response.into_inner().result.unwrap())
}

/// `input` with `schema`, as a tree and with its rows.
async fn to(client: &mut Client, input: &str, schema: &str) -> Result<(String, String), String> {
    let to = relation(RelType::ToSchema(Box::new(sc::ToSchema {
        input: Some(Box::new(sql(input))),
        schema: Some(unparsed(schema)),
    })));
    let tree = Analyze::TreeString(TreeString {
        plan: Some(sc::Plan {
            op_type: Some(sc::plan::OpType::Root(to.clone())),
        }),
        level: None,
    });
    let Analyzed::TreeString(tree) = analyze(client, tree).await? else {
        return Err("no tree".to_string());
    };
    let lines = tree.tree_string.lines().skip(1);
    let lines = lines.map(|line| line.trim_start_matches([' ', '|', '-']));
    let tree = lines
        .map(|line| line.replace(" (nullable = true)", ""))
        .collect::<Vec<_>>()
        .join(", ");
    Ok((tree, client.rows(to).await?.join(" ")))
}

const ROW: &str = "SELECT 1 a, 'x' b, 1L c, 1.5D d, date'2024-01-02' e, struct(1 x, 'q' y) s, \
                   array(1, 2) r, map('k', 1) m, cast(NULL AS INT) n, 1.25 dec";

#[tokio::test]
async fn a_query_takes_a_schema() {
    with_client(|mut client| async move {
        let client = &mut client;
        client.run(&["SET spark.sql.session.timeZone = UTC"]).await;
        for (schema, tree, rows) in [
            ("c string, A long", "c: string, A: long", "1|1"),
            (
                "b string, a int, a int",
                "b: string, a: integer, a: integer",
                "x|1|1",
            ),
            (
                "a decimal(9,0), dec decimal(3,1)",
                "a: decimal(9,0), dec: decimal(3,1)",
                "1|1.3",
            ),
            ("e timestamp_ntz", "e: timestamp_ntz", "2024-01-02T00:00:00"),
            ("a int not null", "a: integer (nullable = false)", "1"),
            // A column that the query lacks is NULL.
            ("zz int, n long", "zz: integer, n: long", "NULL|NULL"),
            (
                "s struct<y: string, X: long, zz: int>",
                "s: struct, y: string, X: long, zz: integer",
                "{y: q, X: 1, zz: NULL}",
            ),
            (
                "r array<string>, m map<string, long>",
                "r: array, element: string (containsNull = true), m: map, key: string, \
                 value: long (valueContainsNull = true)",
                "[1, 2]|{k: 1}",
            ),
        ] {
            let found = to(client, ROW, schema).await;
            let expected = (tree.to_string(), rows.to_string());
            assert_eq!(found, Ok(expected), "{schema}");
        }
        let two = "SELECT 1 a, 2 A";
        let nulls = "SELECT array(1, NULL) r, map('k', cast(NULL AS INT)) m";
        for (input, schema, error) in [
            (
                ROW,
                "b int",
                "[INVALID_COLUMN_OR_FIELD_DATA_TYPE] Column or field `b` is of type \"STRING\" \
                 while it's required to be \"INT\".",
            ),
            (
                ROW,
                "s struct<x: boolean>",
                "Column or field `s`.`x` is of type \"INT\" while it's required to be \"BOOLEAN\".",
            ),
            (ROW, "r string", "[INVALID_COLUMN_OR_FIELD_DATA_TYPE]"),
            (
                ROW,
                "n int not null",
                "[NULLABLE_COLUMN_OR_FIELD] Column or field `n` is nullable while it's required \
                 to be non-nullable.",
            ),
            (
                ROW,
                "zz int not null",
                "[UNRESOLVED_COLUMN.WITH_SUGGESTION]",
            ),
            (
                ROW,
                "s struct<zz: int not null>",
                "[UNRESOLVED_FIELD.WITH_SUGGESTION] A field with name `zz` cannot be resolved \
                 with the struct-type column `s`.",
            ),
            (
                two,
                "a int",
                "[AMBIGUOUS_COLUMN_OR_FIELD] Column or field `a` is ambiguous and has 2 matches.",
            ),
            (
                nulls,
                r#"{"type":"struct","fields":[{"name":"r","type":{"type":"array",
                "elementType":"integer","containsNull":false}}]}"#,
                "[NOT_NULL_CONSTRAINT_VIOLATION.ARRAY_ELEMENT]",
            ),
            (
                nulls,
                r#"{"type":"struct","fields":[{"name":"m","type":{"type":"map",
                "keyType":"string","valueType":"integer","valueContainsNull":false}}]}"#,
                "[NOT_NULL_CONSTRAINT_VIOLATION.MAP_VALUE]",
            ),
            ("SELECT 300 a", "a tinyint", "[CAST_OVERFLOW]"),
        ] {
            let message = to(client, input, schema).await.unwrap_err();
            assert!(message.contains(error), "{schema}: {message}");
        }
    })
    .await;
}

#[tokio::test]
async fn texts_name_types() {
    with_client(|mut client| async move {
        let client = &mut client;
        for (text, expected) in [
            ("variant", Kind::Variant(Default::default())),
            (
                "char(3)",
                Kind::Char(sc::data_type::Char {
                    length: 3,
                    ..Default::default()
                }),
            ),
            (
                "geometry(4326)",
                Kind::Geometry(sc::data_type::Geometry {
                    srid: 4326,
                    ..Default::default()
                }),
            ),
            ("", Kind::Struct(Default::default())),
        ] {
            let ddl_string = text.to_string();
            let parsed = analyze(client, Analyze::DdlParse(DdlParse { ddl_string })).await;
            let Ok(Analyzed::DdlParse(parsed)) = parsed else {
                unreachable!("{text}: {parsed:?}");
            };
            assert_eq!(parsed.parsed.unwrap().kind, Some(expected), "{text}");
        }
        let json_string = r#"{"type":"struct","fields":[
            {"name":"a","type":"void","nullable":true,"metadata":{"k":1}},
            {"name":"b c","type":"short","nullable":false,"metadata":{"comment":"d"}}]}"#;
        let json_string = json_string.to_string();
        let ddl = analyze(client, Analyze::JsonToDdl(JsonToDdl { json_string })).await;
        let Ok(Analyzed::JsonToDdl(ddl)) = ddl else {
            unreachable!("{ddl:?}");
        };
        assert_eq!(ddl.ddl_string, "a VOID,`b c` SMALLINT NOT NULL COMMENT 'd'");
    })
    .await;
}
