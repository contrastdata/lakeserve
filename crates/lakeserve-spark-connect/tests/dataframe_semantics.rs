//! `sameSemantics`, `semanticHash`, `cache`, `storageLevel` and the metadata of the `schema` of
//! DataFrames. The expected answers
//! are those of Spark 4.2 unless a comment says otherwise.
#![expect(clippy::unwrap_used)]

mod dataframe;

use dataframe::{Client, relation, sql, with_client};
use lakeserve_spark_connect::spark::connect as sc;
use lakeserve_spark_connect::spark::connect::analyze_plan_request::{
    Analyze, GetStorageLevel, Persist, SameSemantics, Schema, SemanticHash, Unpersist,
};
use lakeserve_spark_connect::spark::connect::analyze_plan_response::Result as Analyzed;
use lakeserve_spark_connect::spark::connect::expression::{Alias, ExprType, ExpressionString};
use lakeserve_spark_connect::spark::connect::relation::RelType;

/// The levels by their names in Spark.
const LEVELS: [(&str, [bool; 4]); 4] = [
    ("NONE", [false, false, false, false]),
    ("MEMORY_AND_DISK", [true, true, false, true]),
    ("MEMORY_ONLY", [false, true, false, true]),
    ("DISK_ONLY", [true, false, false, false]),
];

fn plan(relation: sc::Relation) -> Option<sc::Plan> {
    Some(sc::Plan {
        op_type: Some(sc::plan::OpType::Root(relation)),
    })
}

fn table(name: &str) -> sc::Relation {
    relation(RelType::Read(sc::Read {
        is_streaming: false,
        read_type: Some(sc::read::ReadType::NamedTable(sc::read::NamedTable {
            unparsed_identifier: name.to_string(),
            options: Default::default(),
        })),
    }))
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

async fn same(client: &mut Client, target: &sc::Relation, other: &sc::Relation) -> bool {
    let request = Analyze::SameSemantics(SameSemantics {
        target_plan: plan(target.clone()),
        other_plan: plan(other.clone()),
    });
    match analyze(client, request).await.unwrap() {
        Analyzed::SameSemantics(same) => same.result,
        other => unreachable!("{other:?}"),
    }
}

async fn hash(client: &mut Client, relation: &sc::Relation) -> i32 {
    let request = Analyze::SemanticHash(SemanticHash {
        plan: plan(relation.clone()),
    });
    match analyze(client, request).await.unwrap() {
        Analyzed::SemanticHash(hash) => hash.result,
        other => unreachable!("{other:?}"),
    }
}

async fn level(client: &mut Client, relation: &sc::Relation) -> &'static str {
    let request = Analyze::GetStorageLevel(GetStorageLevel {
        relation: Some(relation.clone()),
    });
    let level = match analyze(client, request).await.unwrap() {
        Analyzed::GetStorageLevel(level) => level.storage_level.unwrap(),
        other => unreachable!("{other:?}"),
    };
    assert_eq!(level.replication, 1);
    let level = [
        level.use_disk,
        level.use_memory,
        level.use_off_heap,
        level.deserialized,
    ];
    LEVELS.iter().find(|(_, known)| *known == level).unwrap().0
}

async fn persist(client: &mut Client, relation: &sc::Relation, level: Option<&str>) {
    let level = level.map(|name| {
        let (_, level) = LEVELS.iter().find(|(known, _)| *known == name).unwrap();
        let [use_disk, use_memory, use_off_heap, deserialized] = *level;
        sc::StorageLevel {
            use_disk,
            use_memory,
            use_off_heap,
            deserialized,
            replication: 1,
        }
    });
    let request = Analyze::Persist(Persist {
        relation: Some(relation.clone()),
        storage_level: level,
    });
    analyze(client, request).await.unwrap();
}

async fn unpersist(client: &mut Client, relation: &sc::Relation) {
    let request = Analyze::Unpersist(Unpersist {
        relation: Some(relation.clone()),
        blocking: None,
    });
    analyze(client, request).await.unwrap();
}

#[tokio::test]
async fn queries_with_the_same_rows_have_the_same_semantics() {
    with_client(|mut client| async move {
        let client = &mut client;
        let directory = tempfile::tempdir().unwrap();
        let [a, b] = ["a", "b"].map(|name| directory.path().join(name).display().to_string());
        for path in [&a, &b] {
            let write = format!("INSERT OVERWRITE DIRECTORY '{path}' USING parquet SELECT 1 AS id");
            client.run(&[&write]).await;
        }
        let view = "CREATE TEMPORARY VIEW v AS SELECT id, id * 2 AS x FROM range(5)";
        client.run(&[view]).await;
        let [a, b] = [a, b].map(|path| format!("SELECT * FROM parquet.`{path}`"));
        let mut wrong = vec![];
        for (left, right, expected) in [
            ("SELECT id FROM range(9)", "SELECT id FROM range(9)", true),
            ("SELECT id FROM range(9)", "SELECT id FROM range(8)", false),
            // The names of the columns do not matter.
            (
                "SELECT id AS a FROM range(9)",
                "SELECT id AS b FROM range(9)",
                true,
            ),
            // Spark says true.
            (
                "SELECT id + 1 FROM range(9)",
                "SELECT 1 + id FROM range(9)",
                false,
            ),
            (
                "SELECT id + 1 FROM range(9)",
                "SELECT id + 2 FROM range(9)",
                false,
            ),
            (
                "SELECT id FROM range(9) WHERE id > 3",
                "SELECT id FROM range(9) WHERE 3 < id",
                true,
            ),
            ("SELECT * FROM v", "TABLE v", true),
            (
                "SELECT * FROM v",
                "SELECT id, id * 2 AS x FROM range(5)",
                true,
            ),
            ("SELECT 1", "SELECT 1L", false),
            (
                "SELECT id FROM range(9) ORDER BY id",
                "SELECT id FROM range(9) ORDER BY id DESC",
                false,
            ),
            (
                "SELECT rand(1) FROM range(9)",
                "SELECT rand(1) FROM range(9)",
                true,
            ),
            (
                "SELECT rand(1) FROM range(9)",
                "SELECT rand(2) FROM range(9)",
                false,
            ),
            ("SELECT now()", "SELECT now()", true),
            (&a, &a, true),
            (&a, &b, false),
        ] {
            let relations = [sql(left), sql(right)];
            let [l, r] = &relations;
            let hashes = [hash(client, l).await, hash(client, r).await];
            if same(client, l, r).await != expected || (hashes[0] == hashes[1]) != expected {
                wrong.push(format!("{left}, {right}: not {expected}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        // Spark says that this query is not the same as itself.
        let uuid = sql("SELECT uuid()");
        assert!(same(client, &uuid, &uuid).await);
        assert!(!same(client, &uuid, &sql("SELECT uuid() AS x")).await);

        let error = analyze(
            client,
            Analyze::SemanticHash(SemanticHash {
                plan: plan(table("nope")),
            }),
        );
        let error = error.await.unwrap_err();
        assert!(error.contains("nope"), "{error}");
    })
    .await;
}

#[tokio::test]
async fn cached_queries_have_a_storage_level() {
    with_client(|mut client| async move {
        let client = &mut client;
        let query = sql("SELECT id FROM range(77)");
        assert_eq!(level(client, &query).await, "NONE");
        persist(client, &query, None).await;
        assert_eq!(level(client, &query).await, "MEMORY_AND_DISK");
        let same_rows = sql("SELECT id AS other FROM range(77)");
        assert_eq!(level(client, &same_rows).await, "MEMORY_AND_DISK");
        let other = sql("SELECT id FROM range(78)");
        assert_eq!(level(client, &other).await, "NONE");
        // What is cached keeps its level.
        persist(client, &query, Some("DISK_ONLY")).await;
        assert_eq!(level(client, &query).await, "MEMORY_AND_DISK");
        unpersist(client, &same_rows).await;
        assert_eq!(level(client, &query).await, "NONE");
        persist(client, &query, Some("DISK_ONLY")).await;
        assert_eq!(level(client, &query).await, "DISK_ONLY");
        client.run(&["CLEAR CACHE"]).await;
        assert_eq!(level(client, &query).await, "NONE");
    })
    .await;
}

#[tokio::test]
async fn cached_tables_have_a_storage_level() {
    with_client(|mut client| async move {
        let client = &mut client;
        let view = "CREATE TEMPORARY VIEW v AS SELECT id FROM range(5)";
        client.run(&[view, "CACHE TABLE v"]).await;
        let v = table("v");
        assert_eq!(level(client, &v).await, "MEMORY_AND_DISK");
        client.run(&["UNCACHE TABLE v"]).await;
        assert_eq!(level(client, &v).await, "NONE");
        let cache = "CACHE TABLE v OPTIONS ('storageLevel' = 'MEMORY_ONLY')";
        client.run(&[cache]).await;
        assert_eq!(level(client, &v).await, "MEMORY_ONLY");
        unpersist(client, &v).await;
        assert_eq!(level(client, &v).await, "NONE");
    })
    .await;
}

/// The metadata of each column of `input`, as JSON.
async fn metadata(client: &mut Client, input: sc::Relation) -> Vec<String> {
    let request = Analyze::Schema(Schema { plan: plan(input) });
    let schema = match analyze(client, request).await.unwrap() {
        Analyzed::Schema(schema) => schema.schema.unwrap(),
        other => unreachable!("{other:?}"),
    };
    let Some(sc::data_type::Kind::Struct(columns)) = schema.kind else {
        unreachable!("the schema of a DataFrame is a struct");
    };
    let metadata = columns.fields.into_iter().map(|field| field.metadata);
    metadata.map(Option::unwrap_or_default).collect()
}

/// `input.select(name, (name + 1).alias("next"))`, where `name` has the metadata `metadata`.
fn with_metadata(input: sc::Relation, name: &str, metadata: &str) -> sc::Relation {
    let text = |expression: String| sc::Expression {
        common: None,
        expr_type: Some(ExprType::ExpressionString(ExpressionString { expression })),
    };
    let named = Alias {
        expr: Some(Box::new(text(name.to_string()))),
        name: vec![name.to_string()],
        metadata: Some(metadata.to_string()),
    };
    let named = sc::Expression {
        common: None,
        expr_type: Some(ExprType::Alias(Box::new(named))),
    };
    relation(RelType::Project(Box::new(sc::Project {
        input: Some(Box::new(input)),
        expressions: vec![named, text(format!("{name} + 1 AS next"))],
    })))
}

#[tokio::test]
async fn schemas_have_the_metadata_of_their_columns() {
    with_client(|mut client| async move {
        client
            .run(&["CREATE TABLE commented (id INT COMMENT 'the id', n STRING)"])
            .await;
        let comment = r#"{"comment":"the id"}"#;
        let query = sql("SELECT id AS z, n, id + 1 AS i FROM commented WHERE id > 1");
        let found = metadata(&mut client, query).await;
        assert_eq!(found, [comment, "", ""]);
        let query = with_metadata(table("commented"), "id", r#"{"k":1}"#);
        let found = metadata(&mut client, query).await;
        assert_eq!(found, [r#"{"k":1}"#, ""]);
        let query = with_metadata(table("commented"), "n", r#"{"comment":"a name"}"#);
        let found = metadata(&mut client, query).await;
        assert_eq!(found, [r#"{"comment":"a name"}"#, ""]);
    })
    .await;
}
