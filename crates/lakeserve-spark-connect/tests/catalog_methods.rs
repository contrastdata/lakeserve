//! The methods of `spark.catalog` that change or describe one object. The expected answers are
//! those of Spark 4.2.
#![expect(clippy::unwrap_used)]

mod dataframe;

use dataframe::{Client, relation, sql, with_client};
use lakeserve_spark_connect::spark::connect as sc;
use lakeserve_spark_connect::spark::connect::catalog::CatType;
use lakeserve_spark_connect::spark::connect::relation::RelType;

async fn call(client: &mut Client, method: CatType) -> Result<Vec<String>, String> {
    let catalog = sc::Catalog {
        cat_type: Some(method),
    };
    client.rows(relation(RelType::Catalog(catalog))).await
}

async fn exists(client: &mut Client, table: &str) -> bool {
    let method = CatType::TableExists(sc::TableExists {
        table_name: table.to_string(),
        db_name: None,
    });
    call(client, method).await.unwrap() == ["true"]
}

fn drop_table(name: &str, if_exists: bool) -> CatType {
    CatType::DropTable(sc::DropTable {
        table_name: name.to_string(),
        if_exists,
        purge: false,
    })
}

fn drop_view(name: &str, if_exists: bool) -> CatType {
    CatType::DropView(sc::DropView {
        view_name: name.to_string(),
        if_exists,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tables_and_views() {
    with_client(|mut client| async move {
        let client = &mut client;
        let setup = [
            "CREATE TABLE t (a INT, b STRING) USING parquet TBLPROPERTIES ('b.k' = 'v', 'a' = '2')",
            "INSERT INTO t VALUES (1, 'x')",
            "CREATE VIEW v AS SELECT a FROM t",
        ];
        client.run(&setup).await;

        let properties = CatType::GetTableProperties(sc::GetTableProperties {
            table_name: "`t`".to_string(),
        });
        let properties = call(client, properties).await.unwrap();
        assert!(properties.contains(&"a|2".to_string()), "{properties:?}");
        assert!(properties.contains(&"b.k|v".to_string()), "{properties:?}");

        let create = |as_serde| {
            CatType::GetCreateTableString(sc::GetCreateTableString {
                table_name: "default.t".to_string(),
                as_serde,
            })
        };
        let create_string = call(client, create(false)).await.unwrap().join("\n");
        assert!(
            create_string.starts_with("CREATE TABLE "),
            "{create_string}"
        );
        assert!(call(client, create(true)).await.is_err());

        let analyze = CatType::AnalyzeTable(sc::AnalyzeTable {
            table_name: "t".to_string(),
            no_scan: true,
        });
        call(client, analyze).await.unwrap();
        let truncate = CatType::TruncateTable(sc::TruncateTable {
            table_name: "t".to_string(),
        });
        call(client, truncate).await.unwrap();
        let count = client.rows(sql("SELECT count(*) FROM t")).await.unwrap();
        assert_eq!(count, ["0"]);

        assert!(call(client, drop_view("t", false)).await.is_err());
        assert!(exists(client, "t").await);
        call(client, drop_view("v", false)).await.unwrap();
        assert!(!exists(client, "v").await);
        call(client, drop_table("default.t", false)).await.unwrap();
        assert!(!exists(client, "t").await);
        for missing in [drop_table("t", false), drop_view("v", false)] {
            assert!(call(client, missing).await.is_err());
        }
        call(client, drop_table("t", true)).await.unwrap();
        call(client, drop_view("v", true)).await.unwrap();
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn databases() {
    with_client(|mut client| async move {
        let client = &mut client;
        let create = |if_not_exists| {
            let properties = [("comment", "hi"), ("k", "v")];
            CatType::CreateDatabase(sc::CreateDatabase {
                db_name: "`my db`".to_string(),
                if_not_exists,
                properties: properties
                    .map(|(key, value)| (key.to_string(), value.to_string()))
                    .into(),
            })
        };
        let drop = |if_exists, cascade| {
            CatType::DropDatabase(sc::DropDatabase {
                db_name: "`my db`".to_string(),
                if_exists,
                cascade,
            })
        };
        call(client, create(false)).await.unwrap();
        call(client, create(true)).await.unwrap();
        assert!(call(client, create(false)).await.is_err());
        let description = sql("DESCRIBE DATABASE EXTENDED `my db`");
        let description = client.rows(description).await.unwrap().join("\n");
        assert!(description.contains("|hi"), "{description}");
        assert!(description.contains("(k,v)"), "{description}");
        assert!(!description.contains("comment,"), "{description}");

        client
            .run(&["CREATE TABLE `my db`.t (a INT) USING parquet"])
            .await;
        let error = call(client, drop(false, false)).await.unwrap_err();
        assert!(error.contains("[SCHEMA_NOT_EMPTY]"), "{error}");
        call(client, drop(false, true)).await.unwrap();
        call(client, drop(true, false)).await.unwrap();
        assert!(call(client, drop(false, false)).await.is_err());
    })
    .await;
}

/// `spark.catalog.createTable(name, path, source)`, which needs no schema.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_of_files_has_their_columns() {
    with_client(|mut client| async move {
        let client = &mut client;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data").display().to_string();
        let files = format!("INSERT OVERWRITE DIRECTORY '{path}' USING parquet SELECT 1 a, 'x' b");
        client.run(&[files.as_str()]).await;
        let create = CatType::CreateTable(sc::CreateTable {
            table_name: "of_files".to_string(),
            path: Some(path),
            source: Some("parquet".to_string()),
            ..Default::default()
        });
        call(client, create).await.unwrap();
        let rows = client.rows(sql("SELECT a, b FROM of_files")).await;
        assert_eq!(rows.unwrap(), ["1|x"]);
    })
    .await;
}
