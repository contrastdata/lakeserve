use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::datatypes::DataType;
use lakeserve_catalog::credentials::{EmptyCatalogCredentials, FileCatalogCredentials};
use lakeserve_catalog::lakehouse::{ResolveLakehouseTableRequest, TableAccessPurpose};
use lakeserve_catalog::provider::CreateTablePhase;
use lakeserve_common::spec;
use lakeserve_common_datafusion::catalog::{
    CatalogProviderId, CatalogTableColumnIdentity, CatalogTableIdentity, CommitAuthority,
    LakehouseAuthority, LakehouseExecutionContext, LakehouseFormat, LakehouseOperation,
    MetadataPointerAuthority, TableLifecycle,
};
use tempfile::TempDir;
use wiremock::matchers::{
    body_json, header, header_regex, method, path, query_param, query_param_is_missing,
};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

use super::lifecycle::table_definition;
use super::*;

struct TestContext {
    name: String,
    server: MockServer,
    catalog: IcebergRestCatalogProvider,
}

impl TestContext {
    async fn new(name: Option<&str>) -> Self {
        Self::with_config(
            name,
            serde_json::json!({
                "overrides": {
                    "warehouse": "s3://iceberg-catalog"
                },
                "defaults": {},
                "endpoints": [
                    "GET /v1/{prefix}/namespaces",
                    "POST /v1/{prefix}/namespaces",
                    "GET /v1/{prefix}/namespaces/{namespace}",
                    "DELETE /v1/{prefix}/namespaces/{namespace}",
                    "GET /v1/{prefix}/namespaces/{namespace}/tables",
                    "POST /v1/{prefix}/namespaces/{namespace}/tables",
                    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                    "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                    V1_LIST_VIEWS,
                    V1_CREATE_VIEW,
                    V1_LOAD_VIEW,
                    V1_DELETE_VIEW
                ]
            }),
        )
        .await
    }

    async fn with_config(name: Option<&str>, config: serde_json::Value) -> Self {
        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(config))
            .mount(&server)
            .await;

        let name_str = name.unwrap_or("");
        let props = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]);
        let catalog =
            IcebergRestCatalogProvider::try_new(name_str.to_string(), test_options(props)).unwrap();

        Self {
            name: name_str.to_string(),
            server,
            catalog,
        }
    }

    fn path(&self, suffix: &str) -> String {
        format!("/v1{suffix}")
    }

    async fn mock_get_json(&self, path_str: &str, response: serde_json::Value) {
        Mock::given(method("GET"))
            .and(path(path_str))
            .respond_with(ResponseTemplate::new(200).set_body_json(response))
            .mount(&self.server)
            .await;
    }

    async fn mock_post_json(&self, path_str: &str, response: serde_json::Value) {
        Mock::given(method("POST"))
            .and(path(path_str))
            .respond_with(ResponseTemplate::new(200).set_body_json(response))
            .mount(&self.server)
            .await;
    }

    async fn mock_delete(&self, path_str: &str) {
        Mock::given(method("DELETE"))
            .and(path(path_str))
            .respond_with(ResponseTemplate::new(204))
            .mount(&self.server)
            .await;
    }

    async fn mock_delete_404(&self, path_str: &str, error_type: &str, message: &str) {
        Mock::given(method("DELETE"))
            .and(path(path_str))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": message,
                    "type": error_type,
                    "code": 404
                }
            })))
            .mount(&self.server)
            .await;
    }

    async fn commit_table(&self) -> CatalogResult<LakehouseCommitOutcome> {
        self.commit_with_deadline(None).await
    }

    async fn commit_with_deadline(
        &self,
        publish_deadline: Option<PublishDeadline>,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let mut context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId(self.name.clone()),
            vec![self.name.clone(), "db1".to_string(), "table1".to_string()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some("s3://bucket/table".to_string()),
            },
            LakehouseOperation::Write,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        context.publish_deadline = publish_deadline;
        self.catalog
            .commit_lakehouse_table(
                &namespace,
                "table1",
                LakehouseCommitRequest {
                    context,
                    format: "iceberg".to_string(),
                    requirements: vec![],
                    updates: vec![],
                    expected_local_metadata_location: None,
                    metadata_location_only: false,
                    payload: None,
                },
            )
            .await
    }
}

fn test_options(properties: HashMap<String, String>) -> IcebergRestCatalogOptions {
    IcebergRestCatalogOptions {
        credentials: Arc::new(EmptyCatalogCredentials),
        properties,
        sigv4: None,
        table_state: TableStateOptions::default(),
        metadata_files: None,
        warehouse_location: None,
        gzip: true,
        vended_credentials: true,
    }
}

fn simple_create_table_options() -> CreateTableOptions {
    CreateTableOptions {
        columns: vec![CreateTableColumnOptions {
            name: "id".to_string(),
            data_type: DataType::Int64,
            type_metadata: Default::default(),
            nullable: false,
            comment: None,
            default: None,
            generated_always_as: None,
            identity: None,
        }],
        comment: None,
        constraints: vec![],
        location: None,
        format: "iceberg".to_string(),
        partition_by: vec![],
        sort_by: vec![],
        bucket_by: None,
        mode: spec::CreateTableMode::Create,
        properties: vec![],
        is_external: false,
        phase: CreateTablePhase::BeforeCommit,
        publish_deadline: None,
    }
}

#[test]
fn a_variant_column_is_created_as_iceberg_variant() -> CatalogResult<()> {
    // As the plan resolves VARIANT: a struct of the value and the marked metadata.
    let variant = DataType::Struct(
        vec![
            Field::new("value", DataType::Binary, false),
            lakeserve_common_datafusion::variant::variant_metadata_field(DataType::Binary, false),
        ]
        .into(),
    );
    let columns = [("id", DataType::Int64), ("v", variant)].map(|(name, data_type)| {
        CreateTableColumnOptions {
            name: name.to_string(),
            data_type,
            type_metadata: Default::default(),
            nullable: true,
            comment: None,
            default: None,
            generated_always_as: None,
            identity: None,
        }
    });
    let fields = columns_to_nested_fields(&columns)?;
    let types = fields
        .iter()
        .map(|field| field.field_type.as_ref().clone())
        .collect::<Vec<_>>();
    assert_eq!(
        types,
        [
            Type::Primitive(lakeserve_iceberg::PrimitiveType::Long),
            Type::Primitive(lakeserve_iceberg::PrimitiveType::Variant),
        ]
    );
    Ok(())
}

#[test]
fn create_table_rejects_the_column_features_iceberg_tables_do_not_keep() {
    type Feature = fn(&mut CreateTableColumnOptions);
    let features: [(&str, Feature); 3] = [
        ("column DEFAULT", |column| {
            column.default = Some("7".to_string())
        }),
        ("generated columns", |column| {
            column.generated_always_as = Some("id + 1".to_string())
        }),
        ("identity columns", |column| {
            column.identity = Some(CatalogTableColumnIdentity {
                start: 1,
                step: 1,
                allow_explicit_insert: false,
                high_water_mark: None,
            })
        }),
    ];
    for version in ["2", "3"] {
        for (feature, set) in features {
            let mut options = simple_create_table_options();
            options.properties = vec![("format-version".to_string(), version.to_string())];
            set(&mut options.columns[0]);
            let definition =
                table_definition(&options, "s3://bucket/table".to_string()).map(|_| ());
            let request = create_table_request("table", options).map(|_| ());
            for result in [definition, request] {
                let Err(CatalogError::NotSupported(message)) = result else {
                    panic!("{feature} in a v{version} table: {result:?}");
                };
                assert_eq!(
                    message,
                    format!("{feature} in Iceberg CREATE TABLE: column 'id'")
                );
            }
        }
    }
}

fn create_table_response_with_access_session_hints() -> serde_json::Value {
    serde_json::json!({
        "metadata-location": "s3://bucket/table/metadata/v1.metadata.json",
        "metadata": {
            "format-version": 2,
            "table-uuid": "12345678-1234-1234-1234-123456789012",
            "location": "s3://bucket/table",
            "current-schema-id": 0,
            "schemas": [
                {
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [
                        {
                            "id": 1,
                            "name": "id",
                            "required": true,
                            "type": "long"
                        }
                    ]
                }
            ]
        },
        "config": {
            "s3.remote-signing-enabled": "true"
        },
        "storage-credentials": [
            {
                "prefix": "s3://bucket/table",
                "config": {
                    "s3.access-key-id": "AKIA-SECRET",
                    "s3.secret-access-key": "storage-secret"
                }
            }
        ]
    })
}

fn create_table_response_with_server_side_scan_planning() -> serde_json::Value {
    let mut result = create_table_response_with_access_session_hints();
    result["config"]["scan-planning-mode"] = serde_json::json!("server");
    result
}

async fn load_merged_test_config(
    defaults: HashMap<String, String>,
    mut client_props: HashMap<String, String>,
    overrides: HashMap<String, String>,
    expected_config_warehouse: Option<&str>,
) -> CatalogConfig<'static> {
    let server = MockServer::start().await;
    let response = ResponseTemplate::new(200).set_body_json(serde_json::json!({
        "defaults": defaults,
        "overrides": overrides
    }));

    if let Some(warehouse) = expected_config_warehouse {
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .and(query_param("warehouse", warehouse))
            .respond_with(response)
            .expect(1)
            .mount(&server)
            .await;
    } else {
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .and(query_param_is_missing("warehouse"))
            .respond_with(response)
            .expect(1)
            .mount(&server)
            .await;
    }

    client_props
        .entry(REST_CATALOG_PROP_URI.to_string())
        .or_insert_with(|| server.uri());

    let catalog =
        IcebergRestCatalogProvider::try_new("test".to_string(), test_options(client_props))
            .unwrap();

    let config = catalog.resolved_catalog_config().await.unwrap();
    config.clone()
}

#[tokio::test]
async fn test_catalog_config_merge_precedence_for_properties() {
    let key = "rest-page-size".to_string();

    let config = load_merged_test_config(
        HashMap::from([(key.clone(), "defaults".to_string())]),
        HashMap::new(),
        HashMap::new(),
        None,
    )
    .await;
    assert_eq!(
        config.properties.get(&key).map(String::as_str),
        Some("defaults")
    );

    let config = load_merged_test_config(
        HashMap::from([(key.clone(), "defaults".to_string())]),
        HashMap::from([(key.clone(), "client".to_string())]),
        HashMap::new(),
        None,
    )
    .await;
    assert_eq!(
        config.properties.get(&key).map(String::as_str),
        Some("client")
    );

    let config = load_merged_test_config(
        HashMap::from([(key.clone(), "defaults".to_string())]),
        HashMap::from([(key.clone(), "client".to_string())]),
        HashMap::from([(key.clone(), "overrides".to_string())]),
        None,
    )
    .await;
    assert_eq!(
        config.properties.get(&key).map(String::as_str),
        Some("overrides")
    );
}

#[tokio::test]
async fn test_uri_merge_matrix() {
    let config = load_merged_test_config(
        HashMap::from([(
            REST_CATALOG_PROP_URI.to_string(),
            "http://default.example".to_string(),
        )]),
        HashMap::new(),
        HashMap::new(),
        None,
    )
    .await;
    assert_ne!(config.uri().as_deref(), Some("http://default.example"));

    let config = load_merged_test_config(
        HashMap::new(),
        HashMap::new(),
        HashMap::from([(
            REST_CATALOG_PROP_URI.to_string(),
            "http://server.example".to_string(),
        )]),
        None,
    )
    .await;
    assert_eq!(config.uri().as_deref(), Some("http://server.example"));
}

#[tokio::test]
async fn test_warehouse_merge_matrix() {
    let config =
        load_merged_test_config(HashMap::new(), HashMap::new(), HashMap::new(), None).await;
    assert_eq!(config.warehouse(), None);

    let config = load_merged_test_config(
        HashMap::from([(
            REST_CATALOG_PROP_WAREHOUSE.to_string(),
            "s3://default/warehouse".to_string(),
        )]),
        HashMap::new(),
        HashMap::new(),
        None,
    )
    .await;
    assert_eq!(
        config.warehouse().as_deref(),
        Some("s3://default/warehouse")
    );

    let config = load_merged_test_config(
        HashMap::from([(
            REST_CATALOG_PROP_WAREHOUSE.to_string(),
            "s3://default/warehouse".to_string(),
        )]),
        HashMap::from([(
            REST_CATALOG_PROP_WAREHOUSE.to_string(),
            "s3://client/warehouse".to_string(),
        )]),
        HashMap::new(),
        Some("s3://client/warehouse"),
    )
    .await;
    assert_eq!(config.warehouse().as_deref(), Some("s3://client/warehouse"));

    let config = load_merged_test_config(
        HashMap::from([(
            REST_CATALOG_PROP_WAREHOUSE.to_string(),
            "s3://default/warehouse".to_string(),
        )]),
        HashMap::from([(
            REST_CATALOG_PROP_WAREHOUSE.to_string(),
            "s3://client/warehouse".to_string(),
        )]),
        HashMap::from([(
            REST_CATALOG_PROP_WAREHOUSE.to_string(),
            "s3://server/warehouse".to_string(),
        )]),
        Some("s3://client/warehouse"),
    )
    .await;
    assert_eq!(config.warehouse().as_deref(), Some("s3://server/warehouse"));
}

#[tokio::test]
async fn test_prefix_merge_matrix() {
    let config =
        load_merged_test_config(HashMap::new(), HashMap::new(), HashMap::new(), None).await;
    assert_eq!(config.prefix(), None);

    let config = load_merged_test_config(
        HashMap::from([(
            REST_CATALOG_PROP_PREFIX.to_string(),
            "default_prefix".to_string(),
        )]),
        HashMap::new(),
        HashMap::new(),
        None,
    )
    .await;
    assert_eq!(config.prefix().as_deref(), Some("default_prefix"));

    let config = load_merged_test_config(
        HashMap::from([(
            REST_CATALOG_PROP_PREFIX.to_string(),
            "default_prefix".to_string(),
        )]),
        HashMap::from([(
            REST_CATALOG_PROP_PREFIX.to_string(),
            "client_prefix".to_string(),
        )]),
        HashMap::new(),
        None,
    )
    .await;
    assert_eq!(config.prefix().as_deref(), Some("client_prefix"));

    let config = load_merged_test_config(
        HashMap::from([(
            REST_CATALOG_PROP_PREFIX.to_string(),
            "default_prefix".to_string(),
        )]),
        HashMap::from([(
            REST_CATALOG_PROP_PREFIX.to_string(),
            "client_prefix".to_string(),
        )]),
        HashMap::from([(
            REST_CATALOG_PROP_PREFIX.to_string(),
            "server_prefix".to_string(),
        )]),
        None,
    )
    .await;
    assert_eq!(config.prefix().as_deref(), Some("server_prefix"));

    let config = load_merged_test_config(
        HashMap::new(),
        HashMap::from([(
            REST_CATALOG_PROP_PREFIX.to_string(),
            "client_prefix".to_string(),
        )]),
        HashMap::from([(REST_CATALOG_PROP_PREFIX.to_string(), " ".to_string())]),
        None,
    )
    .await;
    assert_eq!(config.prefix(), None);
}

#[tokio::test]
async fn test_namespace_separator_merge_matrix() {
    let namespace = Namespace::try_from(vec!["accounting".to_string(), "tax".to_string()]).unwrap();

    let config =
        load_merged_test_config(HashMap::new(), HashMap::new(), HashMap::new(), None).await;
    assert_eq!(
        config.namespace_string(&namespace).unwrap(),
        "accounting\x1Ftax"
    );

    let config = load_merged_test_config(
        HashMap::from([(
            REST_CATALOG_PROP_NAMESPACE_SEPARATOR.to_string(),
            "/".to_string(),
        )]),
        HashMap::new(),
        HashMap::new(),
        None,
    )
    .await;
    assert_eq!(
        config.namespace_string(&namespace).unwrap(),
        "accounting/tax"
    );

    let config = load_merged_test_config(
        HashMap::from([(
            REST_CATALOG_PROP_NAMESPACE_SEPARATOR.to_string(),
            "/".to_string(),
        )]),
        HashMap::from([]),
        HashMap::new(),
        None,
    )
    .await;
    assert_eq!(
        config.namespace_string(&namespace).unwrap(),
        "accounting/tax"
    );

    let config = load_merged_test_config(
        HashMap::from([(
            REST_CATALOG_PROP_NAMESPACE_SEPARATOR.to_string(),
            "/".to_string(),
        )]),
        HashMap::from([]),
        HashMap::from([(
            REST_CATALOG_PROP_NAMESPACE_SEPARATOR.to_string(),
            "%7C".to_string(),
        )]),
        None,
    )
    .await;
    assert_eq!(
        config.namespace_string(&namespace).unwrap(),
        "accounting|tax"
    );

    let config = load_merged_test_config(
        HashMap::from([(
            REST_CATALOG_PROP_NAMESPACE_SEPARATOR.to_string(),
            "/".to_string(),
        )]),
        HashMap::from([]),
        HashMap::from([(
            REST_CATALOG_PROP_NAMESPACE_SEPARATOR.to_string(),
            " ".to_string(),
        )]),
        None,
    )
    .await;
    assert_eq!(
        config.namespace_string(&namespace).unwrap(),
        "accounting\x1Ftax"
    );
}

async fn test_list_databases_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;

    ctx.mock_get_json(
        &ctx.path("/namespaces"),
        serde_json::json!({
            "namespaces": [
                ["ns1", "ns11"],
                ["ns2"]
            ]
        }),
    )
    .await;

    let databases = ctx.catalog.list_databases(None).await.unwrap();

    assert_eq!(databases.len(), 2);
    assert_eq!(
        databases[0].database,
        vec!["ns1".to_string(), "ns11".to_string()]
    );
    assert_eq!(databases[1].database, vec!["ns2".to_string()]);
}

#[tokio::test]
async fn test_list_databases() {
    test_list_databases_impl(None).await;
    test_list_databases_impl(Some("test")).await;
}

async fn test_list_databases_parent_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;
    let ns_path = ctx.path("/namespaces");

    Mock::given(method("GET"))
        .and(path(ns_path.as_str()))
        .and(query_param_is_missing("parent"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "namespaces": [
                ["accounting"],
                ["engineering"]
            ]
        })))
        .mount(&ctx.server)
        .await;

    Mock::given(method("GET"))
        .and(path(ns_path.as_str()))
        .and(query_param("parent", "accounting"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "namespaces": [
                ["accounting", "tax"],
                ["accounting", "payroll"]
            ]
        })))
        .mount(&ctx.server)
        .await;

    Mock::given(method("GET"))
        .and(path(ns_path.as_str()))
        .and(query_param("parent", "engineering"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "namespaces": [
                ["engineering", "backend"],
                ["engineering", "frontend"]
            ]
        })))
        .mount(&ctx.server)
        .await;

    let top_level = ctx.catalog.list_databases(None).await.unwrap();
    assert_eq!(top_level.len(), 2);
    assert_eq!(top_level[0].database, vec!["accounting".to_string()]);
    assert_eq!(top_level[1].database, vec!["engineering".to_string()]);

    let accounting_prefix = Namespace::try_from(vec!["accounting".to_string()]).unwrap();
    let accounting_children = ctx
        .catalog
        .list_databases(Some(&accounting_prefix))
        .await
        .unwrap();
    assert_eq!(accounting_children.len(), 2);
    assert_eq!(
        accounting_children[0].database,
        vec!["accounting".to_string(), "tax".to_string()]
    );
    assert_eq!(
        accounting_children[1].database,
        vec!["accounting".to_string(), "payroll".to_string()]
    );

    let engineering_prefix = Namespace::try_from(vec!["engineering".to_string()]).unwrap();
    let engineering_children = ctx
        .catalog
        .list_databases(Some(&engineering_prefix))
        .await
        .unwrap();
    assert_eq!(engineering_children.len(), 2);
    assert_eq!(
        engineering_children[0].database,
        vec!["engineering".to_string(), "backend".to_string()]
    );
    assert_eq!(
        engineering_children[1].database,
        vec!["engineering".to_string(), "frontend".to_string()]
    );
}

#[tokio::test]
async fn test_list_databases_parent() {
    test_list_databases_parent_impl(None).await;
    test_list_databases_parent_impl(Some("test")).await;
}

async fn test_list_tables_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;

    ctx.mock_get_json(
        &ctx.path("/namespaces/ns1/tables"),
        serde_json::json!({
            "identifiers": [
                {
                    "namespace": ["ns1"],
                    "name": "table1"
                },
                {
                    "namespace": ["ns1"],
                    "name": "table2"
                }
            ]
        }),
    )
    .await;

    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();
    let tables = ctx.catalog.list_tables(&namespace).await.unwrap();

    assert_eq!(tables.len(), 2);
    assert_eq!(tables[0].name, "table1");
    assert_eq!(tables[1].name, "table2");

    assert!(matches!(tables[0].kind, TableKind::Table { .. }));
    assert!(matches!(tables[1].kind, TableKind::Table { .. }));
}

#[tokio::test]
async fn test_list_tables() {
    test_list_tables_impl(None).await;
    test_list_tables_impl(Some("test")).await;
}

async fn test_list_views_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;

    ctx.mock_get_json(
        &ctx.path("/namespaces/ns1/views"),
        serde_json::json!({
            "identifiers": [
                {
                    "namespace": ["ns1"],
                    "name": "view1"
                },
                {
                    "namespace": ["ns1"],
                    "name": "view2"
                }
            ]
        }),
    )
    .await;

    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();
    let views = ctx.catalog.list_views(&namespace).await.unwrap();

    assert_eq!(views.len(), 2);
    assert_eq!(views[0].name, "view1");
    assert_eq!(views[1].name, "view2");

    assert!(matches!(views[0].kind, TableKind::View { .. }));
    assert!(matches!(views[1].kind, TableKind::View { .. }));
}

#[tokio::test]
async fn test_list_views() {
    test_list_views_impl(None).await;
    test_list_views_impl(Some("test")).await;
}

#[tokio::test]
async fn test_list_views_unsupported_endpoint() {
    let ctx = TestContext::new(None).await;

    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/ns1/views")))
        .respond_with(ResponseTemplate::new(405))
        .mount(&ctx.server)
        .await;

    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();
    let error = ctx.catalog.list_views(&namespace).await.unwrap_err();

    assert!(matches!(error, CatalogError::NotSupported(_)));
}

/// Answers `GET path_str?pageToken=token` with `response`, once.
async fn mock_page(ctx: &TestContext, path_str: &str, token: &str, response: serde_json::Value) {
    Mock::given(method("GET"))
        .and(path(path_str))
        .and(query_param("pageToken", token))
        .respond_with(ResponseTemplate::new(200).set_body_json(response))
        .expect(1)
        .mount(&ctx.server)
        .await;
}

#[tokio::test]
async fn list_databases_follows_page_tokens() {
    let ctx = TestContext::new(Some("test")).await;
    let ns_path = ctx.path("/namespaces");
    for (token, child, next) in [("", "a", "p2"), ("p2", "b", "p3"), ("p3", "c", "")] {
        Mock::given(method("GET"))
            .and(path(ns_path.as_str()))
            .and(query_param("parent", "accounting"))
            .and(query_param("pageToken", token))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespaces": [["accounting", child]],
                "next-page-token": next
            })))
            .expect(1)
            .mount(&ctx.server)
            .await;
    }

    let parent = Namespace::try_from(vec!["accounting".to_string()]).unwrap();
    let databases = ctx.catalog.list_databases(Some(&parent)).await.unwrap();
    let databases: Vec<_> = databases.into_iter().map(|d| d.database).collect();
    assert_eq!(
        databases,
        ["a", "b", "c"].map(|child| vec!["accounting".to_string(), child.to_string()])
    );
}

#[tokio::test]
async fn list_tables_follows_page_tokens() {
    let ctx = TestContext::new(Some("test")).await;
    let tables_path = ctx.path("/namespaces/ns1/tables");
    for (token, table, next) in [
        ("", "t1", serde_json::json!("p2")),
        ("p2", "t2", serde_json::json!("p3")),
        ("p3", "t3", serde_json::Value::Null),
    ] {
        mock_page(
            &ctx,
            &tables_path,
            token,
            serde_json::json!({
                "identifiers": [{ "namespace": ["ns1"], "name": table }],
                "next-page-token": next
            }),
        )
        .await;
    }

    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();
    let tables = ctx.catalog.list_tables(&namespace).await.unwrap();
    let names: Vec<_> = tables.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(names, ["t1", "t2", "t3"]);
}

#[tokio::test]
async fn list_views_follows_page_tokens() {
    let ctx = TestContext::new(Some("test")).await;
    let views_path = ctx.path("/namespaces/ns1/views");
    for (token, view, next) in [
        ("", "v1", Some("p2")),
        ("p2", "v2", Some("p3")),
        ("p3", "v3", None),
    ] {
        let mut response = serde_json::json!({
            "identifiers": [{ "namespace": ["ns1"], "name": view }]
        });
        if let Some(next) = next {
            response["next-page-token"] = serde_json::json!(next);
        }
        mock_page(&ctx, &views_path, token, response).await;
    }

    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();
    let views = ctx.catalog.list_views(&namespace).await.unwrap();
    let names: Vec<_> = views.iter().map(|v| v.name.as_str()).collect();
    assert_eq!(names, ["v1", "v2", "v3"]);
}

#[tokio::test]
async fn a_listing_that_repeats_a_page_token_fails() {
    let ctx = TestContext::new(Some("test")).await;
    let tables_path = ctx.path("/namespaces/ns1/tables");
    // The third page points back at the second.
    for (token, table, next) in [("", "t1", "p2"), ("p2", "t2", "p3"), ("p3", "t3", "p2")] {
        mock_page(
            &ctx,
            &tables_path,
            token,
            serde_json::json!({
                "identifiers": [{ "namespace": ["ns1"], "name": table }],
                "next-page-token": next
            }),
        )
        .await;
    }

    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();
    let error = ctx.catalog.list_tables(&namespace).await.unwrap_err();
    assert!(
        matches!(&error, CatalogError::RemoteProtocol(message) if message.contains("page token")),
        "{error:?}"
    );
}

#[tokio::test]
async fn drop_database_cascade_drops_every_page() {
    let ctx = TestContext::new(Some("test")).await;
    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();
    let tables_path = ctx.path("/namespaces/ns1/tables");
    let views_path = ctx.path("/namespaces/ns1/views");
    for (token, name, next) in [
        ("", "1", serde_json::json!("p2")),
        ("p2", "2", serde_json::Value::Null),
    ] {
        mock_page(
            &ctx,
            &tables_path,
            token,
            serde_json::json!({
                "identifiers": [{ "namespace": ["ns1"], "name": format!("t{name}") }],
                "next-page-token": next
            }),
        )
        .await;
        mock_page(
            &ctx,
            &views_path,
            token,
            serde_json::json!({
                "identifiers": [{ "namespace": ["ns1"], "name": format!("v{name}") }],
                "next-page-token": next
            }),
        )
        .await;
    }
    for object in ["tables/t1", "tables/t2", "views/v1", "views/v2"] {
        Mock::given(method("DELETE"))
            .and(path(
                ctx.path(&format!("/namespaces/ns1/{object}")).as_str(),
            ))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&ctx.server)
            .await;
    }
    Mock::given(method("DELETE"))
        .and(path(ctx.path("/namespaces/ns1").as_str()))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&ctx.server)
        .await;

    ctx.catalog
        .drop_database(
            &namespace,
            DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn a_listing_that_times_out_is_retryable() {
    let mut ctx = TestContext::new(Some("test")).await;
    ctx.catalog.resolved_catalog_config().await.unwrap();
    ctx.catalog.http_client =
        rest_http_client(reqwest::Client::builder(), Duration::from_millis(100), true).unwrap();
    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/ns1/tables")))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "identifiers": [] }))
                .set_delay(Duration::from_secs(1)),
        )
        .mount(&ctx.server)
        .await;

    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();
    let error = ctx.catalog.list_tables(&namespace).await.unwrap_err();
    assert!(matches!(error, CatalogError::Unavailable(_)), "{error:?}");
}

async fn test_drop_database_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;

    ctx.mock_delete(&ctx.path("/namespaces/db1")).await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let result = ctx
        .catalog
        .drop_database(
            &namespace,
            DropDatabaseOptions {
                if_exists: false,
                cascade: false,
            },
        )
        .await;
    assert!(result.is_ok());

    ctx.mock_delete_404(
        &ctx.path("/namespaces/db2"),
        "NoSuchNamespaceException",
        "The given namespace does not exist",
    )
    .await;
    let namespace = Namespace::try_from(vec!["db2".to_string()]).unwrap();
    let result = ctx
        .catalog
        .drop_database(
            &namespace,
            DropDatabaseOptions {
                if_exists: true,
                cascade: false,
            },
        )
        .await;
    assert!(result.is_ok());

    ctx.mock_delete_404(
        &ctx.path("/namespaces/db3"),
        "NoSuchNamespaceException",
        "The given namespace does not exist",
    )
    .await;
    let namespace = Namespace::try_from(vec!["db3".to_string()]).unwrap();
    let result = ctx
        .catalog
        .drop_database(
            &namespace,
            DropDatabaseOptions {
                if_exists: false,
                cascade: false,
            },
        )
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_drop_database() {
    test_drop_database_impl(None).await;
    test_drop_database_impl(Some("test")).await;
}

async fn test_drop_database_cascade_propagates_table_drop_failure_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;
    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

    ctx.mock_get_json(
        &ctx.path("/namespaces/ns1/tables"),
        serde_json::json!({
            "identifiers": [
                {
                    "namespace": ["ns1"],
                    "name": "table1"
                }
            ]
        }),
    )
    .await;

    // The per-object table drop hits a real server error, so the cascade must abort.
    Mock::given(method("DELETE"))
        .and(path(ctx.path("/namespaces/ns1/tables/table1").as_str()))
        .respond_with(ResponseTemplate::new(500))
        .mount(&ctx.server)
        .await;

    // The namespace drop must never be attempted once a table drop fails.
    Mock::given(method("DELETE"))
        .and(path(ctx.path("/namespaces/ns1").as_str()))
        .respond_with(ResponseTemplate::new(204))
        .expect(0)
        .mount(&ctx.server)
        .await;

    let result = ctx
        .catalog
        .drop_database(
            &namespace,
            DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            },
        )
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_drop_database_cascade_propagates_table_drop_failure() {
    test_drop_database_cascade_propagates_table_drop_failure_impl(None).await;
    test_drop_database_cascade_propagates_table_drop_failure_impl(Some("test")).await;
}

async fn test_drop_database_cascade_tolerates_missing_table_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;
    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

    ctx.mock_get_json(
        &ctx.path("/namespaces/ns1/tables"),
        serde_json::json!({
            "identifiers": [
                {
                    "namespace": ["ns1"],
                    "name": "table1"
                }
            ]
        }),
    )
    .await;

    // A concurrent removal leaves the table already gone; the cascade tolerates that.
    ctx.mock_delete_404(
        &ctx.path("/namespaces/ns1/tables/table1"),
        "NoSuchTableException",
        "The given table does not exist",
    )
    .await;

    ctx.mock_get_json(
        &ctx.path("/namespaces/ns1/views"),
        serde_json::json!({ "identifiers": [] }),
    )
    .await;

    // The cascade proceeds and drops the namespace itself.
    Mock::given(method("DELETE"))
        .and(path(ctx.path("/namespaces/ns1").as_str()))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&ctx.server)
        .await;

    let result = ctx
        .catalog
        .drop_database(
            &namespace,
            DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            },
        )
        .await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_drop_database_cascade_tolerates_missing_table() {
    test_drop_database_cascade_tolerates_missing_table_impl(None).await;
    test_drop_database_cascade_tolerates_missing_table_impl(Some("test")).await;
}

#[tokio::test]
async fn drop_database_cascade_drops_tables_without_purging_and_forgets_them() {
    let ctx = TestContext::new(Some("test")).await;
    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

    // The first load of `t1` holds its state; once dropped, the catalog no longer has it.
    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/ns1/tables/t1").as_str()))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "metadata-location": "s3://bucket/t1/metadata/v1.metadata.json",
            "metadata": metadata_with_snapshots("s3://bucket/t1/", &[1]),
        })))
        .up_to_n_times(1)
        .expect(1)
        .mount(&ctx.server)
        .await;
    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/ns1/tables/t1").as_str()))
        .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
            "error": {
                "message": "The given table does not exist",
                "type": "NoSuchTableException",
                "code": 404
            }
        })))
        .expect(1)
        .mount(&ctx.server)
        .await;
    ctx.catalog.get_table(&namespace, "t1").await.unwrap();

    ctx.mock_get_json(
        &ctx.path("/namespaces/ns1/tables"),
        serde_json::json!({
            "identifiers": [
                { "namespace": ["ns1"], "name": "t1" },
                { "namespace": ["ns1"], "name": "t2" }
            ]
        }),
    )
    .await;
    // The cascade drops each table as `DROP TABLE` does, without asking the server to purge.
    for table in ["t1", "t2"] {
        Mock::given(method("DELETE"))
            .and(path(
                ctx.path(&format!("/namespaces/ns1/tables/{table}"))
                    .as_str(),
            ))
            .and(query_param("purgeRequested", "false"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&ctx.server)
            .await;
    }
    ctx.mock_get_json(
        &ctx.path("/namespaces/ns1/views"),
        serde_json::json!({ "identifiers": [] }),
    )
    .await;
    Mock::given(method("DELETE"))
        .and(path(ctx.path("/namespaces/ns1").as_str()))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&ctx.server)
        .await;

    ctx.catalog
        .drop_database(
            &namespace,
            DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            },
        )
        .await
        .unwrap();

    // The dropped table's held state is gone, so the next lookup asks the catalog.
    let error = ctx.catalog.get_table(&namespace, "t1").await.unwrap_err();
    assert!(matches!(error, CatalogError::NotFound(..)), "{error:?}");
}

async fn test_drop_database_cascade_propagates_list_tables_failure_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;
    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

    // Listing the tables fails outright, which the cascade must surface.
    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/ns1/tables").as_str()))
        .respond_with(ResponseTemplate::new(500))
        .mount(&ctx.server)
        .await;

    // The namespace drop must never be attempted once the listing fails.
    Mock::given(method("DELETE"))
        .and(path(ctx.path("/namespaces/ns1").as_str()))
        .respond_with(ResponseTemplate::new(204))
        .expect(0)
        .mount(&ctx.server)
        .await;

    let result = ctx
        .catalog
        .drop_database(
            &namespace,
            DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            },
        )
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_drop_database_cascade_propagates_list_tables_failure() {
    test_drop_database_cascade_propagates_list_tables_failure_impl(None).await;
    test_drop_database_cascade_propagates_list_tables_failure_impl(Some("test")).await;
}

async fn test_drop_database_cascade_tolerates_missing_views_endpoint_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;
    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

    ctx.mock_get_json(
        &ctx.path("/namespaces/ns1/tables"),
        serde_json::json!({ "identifiers": [] }),
    )
    .await;

    // A catalog without a views endpoint answers 405, which must not abort the cascade.
    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/ns1/views").as_str()))
        .respond_with(ResponseTemplate::new(405))
        .mount(&ctx.server)
        .await;

    Mock::given(method("DELETE"))
        .and(path(ctx.path("/namespaces/ns1").as_str()))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&ctx.server)
        .await;

    let result = ctx
        .catalog
        .drop_database(
            &namespace,
            DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            },
        )
        .await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_drop_database_cascade_tolerates_missing_views_endpoint() {
    test_drop_database_cascade_tolerates_missing_views_endpoint_impl(None).await;
    test_drop_database_cascade_tolerates_missing_views_endpoint_impl(Some("test")).await;
}

async fn test_drop_database_cascade_tolerates_unimplemented_views_endpoint_impl(
    name: Option<&str>,
) {
    let ctx = TestContext::new(name).await;
    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

    ctx.mock_get_json(
        &ctx.path("/namespaces/ns1/tables"),
        serde_json::json!({ "identifiers": [] }),
    )
    .await;

    // A catalog without a views endpoint may answer 501 instead of 405, which
    // must also be tolerated so the cascade still drops the namespace.
    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/ns1/views").as_str()))
        .respond_with(ResponseTemplate::new(501))
        .mount(&ctx.server)
        .await;

    Mock::given(method("DELETE"))
        .and(path(ctx.path("/namespaces/ns1").as_str()))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&ctx.server)
        .await;

    let result = ctx
        .catalog
        .drop_database(
            &namespace,
            DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            },
        )
        .await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_drop_database_cascade_tolerates_unimplemented_views_endpoint() {
    test_drop_database_cascade_tolerates_unimplemented_views_endpoint_impl(None).await;
    test_drop_database_cascade_tolerates_unimplemented_views_endpoint_impl(Some("test")).await;
}

async fn test_drop_database_cascade_propagates_view_drop_failure_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;
    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

    ctx.mock_get_json(
        &ctx.path("/namespaces/ns1/tables"),
        serde_json::json!({ "identifiers": [] }),
    )
    .await;
    ctx.mock_get_json(
        &ctx.path("/namespaces/ns1/views"),
        serde_json::json!({
            "identifiers": [
                {
                    "namespace": ["ns1"],
                    "name": "view1"
                }
            ]
        }),
    )
    .await;

    Mock::given(method("DELETE"))
        .and(path(ctx.path("/namespaces/ns1/views/view1").as_str()))
        .respond_with(ResponseTemplate::new(500))
        .mount(&ctx.server)
        .await;

    // The namespace drop must never be attempted once a view drop fails.
    Mock::given(method("DELETE"))
        .and(path(ctx.path("/namespaces/ns1").as_str()))
        .respond_with(ResponseTemplate::new(204))
        .expect(0)
        .mount(&ctx.server)
        .await;

    let result = ctx
        .catalog
        .drop_database(
            &namespace,
            DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            },
        )
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_drop_database_cascade_propagates_view_drop_failure() {
    test_drop_database_cascade_propagates_view_drop_failure_impl(None).await;
    test_drop_database_cascade_propagates_view_drop_failure_impl(Some("test")).await;
}

async fn test_drop_database_cascade_propagates_list_views_failure_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;
    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

    ctx.mock_get_json(
        &ctx.path("/namespaces/ns1/tables"),
        serde_json::json!({ "identifiers": [] }),
    )
    .await;

    // A genuine views listing failure (not a missing endpoint) must abort the cascade.
    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/ns1/views").as_str()))
        .respond_with(ResponseTemplate::new(500))
        .mount(&ctx.server)
        .await;

    // The namespace drop must never be attempted once the listing fails.
    Mock::given(method("DELETE"))
        .and(path(ctx.path("/namespaces/ns1").as_str()))
        .respond_with(ResponseTemplate::new(204))
        .expect(0)
        .mount(&ctx.server)
        .await;

    let result = ctx
        .catalog
        .drop_database(
            &namespace,
            DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            },
        )
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_drop_database_cascade_propagates_list_views_failure() {
    test_drop_database_cascade_propagates_list_views_failure_impl(None).await;
    test_drop_database_cascade_propagates_list_views_failure_impl(Some("test")).await;
}

async fn test_drop_database_cascade_tolerates_missing_namespace_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;
    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

    // The mandatory tables endpoint reports that the namespace is gone. No
    // optional views request should run after that definitive result.
    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/ns1/tables").as_str()))
        .respond_with(ResponseTemplate::new(404))
        .mount(&ctx.server)
        .await;
    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/ns1/views").as_str()))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&ctx.server)
        .await;

    // With if_exists set, the trailing namespace 404 is the success path.
    ctx.mock_delete_404(
        &ctx.path("/namespaces/ns1"),
        "NoSuchNamespaceException",
        "The given namespace does not exist",
    )
    .await;

    let result = ctx
        .catalog
        .drop_database(
            &namespace,
            DropDatabaseOptions {
                if_exists: true,
                cascade: true,
            },
        )
        .await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_drop_database_cascade_tolerates_missing_namespace() {
    test_drop_database_cascade_tolerates_missing_namespace_impl(None).await;
    test_drop_database_cascade_tolerates_missing_namespace_impl(Some("test")).await;
}

async fn test_drop_table_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;
    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

    // The caller deletes a purged table's files, so the server is never asked to.
    Mock::given(method("DELETE"))
        .and(path(ctx.path("/namespaces/ns1/tables/table1").as_str()))
        .and(query_param("purgeRequested", "false"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&ctx.server)
        .await;
    let result = ctx
        .catalog
        .drop_table(
            &namespace,
            "table1",
            DropTableOptions {
                if_exists: false,
                purge: true,
            },
        )
        .await;
    assert!(result.is_ok());

    Mock::given(method("DELETE"))
        .and(path(ctx.path("/namespaces/ns1/tables/table2").as_str()))
        .and(query_param("purgeRequested", "false"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&ctx.server)
        .await;
    let result = ctx
        .catalog
        .drop_table(
            &namespace,
            "table2",
            DropTableOptions {
                if_exists: false,
                purge: false,
            },
        )
        .await;
    assert!(result.is_ok());

    ctx.mock_delete_404(
        &ctx.path("/namespaces/ns1/tables/table3"),
        "NoSuchTableException",
        "The given table does not exist",
    )
    .await;
    let result = ctx
        .catalog
        .drop_table(
            &namespace,
            "table3",
            DropTableOptions {
                if_exists: true,
                purge: false,
            },
        )
        .await;
    assert!(result.is_ok());

    ctx.mock_delete_404(
        &ctx.path("/namespaces/ns1/tables/table3"),
        "NoSuchTableException",
        "The given table does not exist",
    )
    .await;
    let result = ctx
        .catalog
        .drop_table(
            &namespace,
            "table3",
            DropTableOptions {
                if_exists: true,
                purge: true,
            },
        )
        .await;
    assert!(result.is_ok());

    ctx.mock_delete_404(
        &ctx.path("/namespaces/ns1/tables/table4"),
        "NoSuchTableException",
        "The given table does not exist",
    )
    .await;
    let result = ctx
        .catalog
        .drop_table(
            &namespace,
            "table4",
            DropTableOptions {
                if_exists: false,
                purge: false,
            },
        )
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_drop_table() {
    test_drop_table_impl(None).await;
    test_drop_table_impl(Some("test")).await;
}

#[tokio::test]
async fn s3_tables_drops_a_table_with_its_files() {
    let mut ctx = TestContext::new(Some("test")).await;
    ctx.catalog.options.sigv4 = Some(SigV4Options {
        region: "us-west-2".to_string(),
        service: Some("s3tables".to_string()),
    });
    assert!(ctx.catalog.purges_dropped_tables());
    Mock::given(method("DELETE"))
        .and(path(ctx.path("/namespaces/ns1/tables/table1").as_str()))
        .and(query_param("purgeRequested", "true"))
        .respond_with(ResponseTemplate::new(204))
        .expect(2)
        .mount(&ctx.server)
        .await;
    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();
    for purge in [false, true] {
        ctx.catalog
            .drop_table(
                &namespace,
                "table1",
                DropTableOptions {
                    if_exists: false,
                    purge,
                },
            )
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_prefix_is_sent_as_the_server_encodes_it() {
    for (client, server) in [
        (None, Some("main%7Cwarehouse")),
        (Some("main|warehouse"), None),
        (Some("main%7Cwarehouse"), None),
    ] {
        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "defaults": {},
                "overrides": server.map_or_else(HashMap::new, |prefix| {
                    HashMap::from([(REST_CATALOG_PROP_PREFIX, prefix)])
                }),
            })))
            .mount(&mock)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/main%7Cwarehouse/namespaces/db1"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"namespace": ["db1"], "properties": {}})),
            )
            .expect(1)
            .mount(&mock)
            .await;
        let mut properties = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), mock.uri())]);
        if let Some(prefix) = client {
            properties.insert(REST_CATALOG_PROP_PREFIX.to_string(), prefix.to_string());
        }
        let catalog =
            IcebergRestCatalogProvider::try_new("test".to_string(), test_options(properties))
                .unwrap();
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        catalog.get_database(&namespace).await.unwrap();
    }
}

#[tokio::test]
async fn alter_database_updates_and_removes_properties() {
    let ctx = TestContext::new(Some("test")).await;
    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();
    for (options, body) in [
        (
            AlterDatabaseOptions::SetComment {
                comment: Some("c".to_string()),
            },
            serde_json::json!({ "updates": { "comment": "c" } }),
        ),
        (
            AlterDatabaseOptions::SetComment { comment: None },
            serde_json::json!({ "removals": ["comment"] }),
        ),
        (
            AlterDatabaseOptions::SetProperties {
                properties: vec![("k".to_string(), "v".to_string())],
            },
            serde_json::json!({ "updates": { "k": "v" } }),
        ),
        (
            AlterDatabaseOptions::UnsetProperties {
                keys: vec!["k".to_string()],
            },
            serde_json::json!({ "removals": ["k"] }),
        ),
    ] {
        Mock::given(method("POST"))
            .and(path(ctx.path("/namespaces/ns1/properties")))
            .and(body_json(&body))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(
                    serde_json::json!({ "updated": [], "removed": [], "missing": [] }),
                ),
            )
            .expect(1)
            .mount(&ctx.server)
            .await;
        ctx.catalog
            .alter_database(&namespace, options)
            .await
            .unwrap();
    }
    let missing = Namespace::try_from(vec!["ns2".to_string()]).unwrap();
    let options = AlterDatabaseOptions::SetComment { comment: None };
    let error = ctx.catalog.alter_database(&missing, options).await;
    assert!(matches!(error, Err(CatalogError::NotFound(..))));
}

async fn test_drop_view_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;
    let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

    ctx.mock_delete(&ctx.path("/namespaces/ns1/views/view1"))
        .await;
    let result = ctx
        .catalog
        .drop_view(&namespace, "view1", DropViewOptions { if_exists: false })
        .await;
    assert!(result.is_ok());

    ctx.mock_delete_404(
        &ctx.path("/namespaces/ns1/views/view2"),
        "NoSuchViewException",
        "The given view does not exist",
    )
    .await;
    let result = ctx
        .catalog
        .drop_view(&namespace, "view2", DropViewOptions { if_exists: true })
        .await;
    assert!(result.is_ok());

    ctx.mock_delete_404(
        &ctx.path("/namespaces/ns1/views/view3"),
        "NoSuchViewException",
        "The given view does not exist",
    )
    .await;
    let result = ctx
        .catalog
        .drop_view(&namespace, "view3", DropViewOptions { if_exists: false })
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_drop_view() {
    test_drop_view_impl(None).await;
    test_drop_view_impl(Some("test")).await;
}

#[tokio::test]
async fn an_identifier_of_a_nested_field_is_no_key_of_the_columns() {
    let ctx = TestContext::new(None).await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    ctx.mock_get_json(
        &ctx.path("/namespaces/db1/tables/composite"),
        serde_json::json!({
            "metadata-location": "s3://bucket/table/metadata/v1.metadata.json",
            "metadata": {
                "format-version": 2,
                "table-uuid": "12345678-1234-1234-1234-123456789013",
                "location": "s3://bucket/table",
                "current-schema-id": 0,
                "schemas": [{
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [
                        { "id": 1, "name": "id", "required": true, "type": "long" },
                        {
                            "id": 2,
                            "name": "s",
                            "required": true,
                            "type": {
                                "type": "struct",
                                "fields": [
                                    { "id": 3, "name": "k", "required": true, "type": "long" }
                                ]
                            }
                        }
                    ],
                    "identifier-field-ids": [1, 3]
                }],
                "default-spec-id": 0,
                "partition-specs": [{ "spec-id": 0, "fields": [] }],
                "default-sort-order-id": 0,
                "sort-orders": [{ "order-id": 0, "fields": [] }],
                "properties": {}
            }
        }),
    )
    .await;
    let result = ctx
        .catalog
        .get_table(&namespace, "composite")
        .await
        .unwrap();
    match result.kind {
        // `id` alone does not identify a row: the key is omitted rather than narrowed.
        TableKind::Table { constraints, .. } => assert!(constraints.is_empty()),
        _ => panic!("Expected Table kind"),
    }
}

async fn test_get_table_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

    ctx.mock_get_json(
        &ctx.path("/namespaces/db1/tables/table1"),
        serde_json::json!({
            "metadata-location": "s3://bucket/table/metadata/v1.metadata.json",
            "metadata": {
                "format-version": 2,
                "table-uuid": "12345678-1234-1234-1234-123456789012",
                "location": "s3://bucket/table",
                "current-schema-id": 0,
                "schemas": [
                    {
                        "type": "struct",
                        "schema-id": 0,
                        "fields": [
                            {
                                "id": 1,
                                "name": "id",
                                "required": true,
                                "type": "long"
                            },
                            {
                                "id": 2,
                                "name": "data",
                                "required": false,
                                "type": "string",
                                "doc": "data column"
                            },
                            {
                                "id": 3,
                                "name": "category",
                                "required": true,
                                "type": "string"
                            }
                        ],
                        "identifier-field-ids": [1]
                    }
                ],
                "default-spec-id": 0,
                "partition-specs": [
                    {
                        "spec-id": 0,
                        "fields": [
                            {
                                "source-id": 3,
                                "field-id": 1000,
                                "name": "category",
                                "transform": "identity"
                            }
                        ]
                    }
                ],
                "default-sort-order-id": 1,
                "sort-orders": [
                    {
                        "order-id": 1,
                        "fields": [
                            {
                                "source-id": 1,
                                "transform": "identity",
                                "direction": "asc",
                                "null-order": "nulls-first"
                            }
                        ]
                    }
                ],
                "properties": {
                    "comment": "test table",
                    "owner": "test_user"
                }
            }
        }),
    )
    .await;

    let result = ctx.catalog.get_table(&namespace, "table1").await.unwrap();

    assert_eq!(result.name, "table1");
    assert_eq!(result.catalog, Some(ctx.name));
    assert_eq!(result.database, vec!["db1".to_string()]);
    match result.kind {
        TableKind::Table {
            columns,
            comment,
            constraints,
            location,
            format,
            partition_by,
            sort_by,
            properties,
            ..
        } => {
            assert_eq!(columns.len(), 3);

            assert_eq!(columns[0].name, "id");
            assert!(!columns[0].nullable);
            assert!(!columns[0].is_partition);
            assert_eq!(columns[0].comment, None);

            assert_eq!(columns[1].name, "data");
            assert!(columns[1].nullable);
            assert_eq!(columns[1].comment, Some("data column".to_string()));

            assert_eq!(columns[2].name, "category");
            assert!(!columns[2].nullable);
            assert!(columns[2].is_partition);

            assert_eq!(comment, Some("test table".to_string()));
            assert_eq!(location, Some("s3://bucket/table".to_string()));
            assert_eq!(format, "iceberg");

            assert_eq!(
                partition_by,
                vec![CatalogPartitionField {
                    column: "category".to_string(),
                    transform: None,
                }]
            );

            assert_eq!(sort_by.len(), 1);
            assert_eq!(sort_by[0].column, "id");
            assert!(sort_by[0].ascending);

            assert_eq!(constraints.len(), 1);
            match &constraints[0] {
                CatalogTableConstraint::PrimaryKey { name, columns } => {
                    assert_eq!(name, &None);
                    assert_eq!(columns, &vec!["id".to_string()]);
                }
                _ => panic!("Expected PrimaryKey constraint"),
            }

            assert!(
                properties
                    .iter()
                    .any(|(k, v)| k == "comment" && v == "test table")
            );
            assert!(
                properties
                    .iter()
                    .any(|(k, v)| k == "owner" && v == "test_user")
            );
        }
        _ => panic!("Expected Table kind"),
    }
}

#[tokio::test]
async fn test_get_table() {
    test_get_table_impl(None).await;
    test_get_table_impl(Some("test")).await;
}

#[tokio::test]
async fn get_table_resolves_partition_sources_inside_structs() {
    let ctx = TestContext::new(None).await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    ctx.mock_get_json(
        &ctx.path("/namespaces/db1/tables/nested"),
        serde_json::json!({
            "metadata-location": "s3://bucket/nested/metadata/v1.metadata.json",
            "metadata": {
                "format-version": 2,
                "table-uuid": "12345678-1234-1234-1234-123456789012",
                "location": "s3://bucket/nested",
                "current-schema-id": 0,
                "schemas": [{
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [
                        {"id": 1, "name": "id", "required": false, "type": "long"},
                        {"id": 2, "name": "info", "required": false, "type": {
                            "type": "struct",
                            "fields": [
                                {"id": 3, "name": "a", "required": false, "type": "int"},
                                {"id": 4, "name": "t", "required": false, "type": "timestamp"}
                            ]
                        }}
                    ]
                }],
                "default-spec-id": 1,
                "partition-specs": [{
                    "spec-id": 1,
                    "fields": [
                        {"source-id": 3, "field-id": 1000, "name": "info.a", "transform": "identity"},
                        {"source-id": 4, "field-id": 1001, "name": "info.t_day", "transform": "day"},
                        {"source-id": 1, "field-id": 1002, "name": "id_null", "transform": "void"}
                    ]
                }],
                "properties": {}
            }
        }),
    )
    .await;

    let status = ctx.catalog.get_table(&namespace, "nested").await.unwrap();
    let TableKind::Table { partition_by, .. } = status.kind else {
        panic!("Expected Table kind");
    };
    assert_eq!(
        partition_by,
        vec![
            CatalogPartitionField {
                column: "info.a".to_string(),
                transform: None,
            },
            CatalogPartitionField {
                column: "info.t".to_string(),
                transform: Some(PartitionTransform::Day),
            },
        ]
    );
}

/// Table metadata with statistics for the last of `snapshot_ids`, which is current.
fn metadata_with_snapshots(location: &str, snapshot_ids: &[i64]) -> serde_json::Value {
    let current = *snapshot_ids.last().unwrap();
    let snapshots = snapshot_ids
        .iter()
        .map(|id| {
            serde_json::json!({
                "snapshot-id": id,
                "sequence-number": id,
                "timestamp-ms": 1_700_000_000_000_i64 + id,
                "manifest-list": format!("{location}metadata/snap-{id}.avro"),
                "summary": { "operation": "append" }
            })
        })
        .collect::<Vec<_>>();
    serde_json::json!({
        "format-version": 2,
        "table-uuid": "12345678-1234-1234-1234-123456789012",
        "location": location,
        "last-sequence-number": current,
        "last-updated-ms": 1_700_000_000_000_i64 + current,
        "last-column-id": 1,
        "current-schema-id": 0,
        "schemas": [{
            "type": "struct",
            "schema-id": 0,
            "fields": [{ "id": 1, "name": "id", "required": true, "type": "long" }]
        }],
        "default-spec-id": 0,
        "partition-specs": [{ "spec-id": 0, "fields": [] }],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{ "order-id": 0, "fields": [] }],
        "properties": {},
        "current-snapshot-id": current,
        "refs": { "main": { "snapshot-id": current, "type": "branch" } },
        "snapshots": snapshots,
        "statistics": [{
            "snapshot-id": current,
            "statistics-path": format!("{location}metadata/stats-{current}.puffin"),
            "file-size-in-bytes": 100,
            "file-footer-size-in-bytes": 50,
            "blob-metadata": []
        }]
    })
}

#[test]
fn commit_options_omit_statistics_history_but_describe_keeps_it() {
    let mut metadata = metadata_with_snapshots("s3://bucket/table/", &[1, 2]);
    metadata["partition-statistics"] = serde_json::json!([{
        "snapshot-id": 2,
        "statistics-path": "s3://bucket/table/metadata/partitions-2.parquet",
        "file-size-in-bytes": 100,
    }]);
    metadata["properties"] = serde_json::json!({
        "lakeserve.ingest.batch-statements": "16",
        "metadata.statistics": "shadow",
        "metadata.partition-statistics": "shadow"
    });
    let location = "s3://bucket/table/metadata/v2.metadata.json";
    let result: crate::r#gen::LoadTableResult = serde_json::from_value(serde_json::json!({
        "metadata-location": location,
        "metadata": metadata,
    }))
    .unwrap();
    let result = Arc::new(result);
    let statuses = TableStatuses::new(4);
    let namespace = Namespace::try_from(vec!["db".to_string()]).unwrap();
    let get = |commit| {
        statuses
            .get("catalog", &namespace, "events", &result, commit)
            .unwrap()
    };
    let status = get(false);
    let display = status.kind.properties();
    assert!(
        display
            .iter()
            .any(|(k, v)| k == "metadata.statistics" && v.contains("stats-2.puffin"))
    );
    assert!(
        display.iter().any(
            |(k, v)| k == "metadata.partition-statistics" && v.contains("partitions-2.parquet")
        )
    );
    let status = get(true);
    assert_eq!(get(false).kind.properties(), display);
    assert_eq!(get(true).kind.properties(), status.kind.properties());
    let properties: HashMap<_, _> = status
        .kind
        .properties()
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    assert_eq!(properties[METADATA_LOCATION_KEY], location);
    assert_eq!(properties["metadata.current-snapshot-id"], "2");
    assert_eq!(properties["lakeserve.ingest.batch-statements"], "16");
    assert!(!properties.contains_key("metadata.statistics"));
    assert!(!properties.contains_key("metadata.partition-statistics"));
}

#[tokio::test]
async fn prepare_loads_the_configuration_once() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/config"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "overrides": {},
            "defaults": {}
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/namespaces/db1/tables/table1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "metadata-location": "s3://bucket/table/metadata/v1.metadata.json",
            "metadata": metadata_with_snapshots("s3://bucket/table/", &[1]),
        })))
        .expect(1)
        .mount(&server)
        .await;
    let catalog = IcebergRestCatalogProvider::try_new(
        String::new(),
        test_options(HashMap::from([(
            REST_CATALOG_PROP_URI.to_string(),
            server.uri(),
        )])),
    )
    .unwrap();
    catalog.prepare().await.unwrap();
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    catalog.get_table(&namespace, "table1").await.unwrap();
}

/// A catalog whose credential-vending and plain loads of `db1.table1` are answered by
/// `vended` and `plain`, expected `vended_times` and `plain_times` times; the server checks
/// the counts when it is dropped.
async fn table_load_catalog(
    vended: ResponseTemplate,
    vended_times: u64,
    plain: ResponseTemplate,
    plain_times: u64,
) -> (MockServer, IcebergRestCatalogProvider) {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/config"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "overrides": {},
            "defaults": {}
        })))
        .mount(&server)
        .await;
    let table_path = "/v1/namespaces/db1/tables/table1";
    Mock::given(method("GET"))
        .and(path(table_path))
        .and(header(
            "X-Iceberg-Access-Delegation",
            REST_ACCESS_DELEGATION_VENDED_CREDENTIALS,
        ))
        .respond_with(vended)
        .expect(vended_times)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(table_path))
        .and(|request: &Request| !request.headers.contains_key("X-Iceberg-Access-Delegation"))
        .respond_with(plain)
        .expect(plain_times)
        .mount(&server)
        .await;
    let catalog = IcebergRestCatalogProvider::try_new(
        "test".to_string(),
        test_options(HashMap::from([(
            REST_CATALOG_PROP_URI.to_string(),
            server.uri(),
        )])),
    )
    .unwrap();
    (server, catalog)
}

fn table_loaded() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(serde_json::json!({
        "metadata-location": "s3://bucket/table/metadata/v1.metadata.json",
        "metadata": metadata_with_snapshots("s3://bucket/table/", &[1]),
    }))
}

#[tokio::test]
async fn a_read_loads_its_table_once() {
    let (_server, catalog) = table_load_catalog(table_loaded(), 1, table_loaded(), 0).await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let resolved = catalog
        .resolve_lakehouse_table(
            &namespace,
            "table1",
            ResolveLakehouseTableRequest {
                catalog_table: vec!["test".to_string(), "db1".to_string(), "table1".to_string()],
                operation: LakehouseOperation::Read,
                requested_format: None,
                options: vec![],
            },
        )
        .await
        .unwrap();
    catalog
        .begin_table_access(
            &namespace,
            "table1",
            BeginTableAccessRequest {
                context: resolved.execution,
                purpose: TableAccessPurpose::DataRead,
            },
        )
        .await
        .unwrap();
}

fn metadata_location(status: &TableStatus) -> Option<String> {
    let TableKind::Table { properties, .. } = &status.kind else {
        return None;
    };
    properties
        .iter()
        .find(|(key, _)| key == METADATA_LOCATION_KEY)
        .map(|(_, value)| value.clone())
}

#[tokio::test]
async fn staged_register_if_not_exists_tracks_the_register_response() {
    for (code, malformed) in [
        (200, false),
        (200, true),
        (403, false),
        (408, false),
        (409, false),
        (503, false),
    ] {
        let ctx = TestContext::new(None).await;
        let table = "/v1/namespaces/db1/tables/table1";
        Mock::given(method("GET"))
            .and(path(table))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {"message": "absent", "type": "NoSuchTableException", "code": 404}
            })))
            .up_to_n_times(1)
            .mount(&ctx.server)
            .await;
        let status = create_table_response_with_access_session_hints();
        Mock::given(method("GET"))
            .and(path(table))
            .respond_with(ResponseTemplate::new(200).set_body_json(&status))
            .expect(u64::from(code == 409))
            .mount(&ctx.server)
            .await;
        let response = match code {
            200 if malformed => serde_json::json!({}),
            200 => status.clone(),
            409 => serde_json::json!({
                "error": {"message": "exists", "type": "AlreadyExistsException", "code": code}
            }),
            _ => serde_json::json!({
                "error": {"message": "register failed", "type": "RESTException", "code": code}
            }),
        };
        Mock::given(method("POST"))
            .and(path("/v1/namespaces/db1/register"))
            .respond_with(ResponseTemplate::new(code).set_body_json(response))
            .expect(1)
            .mount(&ctx.server)
            .await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let mut options = simple_create_table_options();
        options.properties.push((
            METADATA_LOCATION_KEY.into(),
            "s3://bucket/table/metadata/staged.metadata.json".into(),
        ));
        options.mode = spec::CreateTableMode::CreateIfNotExists;
        options.phase = CreateTablePhase::Statement;
        options.publish_deadline = Some(PublishDeadline::start());
        let mut submitted = false;
        let result = lakeserve_catalog::publication::track(
            &mut submitted,
            ctx.catalog.create_table(&namespace, "table1", options),
        )
        .await;
        if malformed || !matches!(code, 200 | 409) {
            assert!(result.is_err());
        } else {
            assert_eq!(
                metadata_location(&result.unwrap()).as_deref(),
                status["metadata-location"].as_str()
            );
        }
        assert_eq!(submitted, !matches!(code, 403 | 409));
    }
}

#[tokio::test]
async fn review_register_reports_an_ambiguous_response_as_unknown() {
    let ctx = TestContext::new(None).await;
    Mock::given(method("POST"))
        .and(path("/v1/namespaces/db1/register"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&ctx.server)
        .await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let mut options = simple_create_table_options();
    options.properties.push((
        METADATA_LOCATION_KEY.into(),
        "s3://bucket/table/metadata/staged.metadata.json".into(),
    ));
    options.phase = CreateTablePhase::Statement;
    options.publish_deadline = Some(PublishDeadline::start());
    let error = ctx
        .catalog
        .create_table(&namespace, "table1", options)
        .await
        .unwrap_err();
    assert!(
        matches!(error, CatalogError::CommitStateUnknown(_)),
        "{error}"
    );
}

#[tokio::test]
async fn staged_register_can_be_cancelled_during_catalog_bootstrap() {
    let ctx = TestContext::new(None).await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let mut options = simple_create_table_options();
    options.properties.push((
        METADATA_LOCATION_KEY.into(),
        "s3://bucket/table/metadata/staged.metadata.json".into(),
    ));
    options.phase = CreateTablePhase::Statement;
    options.publish_deadline = Some(PublishDeadline::start());
    let mut submitted = false;
    let mut create = Box::pin(lakeserve_catalog::publication::track(
        &mut submitted,
        ctx.catalog.create_table(&namespace, "table1", options),
    ));
    assert!(futures::poll!(&mut create).is_pending());
    drop(create);
    assert!(ctx.catalog.resolved_catalog_config.get().is_none());
    assert!(!submitted);
}

async fn mount_commit(server: &MockServer, response: ResponseTemplate, times: u64) {
    Mock::given(method("POST"))
        .and(path("/v1/namespaces/db1/tables/table1"))
        .respond_with(response)
        .up_to_n_times(times)
        .expect(times)
        .mount(server)
        .await;
}

fn table_committed() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(serde_json::json!({
        "metadata-location": "s3://bucket/table/metadata/v2.metadata.json",
        "metadata": metadata_with_snapshots("s3://bucket/table/", &[1, 2]),
    }))
}

async fn commit(catalog: &IcebergRestCatalogProvider) -> CatalogResult<LakehouseCommitOutcome> {
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let status = catalog.get_table(&namespace, "table1").await?;
    let context = lakeserve_catalog::lakehouse::resolve_lakehouse_table_status(
        "test".to_string(),
        vec!["test".to_string(), "db1".to_string(), "table1".to_string()],
        &status,
        LakehouseOperation::Write,
        &catalog.lakehouse_capabilities(),
    )
    .execution;
    catalog
        .commit_lakehouse_table(
            &namespace,
            "table1",
            LakehouseCommitRequest {
                context,
                format: "iceberg".to_string(),
                requirements: vec![],
                updates: vec![],
                expected_local_metadata_location: None,
                metadata_location_only: false,
                payload: None,
            },
        )
        .await
}

#[tokio::test]
async fn a_commit_is_seen_without_loading_the_table_again() {
    let (server, catalog) = table_load_catalog(table_loaded(), 1, table_loaded(), 0).await;
    mount_commit(&server, table_committed(), 1).await;
    commit(&catalog).await.unwrap();
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let status = catalog.get_table(&namespace, "table1").await.unwrap();
    assert_eq!(
        metadata_location(&status).as_deref(),
        Some("s3://bucket/table/metadata/v2.metadata.json")
    );
}

#[tokio::test]
async fn a_conflict_loads_the_table_again() {
    let (server, catalog) = table_load_catalog(table_loaded(), 2, table_loaded(), 0).await;
    mount_commit(&server, ResponseTemplate::new(409), 1).await;
    assert!(matches!(
        commit(&catalog).await,
        Err(CatalogError::Conflict(_))
    ));
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    catalog.get_table(&namespace, "table1").await.unwrap();
}

#[tokio::test]
async fn alter_table_retries_a_conflict_against_reloaded_metadata() {
    let (server, catalog) = table_load_catalog(table_loaded(), 0, table_loaded(), 2).await;
    mount_commit(&server, ResponseTemplate::new(409), 1).await;
    mount_commit(&server, table_committed(), 1).await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    catalog
        .alter_table(
            &namespace,
            "table1",
            AlterTableOptions::SetTableProperties {
                properties: vec![("k".to_string(), "v".to_string())],
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn columns_are_named_as_the_metadata_file_names_them() {
    let directory = TempDir::new().unwrap();
    let location = format!("file://{}/v1.metadata.json", directory.path().display());
    let mut recorded = metadata_with_snapshots("s3://bucket/table/", &[1]);
    recorded["schemas"][0]["fields"][0]["name"] = serde_json::json!("ShopID");
    std::fs::write(
        directory.path().join("v1.metadata.json"),
        serde_json::to_vec(&recorded).unwrap(),
    )
    .unwrap();
    let loaded = ResponseTemplate::new(200).set_body_json(serde_json::json!({
        "metadata-location": location,
        "metadata": metadata_with_snapshots("s3://bucket/table/", &[1]),
    }));
    let (server, _) = table_load_catalog(loaded, 1, table_loaded(), 0).await;
    let mut options = test_options(HashMap::from([(
        REST_CATALOG_PROP_URI.to_string(),
        server.uri(),
    )]));
    options.metadata_files = Some(Arc::new(TableMetadataFiles {
        prefetch_on_refresh: true,
        object_stores: Arc::new(
            datafusion::execution::object_store::DefaultObjectStoreRegistry::new(),
        ),
        cache: Arc::new(lakeserve_iceberg::cache::IcebergMetadataCache::new(
            &Default::default(),
        )),
    }));
    let catalog = IcebergRestCatalogProvider::try_new("test".to_string(), options).unwrap();
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let status = catalog.get_table(&namespace, "table1").await.unwrap();
    let TableKind::Table { columns, .. } = status.kind else {
        panic!("not a table");
    };
    assert_eq!(columns[0].name, "ShopID");
}

#[tokio::test]
async fn get_table_without_vended_credentials() {
    let (_server, catalog) =
        table_load_catalog(ResponseTemplate::new(403), 1, table_loaded(), 1).await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let table = catalog.get_table(&namespace, "table1").await.unwrap();
    assert_eq!(table.name, "table1");
}

#[tokio::test]
async fn get_table_of_a_missing_table_asks_once() {
    let (_server, catalog) =
        table_load_catalog(ResponseTemplate::new(404), 1, table_loaded(), 0).await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let error = catalog.get_table(&namespace, "table1").await.unwrap_err();
    assert!(matches!(error, CatalogError::NotFound(..)), "{error:?}");
}

fn table_loaded_gzipped() -> ResponseTemplate {
    use std::io::Write;
    let body = serde_json::json!({
        "metadata-location": "s3://bucket/table/metadata/v1.metadata.json",
        "metadata": metadata_with_snapshots("s3://bucket/table/", &[1]),
    });
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder
        .write_all(&serde_json::to_vec(&body).unwrap())
        .unwrap();
    ResponseTemplate::new(200)
        .insert_header("Content-Encoding", "gzip")
        .set_body_raw(encoder.finish().unwrap(), "application/json")
}

/// A catalog that answers `db1.table1` with the mocks a test mounts and asks for it again on
/// every read, conditionally on the held ETag.
async fn revalidating_catalog() -> (MockServer, IcebergRestCatalogProvider) {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/config"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "overrides": {},
            "defaults": {}
        })))
        .mount(&server)
        .await;
    let mut options = test_options(HashMap::from([(
        REST_CATALOG_PROP_URI.to_string(),
        server.uri(),
    )]));
    options.table_state.max_staleness = Duration::ZERO;
    let catalog = IcebergRestCatalogProvider::try_new("test".to_string(), options).unwrap();
    (server, catalog)
}

async fn mount_table_load(
    server: &MockServer,
    if_none_match: Option<&'static str>,
    response: ResponseTemplate,
    times: u64,
) {
    Mock::given(method("GET"))
        .and(path("/v1/namespaces/db1/tables/table1"))
        .and(header_regex("Accept-Encoding", r"\bgzip\b"))
        .and(move |request: &Request| {
            request.headers.get("If-None-Match").map(|v| v.as_bytes())
                == if_none_match.map(str::as_bytes)
        })
        .respond_with(response)
        .expect(times)
        .mount(server)
        .await;
}

async fn assert_loads_table(catalog: &IcebergRestCatalogProvider, loads: usize) {
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    for _ in 0..loads {
        let table = catalog.get_table(&namespace, "table1").await.unwrap();
        assert_eq!(
            metadata_location(&table).as_deref(),
            Some("s3://bucket/table/metadata/v1.metadata.json")
        );
    }
}

#[tokio::test]
async fn a_table_load_asks_for_gzip_and_reads_compressed_or_plain_answers() {
    for response in [table_loaded_gzipped(), table_loaded()] {
        let (server, catalog) = revalidating_catalog().await;
        mount_table_load(&server, None, response, 1).await;
        assert_loads_table(&catalog, 1).await;
    }
}

#[tokio::test]
async fn a_compressed_answer_is_revalidated_with_its_etag() {
    for etag in ["\"v1\"", "W/\"v1\""] {
        let (server, catalog) = revalidating_catalog().await;
        let loaded = table_loaded_gzipped().insert_header("ETag", etag);
        mount_table_load(&server, None, loaded, 1).await;
        mount_table_load(&server, Some(etag), ResponseTemplate::new(304), 2).await;
        assert_loads_table(&catalog, 3).await;
    }
}

#[tokio::test]
async fn a_catalog_without_gzip_is_not_asked_for_it() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(|request: &Request| !request.headers.contains_key("Accept-Encoding"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "overrides": {},
            "defaults": {}
        })))
        .expect(1)
        .mount(&server)
        .await;
    let options = IcebergRestCatalogOptions {
        gzip: false,
        vended_credentials: true,
        ..test_options(HashMap::from([(
            REST_CATALOG_PROP_URI.to_string(),
            server.uri(),
        )]))
    };
    IcebergRestCatalogProvider::try_new("test".to_string(), options)
        .unwrap()
        .prepare()
        .await
        .unwrap();
}

/// A proxy that compresses the answers weakens the catalog's ETag, and a catalog that compares
/// `If-None-Match` exactly answers only the strong tag with 304.
#[tokio::test]
async fn a_catalog_that_answers_a_matching_weak_etag_in_full_gets_strong_ones() {
    let (server, catalog) = revalidating_catalog().await;
    let loaded = || table_loaded_gzipped().insert_header("ETag", "W/\"v1\"");
    mount_table_load(&server, None, loaded(), 1).await;
    mount_table_load(&server, Some("W/\"v1\""), loaded(), 1).await;
    mount_table_load(&server, Some("\"v1\""), ResponseTemplate::new(304), 2).await;
    assert_loads_table(&catalog, 4).await;
}

#[tokio::test]
async fn get_table_recovers_when_token_rotates() {
    let dir = TempDir::new().unwrap();
    let token_path = dir.path().join("token");
    std::fs::write(&token_path, "token-a").unwrap();

    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/config"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "overrides": { "warehouse": "s3://iceberg-catalog" },
            "defaults": {}
        })))
        .mount(&server)
        .await;
    let rotate_path = token_path.clone();
    Mock::given(method("GET"))
        .and(path("/v1/namespaces/db1/tables/table1"))
        .and(header("authorization", "Bearer token-a"))
        .respond_with(move |_req: &Request| {
            std::fs::write(&rotate_path, "token-b").unwrap();
            ResponseTemplate::new(401).set_body_json(serde_json::json!({
                "error": {
                    "message": "token expired",
                    "type": "NotAuthorizedException",
                    "code": 401
                }
            }))
        })
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/namespaces/db1/tables/table1"))
        .and(header("authorization", "Bearer token-b"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "metadata-location": "s3://bucket/table/metadata/v1.metadata.json",
            "metadata": metadata_with_snapshots("s3://bucket/table/", &[1]),
        })))
        .expect(1)
        .mount(&server)
        .await;

    let catalog = IcebergRestCatalogProvider::try_new(
        String::new(),
        IcebergRestCatalogOptions {
            credentials: Arc::new(FileCatalogCredentials::new(&token_path)),
            properties: HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]),
            sigv4: None,
            table_state: TableStateOptions::default(),
            metadata_files: None,
            warehouse_location: None,
            gzip: true,
            vended_credentials: true,
        },
    )
    .unwrap();
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let table = catalog.get_table(&namespace, "table1").await.unwrap();
    assert_eq!(table.name, "table1");
}

#[tokio::test]
async fn create_table_allows_rest_access_session_hints() {
    let ctx = TestContext::new(Some("test")).await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    ctx.mock_get_json(
        &ctx.path("/namespaces/db1"),
        serde_json::json!({"namespace": ["db1"], "properties": {}}),
    )
    .await;

    ctx.mock_post_json(
        &ctx.path("/namespaces/db1/tables"),
        create_table_response_with_access_session_hints(),
    )
    .await;

    let mut options = simple_create_table_options();
    options.phase = CreateTablePhase::Statement;
    let status = ctx
        .catalog
        .create_table(&namespace, "table1", options)
        .await
        .unwrap();

    assert_eq!(status.name, "table1");
}

/// The updates of a create transaction for the table of `simple_create_table_options`,
/// with its first snapshot.
fn create_transaction_updates() -> Vec<serde_json::Value> {
    use lakeserve_iceberg::operations::staged::{StagedTable, TableDefinition};

    let schema = lakeserve_iceberg::spec::Schema::builder()
        .with_fields(vec![Arc::new(NestedField::new(
            1,
            "id",
            lakeserve_iceberg::spec::Type::Primitive(lakeserve_iceberg::spec::PrimitiveType::Long),
            true,
        ))])
        .build()
        .unwrap();
    let staged = StagedTable::create(TableDefinition {
        location: "s3://bucket/table".to_string(),
        schema,
        partition_by: vec![],
        sort_order: lakeserve_iceberg::spec::SortOrder::unsorted_order(),
        properties: vec![],
    })
    .unwrap();
    let mut updates = staged
        .updates
        .iter()
        .map(|update| serde_json::to_value(update).unwrap())
        .collect::<Vec<_>>();
    updates.push(serde_json::json!({
        "action": "add-snapshot",
        "snapshot": {
            "snapshot-id": 7,
            "sequence-number": 1,
            "timestamp-ms": 1,
            "manifest-list": "s3://bucket/table/metadata/snap-7.avro",
            "summary": {"operation": "append"},
            "schema-id": 0
        }
    }));
    updates.push(serde_json::json!({
        "action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 7
    }));
    updates
}

fn commit_response() -> serde_json::Value {
    let mut result = create_table_response_with_access_session_hints();
    serde_json::json!({
        "metadata-location": result["metadata-location"].take(),
        "metadata": result["metadata"].take(),
    })
}

fn requirement_types(request: &Request) -> Vec<String> {
    let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap_or_default();
    body["requirements"]
        .as_array()
        .map(|requirements| {
            requirements
                .iter()
                .filter_map(|r| r["type"].as_str().map(ToString::to_string))
                .collect()
        })
        .unwrap_or_default()
}

impl TestContext {
    async fn commit_create_transaction(&self) -> CatalogResult<LakehouseCommitOutcome> {
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId(self.name.clone()),
            vec![self.name.clone(), "db1".to_string(), "table1".to_string()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some("s3://bucket/table".to_string()),
            },
            LakehouseOperation::Write,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        self.catalog
            .commit_lakehouse_table(
                &namespace,
                "table1",
                LakehouseCommitRequest {
                    context,
                    format: "iceberg".to_string(),
                    requirements: vec![serde_json::json!({"type": "assert-create"})],
                    updates: create_transaction_updates(),
                    expected_local_metadata_location: None,
                    metadata_location_only: false,
                    payload: None,
                },
            )
            .await
    }

    /// Mounts the commit of a create transaction, which a server answers with `status`.
    async fn mock_create_commit(&self, status: u16) {
        let mut response = ResponseTemplate::new(status);
        if status == 200 {
            response = response.set_body_json(commit_response());
        }
        Mock::given(method("POST"))
            .and(path(self.path("/namespaces/db1/tables/table1")))
            .and(|request: &Request| requirement_types(request) == ["assert-create"])
            .respond_with(response)
            .expect(1)
            .mount(&self.server)
            .await;
    }
}

#[tokio::test]
async fn a_create_transaction_commits_in_one_request() {
    let ctx = TestContext::new(Some("test")).await;
    ctx.mock_create_commit(200).await;
    Mock::given(method("POST"))
        .and(path(ctx.path("/namespaces/db1/tables")))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&ctx.server)
        .await;

    let outcome = ctx.commit_create_transaction().await.unwrap();
    assert!(matches!(outcome, LakehouseCommitOutcome::Committed { .. }));
}

#[tokio::test]
async fn unsupported_atomic_create_never_creates_or_drops_a_table() {
    let ctx = TestContext::new(Some("test")).await;
    ctx.mock_create_commit(404).await;
    Mock::given(method("POST"))
        .and(path(ctx.path("/namespaces/db1/tables")))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&ctx.server)
        .await;
    Mock::given(method("DELETE"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&ctx.server)
        .await;
    let error = ctx.commit_create_transaction().await.unwrap_err();
    assert!(matches!(error, CatalogError::UnsupportedCapability(_)));
}

#[tokio::test]
async fn failed_atomic_create_never_drops_a_table() {
    for status in [409, 500] {
        let ctx = TestContext::new(Some("test")).await;
        ctx.mock_create_commit(status).await;
        Mock::given(method("DELETE"))
            .respond_with(ResponseTemplate::new(500))
            .expect(0)
            .mount(&ctx.server)
            .await;
        let outcome = ctx.commit_create_transaction().await;
        if status == 409 {
            assert!(matches!(outcome, Err(CatalogError::Conflict(_))));
        } else {
            assert!(matches!(
                outcome,
                Ok(LakehouseCommitOutcome::StateUnknown { .. })
            ));
        }
    }
}

#[tokio::test]
async fn staged_commits_preserve_identity_and_resolve_unknown_outcomes() {
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::context::SessionContext;
    use datafusion::physical_plan::{ExecutionPlan, collect};
    use datafusion::prelude::SessionConfig;
    use lakeserve_catalog::manager::{CatalogManager, CatalogManagerOptions};
    use lakeserve_iceberg::operations::SnapshotUpdateKind;
    use lakeserve_iceberg::operations::staged::{StagedTable, TableDefinition};
    use lakeserve_iceberg::physical_plan::action_schema::{CommitMeta, encode_commit_meta};
    use lakeserve_iceberg::physical_plan::commit::commit_exec::IcebergCommitExec;
    use lakeserve_iceberg::spec::{NestedField, PrimitiveType, Schema, SortOrder, Type};

    for replace in [false, true] {
        for (status, applied) in [(200, true), (500, true), (500, false), (409, false)] {
            let ctx = TestContext::new(Some("test")).await;
            let directory = TempDir::new().unwrap();
            let table_url = url::Url::from_directory_path(directory.path()).unwrap();
            let metadata_path = directory.path().join("metadata/current.metadata.json");
            let recorded_location = url::Url::from_file_path(&metadata_path)
                .unwrap()
                .to_string();
            let definition = || TableDefinition {
                location: table_url.to_string(),
                schema: Schema::builder()
                    .with_fields([Arc::new(NestedField::required(
                        1,
                        "ShopID",
                        Type::Primitive(PrimitiveType::Long),
                    ))])
                    .build()
                    .unwrap(),
                partition_by: vec![],
                sort_order: SortOrder::unsorted_order(),
                properties: vec![],
            };
            let created = StagedTable::create(definition()).unwrap();
            let staged = if replace {
                StagedTable::replace(&created.metadata, definition()).unwrap()
            } else {
                created
            };
            let initial = serde_json::to_value(&staged.metadata).unwrap();
            let published = Arc::new(std::sync::Mutex::new(None::<serde_json::Value>));
            let loaded = published.clone();
            Mock::given(method("GET"))
                .and(path(ctx.path("/namespaces/db1/tables/table1")))
                .respond_with(move |_: &Request| match loaded.lock().unwrap().as_ref() {
                    Some(response) => ResponseTemplate::new(200).set_body_json(response),
                    None => ResponseTemplate::new(404),
                })
                .mount(&ctx.server)
                .await;
            let committed = published.clone();
            let response_location = recorded_location.clone();
            Mock::given(method("POST"))
                .and(path(ctx.path("/namespaces/db1/tables/table1")))
                .respond_with(move |request: &Request| {
                    let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                    let snapshot = body["updates"].as_array().unwrap().iter()
                        .find(|update| update["action"] == "add-snapshot").unwrap()["snapshot"].clone();
                    assert_eq!(snapshot["snapshot-id"], 4242);
                    assert_eq!(snapshot["summary"]["operation"], if replace { "delete" } else { "append" });
                    assert_eq!(snapshot["summary"]["total-records"], "0");
                    let mut metadata = initial.clone();
                    metadata["snapshots"] = serde_json::json!([snapshot]);
                    metadata["current-snapshot-id"] = serde_json::json!(4242);
                    metadata["last-sequence-number"] = serde_json::json!(1);
                    metadata["refs"] = serde_json::json!({"main": {"snapshot-id": 4242, "type": "branch"}});
                    let response = serde_json::json!({"metadata-location": response_location, "metadata": metadata});
                    if applied {
                        std::fs::create_dir_all(metadata_path.parent().unwrap()).unwrap();
                        std::fs::write(&metadata_path, serde_json::to_vec(&response["metadata"]).unwrap()).unwrap();
                        *committed.lock().unwrap() = Some(response.clone());
                    }
                    if status == 200 {
                        ResponseTemplate::new(status).set_body_json(response)
                    } else {
                        ResponseTemplate::new(status)
                    }
                })
                .expect(1)
                .mount(&ctx.server).await;
            let context = LakehouseExecutionContext::catalog_table_context(
                CatalogProviderId("test".into()),
                vec!["test".into(), "db1".into(), "table1".into()],
                CatalogTableIdentity {
                    table_id: None,
                    table_uri: Some(table_url.to_string()),
                },
                LakehouseOperation::Write,
                LakehouseFormat::Iceberg,
                LakehouseAuthority::CatalogAuthoritative {
                    lifecycle: TableLifecycle::Managed,
                    pointer: MetadataPointerAuthority::IcebergRest,
                    commit: CommitAuthority::IcebergRestCommit,
                },
                ScanAuthority::ClientLakeSource,
            );
            let actions = encode_commit_meta(CommitMeta {
                table_uri: table_url.to_string(),
                lakehouse_table: Some(context.clone()),
                ..Default::default()
            })
            .unwrap();
            let input =
                MemorySourceConfig::try_new_exec(&[vec![actions.clone()]], actions.schema(), None)
                    .unwrap();
            let plan: Arc<dyn ExecutionPlan> = Arc::new(
                IcebergCommitExec::new(
                    input,
                    table_url,
                    Some(context),
                    if replace {
                        SnapshotUpdateKind::FullOverwrite
                    } else {
                        SnapshotUpdateKind::FastAppend
                    },
                )
                .with_snapshot_id(4242)
                .with_staged_table(Some(staged)),
            );
            let catalog = Arc::new(ctx.catalog);
            let manager = CatalogManager::try_new(CatalogManagerOptions {
                catalogs: HashMap::from([(
                    "test".into(),
                    catalog.clone() as Arc<dyn CatalogProvider>,
                )]),
                default_catalog: "test".into(),
                default_database: vec!["db1".into()],
                global_temporary_database: vec!["global_temp".into()],
                global_temporary_views: Default::default(),
            })
            .unwrap();
            let session = SessionContext::new_with_config(
                SessionConfig::new().with_extension(Arc::new(manager)),
            );
            let result = collect(plan.clone(), session.task_ctx()).await;
            assert_eq!(
                result.is_ok(),
                applied,
                "replace={replace}, status={status}: {result:?}"
            );
            let metadata_dir = directory.path().join("metadata");
            let lists = std::fs::read_dir(&metadata_dir)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| {
                    path.file_name()
                        .unwrap()
                        .to_str()
                        .unwrap()
                        .starts_with("snap-")
                })
                .collect::<Vec<_>>();
            if applied {
                assert_eq!(lists.len(), 1);
                collect(plan, session.task_ctx()).await.unwrap();
                assert!(lists[0].exists());
                let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
                let table = catalog.get_table(&namespace, "table1").await.unwrap();
                assert_eq!(
                    metadata_location(&table).as_deref(),
                    Some(recorded_location.as_str())
                );
            } else if status == 500 {
                assert_eq!(lists.len(), 1, "unknown outcomes retain snapshot files");
            } else {
                assert!(
                    lists.is_empty(),
                    "definitive conflicts remove unpublished snapshot files"
                );
            }
        }
    }
}

#[tokio::test]
async fn a_write_precondition_creates_nothing() {
    let ctx = TestContext::new(Some("test")).await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&ctx.server)
        .await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

    let status = ctx
        .catalog
        .create_table(&namespace, "table1", simple_create_table_options())
        .await
        .unwrap();
    assert_eq!(status.name, "table1");
}

#[tokio::test]
async fn create_table_defaults_its_location_to_the_namespace_location() {
    let ctx = TestContext::new(Some("test")).await;
    ctx.mock_get_json(
        &ctx.path("/namespaces/db1"),
        serde_json::json!({"namespace": ["db1"], "properties": {"location": "s3://bucket/db1/"}}),
    )
    .await;
    Mock::given(method("POST"))
        .and(path(ctx.path("/namespaces/db1/tables")))
        .and(|request: &Request| {
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap_or_default();
            body["location"] == "s3://bucket/db1/table1"
        })
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(create_table_response_with_access_session_hints()),
        )
        .expect(1)
        .mount(&ctx.server)
        .await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let mut options = simple_create_table_options();
    options.phase = CreateTablePhase::Statement;

    ctx.catalog
        .create_table(&namespace, "table1", options)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_namespace_without_a_location_uses_the_warehouse_location() {
    let ctx = TestContext::new(Some("test")).await;
    let mut options = test_options(HashMap::from([(
        REST_CATALOG_PROP_URI.to_string(),
        ctx.server.uri(),
    )]));
    options.warehouse_location = Some("s3://bucket/warehouse/".to_string());
    let catalog = IcebergRestCatalogProvider::try_new("test".to_string(), options).unwrap();
    ctx.mock_get_json(
        &ctx.path("/namespaces/db1"),
        serde_json::json!({"namespace": ["db1"], "properties": {}}),
    )
    .await;
    Mock::given(method("POST"))
        .and(path(ctx.path("/namespaces/db1/tables")))
        .and(|request: &Request| {
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap_or_default();
            body["location"] == "s3://bucket/warehouse/db1.db/table1"
        })
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(create_table_response_with_access_session_hints()),
        )
        .expect(1)
        .mount(&ctx.server)
        .await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let mut options = simple_create_table_options();
    options.phase = CreateTablePhase::Statement;

    catalog
        .create_table(&namespace, "table1", options)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_created_table_is_not_staged() {
    let ctx = TestContext::new(Some("test")).await;
    ctx.mock_get_json(
        &ctx.path("/namespaces/db1"),
        serde_json::json!({"namespace": ["db1"], "properties": {}}),
    )
    .await;
    Mock::given(method("POST"))
        .and(path(ctx.path("/namespaces/db1/tables")))
        .and(|request: &Request| {
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap_or_default();
            body["stage-create"] == false
        })
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(create_table_response_with_access_session_hints()),
        )
        .expect(1)
        .mount(&ctx.server)
        .await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let mut options = simple_create_table_options();
    options.phase = CreateTablePhase::Statement;

    ctx.catalog
        .create_table(&namespace, "table1", options)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_written_table_takes_the_location_the_catalog_stages() {
    let ctx = TestContext::new(Some("test")).await;
    ctx.mock_get_json(
        &ctx.path("/namespaces/db1"),
        serde_json::json!({"namespace": ["db1"], "properties": {}}),
    )
    .await;
    let mut staged = create_table_response_with_access_session_hints();
    staged["metadata"]["location"] = serde_json::json!("s3://bucket/staged/table1");
    staged.as_object_mut().unwrap().remove("metadata-location");
    Mock::given(method("POST"))
        .and(path(ctx.path("/namespaces/db1/tables")))
        .and(|request: &Request| {
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap_or_default();
            body["stage-create"] == true
        })
        .respond_with(ResponseTemplate::new(200).set_body_json(staged))
        .expect(1)
        .mount(&ctx.server)
        .await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

    let plan = ctx
        .catalog
        .plan_lakehouse_create(
            &namespace,
            "table1",
            LakehouseCreateRequest {
                catalog_table: vec!["test".to_string(), "db1".to_string(), "table1".to_string()],
                options: simple_create_table_options(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        plan.table.status.location.as_deref(),
        Some("s3://bucket/staged/table1")
    );
}

#[tokio::test]
async fn review_create_and_replace_report_ambiguous_rest_outcomes() {
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let mut failures = Vec::new();
    for mode in [
        spec::CreateTableMode::Create,
        spec::CreateTableMode::Replace,
    ] {
        for status in [503, 408, 200, 409] {
            let ctx = TestContext::new(None).await;
            let mut options = simple_create_table_options();
            options.mode = mode;
            options.location = Some("s3://bucket/table/".into());
            options.phase = CreateTablePhase::Statement;
            let endpoint = if mode.is_replace() {
                Mock::given(method("GET"))
                    .and(path("/v1/namespaces/db1/tables/table1"))
                    .respond_with(table_loaded())
                    .mount(&ctx.server)
                    .await;
                "/v1/namespaces/db1/tables/table1"
            } else {
                "/v1/namespaces/db1/tables"
            };
            Mock::given(method("POST"))
                .and(path(endpoint))
                .respond_with(ResponseTemplate::new(status))
                .expect(1)
                .mount(&ctx.server)
                .await;
            let error = ctx
                .catalog
                .create_table(&namespace, "table1", options)
                .await
                .unwrap_err();
            if !matches!(
                (status, mode, &error),
                (
                    409,
                    spec::CreateTableMode::Create,
                    CatalogError::AlreadyExists(..)
                ) | (
                    409,
                    spec::CreateTableMode::Replace,
                    CatalogError::Conflict(_)
                ) | (200 | 408 | 503, _, CatalogError::CommitStateUnknown(_))
            ) {
                failures.push(format!("{mode:?} {status}: {error}"));
            }
        }
    }
    assert!(failures.is_empty(), "{failures:?}");
}

#[tokio::test]
async fn create_or_replace_table_commits_a_replace_transaction() {
    let ctx = TestContext::new(Some("test")).await;
    let uuid = "12345678-1234-1234-1234-123456789012";
    ctx.mock_get_json(
        &ctx.path("/namespaces/db1/tables/table1"),
        serde_json::json!({
            "metadata-location": "s3://bucket/table/metadata/00001.metadata.json",
            "metadata": {
                "format-version": 2,
                "table-uuid": uuid,
                "location": "s3://bucket/table",
                "last-sequence-number": 1,
                "last-updated-ms": 1,
                "last-column-id": 2,
                "current-schema-id": 0,
                "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"},
                    {"id": 2, "name": "old", "required": false, "type": "string"}
                ]}],
                "default-spec-id": 0,
                "partition-specs": [{"spec-id": 0, "fields": []}],
                "last-partition-id": 999,
                "default-sort-order-id": 0,
                "sort-orders": [{"order-id": 0, "fields": []}],
                "properties": {"kept": "yes"},
                "current-snapshot-id": 7,
                "refs": {"main": {"snapshot-id": 7, "type": "branch"}},
                "snapshots": [{"snapshot-id": 7, "sequence-number": 1, "timestamp-ms": 1,
                    "manifest-list": "s3://bucket/table/metadata/snap-7.avro",
                    "summary": {"operation": "append"}, "schema-id": 0}],
                "snapshot-log": [],
                "metadata-log": []
            }
        }),
    )
    .await;
    Mock::given(method("POST"))
        .and(path(ctx.path("/namespaces/db1/tables/table1")))
        .and(move |request: &Request| {
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap_or_default();
            let actions = body["updates"]
                .as_array()
                .map(|updates| {
                    updates
                        .iter()
                        .filter_map(|u| u["action"].as_str().map(ToString::to_string))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            requirement_types(request) == ["assert-table-uuid"]
                && body["requirements"][0]["uuid"] == uuid
                && actions
                    == [
                        "remove-snapshot-ref",
                        "set-current-schema",
                        "set-default-spec",
                        "set-default-sort-order",
                    ]
                && body["updates"][1]["schema-id"] == 0
        })
        .respond_with(ResponseTemplate::new(200).set_body_json(commit_response()))
        .expect(1)
        .mount(&ctx.server)
        .await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let mut options = simple_create_table_options();
    options.phase = CreateTablePhase::Statement;
    options.mode = spec::CreateTableMode::CreateOrReplace;
    options.columns.push(CreateTableColumnOptions {
        name: "old".to_string(),
        data_type: DataType::Utf8,
        type_metadata: Default::default(),
        nullable: true,
        comment: None,
        default: None,
        generated_always_as: None,
        identity: None,
    });

    ctx.catalog
        .create_table(&namespace, "table1", options)
        .await
        .unwrap();
}

#[tokio::test]
async fn metadata_only_create_table_allows_server_side_scan_planning() {
    let ctx = TestContext::new(Some("test")).await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    ctx.mock_get_json(
        &ctx.path("/namespaces/db1"),
        serde_json::json!({"namespace": ["db1"], "properties": {}}),
    )
    .await;

    ctx.mock_post_json(
        &ctx.path("/namespaces/db1/tables"),
        create_table_response_with_server_side_scan_planning(),
    )
    .await;

    let mut options = simple_create_table_options();
    options.phase = CreateTablePhase::Statement;
    let status = ctx
        .catalog
        .create_table(&namespace, "table1", options)
        .await
        .unwrap();

    assert_eq!(status.name, "table1");
}

#[tokio::test]
async fn begin_table_access_preserves_rest_session_hints_without_secret_values() {
    let ctx = TestContext::new(Some("test")).await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/db1/tables/table1")))
        .and(header(
            "X-Iceberg-Access-Delegation",
            REST_ACCESS_DELEGATION_VENDED_CREDENTIALS,
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "metadata-location": "s3://bucket/table/metadata/v1.metadata.json",
            "metadata": {
                "format-version": 2,
                "table-uuid": "12345678-1234-1234-1234-123456789012",
                "location": "s3://bucket/table",
                "current-schema-id": 0,
                "schemas": [
                    {
                        "type": "struct",
                        "schema-id": 0,
                        "fields": [
                            {
                                "id": 1,
                                "name": "id",
                                "required": true,
                                "type": "long"
                            }
                        ]
                    }
                ]
            },
            "config": {
                "scan-planning-mode": "server",
                "token": "session-token-secret",
                "s3.remote-signing-enabled": "true"
            },
            "storage-credentials": [
                {
                    "prefix": "s3://credential-bucket/private-prefix",
                    "config": {
                        "s3.access-key-id": "AKIA-SECRET",
                        "s3.secret-access-key": "storage-secret"
                    }
                }
            ]
        })))
        .expect(1)
        .mount(&ctx.server)
        .await;

    let context = LakehouseExecutionContext::catalog_table_context(
        CatalogProviderId("test".to_string()),
        vec!["test".to_string(), "db1".to_string(), "table1".to_string()],
        CatalogTableIdentity {
            table_id: None,
            table_uri: Some("s3://bucket/table".to_string()),
        },
        LakehouseOperation::Read,
        LakehouseFormat::Iceberg,
        LakehouseAuthority::CatalogAuthoritative {
            lifecycle: TableLifecycle::External,
            pointer: MetadataPointerAuthority::IcebergRest,
            commit: CommitAuthority::IcebergRestCommit,
        },
        ScanAuthority::ClientLakeSource,
    );

    let session = ctx
        .catalog
        .begin_table_access(
            &namespace,
            "table1",
            BeginTableAccessRequest {
                context,
                purpose: TableAccessPurpose::DataRead,
            },
        )
        .await
        .unwrap();

    assert_eq!(session.context.scan, ScanAuthority::IcebergRestServerSide);
    let rest_session = session.context.rest_session.as_ref().unwrap();
    assert_eq!(rest_session.scan_planning_mode.as_deref(), Some("server"));
    assert_eq!(rest_session.storage_credential_count, 1);
    assert!(rest_session.remote_signing_enabled);
    assert_eq!(
        session.reference.fingerprint,
        session.context.access_session.as_ref().unwrap().fingerprint
    );
    assert_eq!(session.reference.fingerprint, rest_session.fingerprint);

    let serialized = serde_json::to_string(&session.context).unwrap();
    assert!(!serialized.contains("s3://bucket/table/metadata/v1.metadata.json"));
    assert!(!serialized.contains("s3://credential-bucket/private-prefix"));
    assert!(!serialized.contains("s3.remote-signing-enabled"));
    assert!(!serialized.contains("s3.access-key-id"));
    assert!(!serialized.contains("s3.secret-access-key"));
    assert!(!serialized.contains("token"));
    assert!(!serialized.contains("session-token-secret"));
    assert!(!serialized.contains("AKIA-SECRET"));
    assert!(!serialized.contains("storage-secret"));
}

fn vended_load_table_response(config: serde_json::Value) -> serde_json::Value {
    serde_json::json!({
        "metadata-location": "s3://bucket/table/metadata/v1.metadata.json",
        "metadata": {
            "format-version": 2,
            "table-uuid": "12345678-1234-1234-1234-123456789012",
            "location": "s3://bucket/table",
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"}
            ]}]
        },
        "config": {"client.region": "us-west-2"},
        "storage-credentials": [
            {"prefix": "s3://bucket/", "config": config}
        ]
    })
}

async fn begin_read_access(ctx: &TestContext) -> TableAccessSession {
    let context = LakehouseExecutionContext::catalog_table_context(
        CatalogProviderId("test".to_string()),
        vec!["test".to_string(), "db1".to_string(), "table1".to_string()],
        CatalogTableIdentity {
            table_id: None,
            table_uri: Some("s3://bucket/table".to_string()),
        },
        LakehouseOperation::Read,
        LakehouseFormat::Iceberg,
        LakehouseAuthority::CatalogAuthoritative {
            lifecycle: TableLifecycle::External,
            pointer: MetadataPointerAuthority::IcebergRest,
            commit: CommitAuthority::IcebergRestCommit,
        },
        ScanAuthority::ClientLakeSource,
    );
    ctx.catalog
        .begin_table_access(
            &Namespace::try_from(vec!["db1".to_string()]).unwrap(),
            "table1",
            BeginTableAccessRequest {
                context,
                purpose: TableAccessPurpose::DataRead,
            },
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn begin_table_access_carries_the_credentials_the_catalog_vended() {
    let ctx = TestContext::new(Some("test")).await;
    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/db1/tables/table1")))
        .and(header(
            "X-Iceberg-Access-Delegation",
            REST_ACCESS_DELEGATION_VENDED_CREDENTIALS,
        ))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(vended_load_table_response(
                serde_json::json!({
                    "s3.access-key-id": "AKIA-VENDED",
                    "s3.secret-access-key": "vended-secret",
                    "s3.session-token": "vended-session",
                    "s3.session-token-expires-at-ms": "4102444800000"
                }),
            )),
        )
        .expect(1)
        .mount(&ctx.server)
        .await;

    let session = begin_read_access(&ctx).await;
    let rest_session = session.context.rest_session.as_ref().unwrap();
    let Some(lakeserve_common::storage_credentials::StorageCredentials::S3(s3)) =
        rest_session.vended_credentials.get()
    else {
        panic!("expected vended S3 credentials");
    };
    assert_eq!(s3.access_key_id.expose(), "AKIA-VENDED");
    assert_eq!(s3.secret_access_key.expose(), "vended-secret");
    assert_eq!(
        s3.session_token.as_ref().unwrap().expose(),
        "vended-session"
    );
    assert_eq!(s3.region.as_deref(), Some("us-west-2"));

    for text in [
        serde_json::to_string(&session.context).unwrap(),
        format!("{session:?}"),
    ] {
        for secret in ["AKIA-VENDED", "vended-secret", "vended-session"] {
            assert!(!text.contains(secret), "{text}");
        }
    }
}

#[tokio::test]
async fn appends_to_a_table_with_vended_credentials_do_not_enter_the_shared_buffer() {
    use datafusion::logical_expr::LogicalPlanBuilder;
    use datafusion::prelude::SessionContext;
    use lakeserve_iceberg::IcebergLakeSource;
    use lakeserve_iceberg::buffered_append::bufferable_append;
    use lakeserve_source::datasource::{DataSource, OptionLayer, SinkInfo, SinkMode};

    for in_config in [true, false] {
        let ctx = TestContext::new(Some("test")).await;
        let credentials = serde_json::json!({
            "s3.access-key-id": "mock",
            "s3.secret-access-key": "mock",
        });
        let mut response = vended_load_table_response(credentials.clone());
        if in_config {
            response["config"] = credentials;
            response
                .as_object_mut()
                .unwrap()
                .remove("storage-credentials");
        }
        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/db1/tables/table1")))
            .and(header(
                "X-Iceberg-Access-Delegation",
                REST_ACCESS_DELEGATION_VENDED_CREDENTIALS,
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(response))
            .expect(1)
            .mount(&ctx.server)
            .await;
        let mut target = begin_read_access(&ctx)
            .await
            .context
            .for_operation(LakehouseOperation::Write);
        assert!(
            target
                .rest_session
                .as_ref()
                .unwrap()
                .vended_credentials
                .get()
                .is_some()
        );
        target.schema_version = Some((uuid::Uuid::new_v4(), 0));
        let plan = IcebergLakeSource
            .create_writer(
                &SessionContext::new().state(),
                SinkInfo {
                    input: LogicalPlanBuilder::empty(true).build().unwrap(),
                    sql_insert: true,
                    mode: SinkMode::Append,
                    partition_by: vec![],
                    bucket_by: None,
                    sort_order: vec![],
                    options: vec![OptionLayer::OptionList {
                        items: vec![("path".into(), "s3://bucket/table".into())],
                    }],
                    lakehouse_table: Some(target),
                },
            )
            .await
            .unwrap();
        assert!(bufferable_append(&plan).is_none());
    }
}

#[tokio::test]
async fn begin_table_access_leaves_vended_credentials_unused_when_turned_off() {
    let mut ctx = TestContext::new(Some("test")).await;
    ctx.catalog.options.vended_credentials = false;
    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/db1/tables/table1")))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(vended_load_table_response(
                serde_json::json!({
                    "s3.access-key-id": "AKIA-VENDED",
                    "s3.secret-access-key": "vended-secret",
                    "s3.session-token-expires-at-ms": "0"
                }),
            )),
        )
        .expect(1)
        .mount(&ctx.server)
        .await;

    let session = begin_read_access(&ctx).await;
    let rest_session = session.context.rest_session.as_ref().unwrap();
    assert_eq!(rest_session.storage_credential_count, 1);
    assert!(rest_session.vended_credentials.get().is_none());
}

#[tokio::test]
async fn begin_table_access_loads_again_for_credentials_about_to_expire() {
    let ctx = TestContext::new(Some("test")).await;
    let expires_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
        + 60_000;
    // Both loads are sent in full: the second one does not revalidate what the first one held.
    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/db1/tables/table1")))
        .and(|request: &Request| !request.headers.contains_key("If-None-Match"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("ETag", "\"v1\"")
                .set_body_json(vended_load_table_response(serde_json::json!({
                    "s3.access-key-id": "AKIA-VENDED",
                    "s3.secret-access-key": "vended-secret",
                    "s3.session-token-expires-at-ms": expires_at.to_string()
                }))),
        )
        .expect(2)
        .mount(&ctx.server)
        .await;

    let session = begin_read_access(&ctx).await;
    // Credentials the catalog keeps vending about to expire are still used.
    assert!(
        session
            .context
            .rest_session
            .as_ref()
            .unwrap()
            .vended_credentials
            .get()
            .is_some()
    );
}

async fn test_get_view_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

    ctx.mock_get_json(
        &ctx.path("/namespaces/db1/views/view1"),
        serde_json::json!({
            "metadata-location": "s3://bucket/view/metadata/v1.metadata.json",
            "metadata": {
                "view-uuid": "87654321-4321-4321-4321-210987654321",
                "format-version": 1,
                "location": "s3://bucket/view",
                "current-version-id": 1,
                "versions": [
                    {
                        "version-id": 1,
                        "timestamp-ms": 1234567890000_i64,
                        "schema-id": 0,
                        "summary": {
                            "operation": "create"
                        },
                        "representations": [
                            {
                                "type": "sql",
                                "sql": "SELECT id, data FROM table1 WHERE id > 100",
                                "dialect": "spark"
                            }
                        ],
                        "default-namespace": ["db1"]
                    }
                ],
                "schemas": [
                    {
                        "type": "struct",
                        "schema-id": 0,
                        "fields": [
                            {
                                "id": 1,
                                "name": "id",
                                "required": true,
                                "type": "long"
                            },
                            {
                                "id": 2,
                                "name": "data",
                                "required": false,
                                "type": "string",
                                "doc": "filtered data"
                            }
                        ]
                    }
                ],
                "properties": {
                    "comment": "test view",
                    "created_by": "test_user"
                },
                "version-log": [
                    {
                        "version-id": 1,
                        "timestamp-ms": 1234567890000_i64
                    }
                ]
            }
        }),
    )
    .await;

    let result = ctx.catalog.get_view(&namespace, "view1").await.unwrap();

    assert_eq!(result.name, "view1");
    assert_eq!(result.catalog, Some(ctx.name));
    assert_eq!(result.database, vec!["db1".to_string()]);
    match result.kind {
        TableKind::View {
            definition,
            columns,
            comment,
            properties,
            ..
        } => {
            assert_eq!(definition, "SELECT id, data FROM table1 WHERE id > 100");

            assert_eq!(columns.len(), 2);
            assert_eq!(columns[0].name, "id");
            assert!(!columns[0].nullable);

            assert_eq!(columns[1].name, "data");
            assert!(columns[1].nullable);
            assert_eq!(columns[1].comment, Some("filtered data".to_string()));

            assert_eq!(comment, Some("test view".to_string()));
            assert!(
                properties
                    .iter()
                    .any(|(k, v)| k == "comment" && v == "test view")
            );
            assert!(
                properties
                    .iter()
                    .any(|(k, v)| k == "created_by" && v == "test_user")
            );
        }
        _ => panic!("Expected View kind"),
    }
}

#[tokio::test]
async fn test_get_view() {
    test_get_view_impl(None).await;
    test_get_view_impl(Some("test")).await;
}

#[tokio::test]
async fn test_get_view_unsupported_endpoint() {
    let ctx = TestContext::new(None).await;

    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/db1/views/view1")))
        .respond_with(ResponseTemplate::new(501))
        .mount(&ctx.server)
        .await;

    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let error = ctx.catalog.get_view(&namespace, "view1").await.unwrap_err();

    assert!(matches!(error, CatalogError::NotSupported(_)));
}

#[tokio::test]
async fn rename_table_answers_406_as_unsupported() {
    let ctx = TestContext::new(None).await;
    Mock::given(method("POST"))
        .and(path(ctx.path("/tables/rename")))
        .respond_with(ResponseTemplate::new(406).set_body_json(serde_json::json!({
            "error": {
                "code": 406,
                "message": "RenameTable endpoint is not supported for Glue Catalog.",
                "type": "OperationNotSupportedException"
            }
        })))
        .expect(1)
        .mount(&ctx.server)
        .await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

    let error = ctx
        .catalog
        .rename_table(&namespace, "t1", &namespace, "t2")
        .await
        .unwrap_err();
    assert!(matches!(error, CatalogError::NotSupported(_)));
}

#[tokio::test]
async fn get_view_answers_406_as_unsupported() {
    let ctx = TestContext::new(None).await;

    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/db1/views/view1")))
        .respond_with(ResponseTemplate::new(406).set_body_json(serde_json::json!({
            "error": {
                "code": 406,
                "message": "LoadView endpoint is not supported for Glue Catalog.",
                "type": "OperationNotSupportedException"
            }
        })))
        .mount(&ctx.server)
        .await;

    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let error = ctx.catalog.get_view(&namespace, "view1").await.unwrap_err();

    assert!(matches!(error, CatalogError::NotSupported(_)));
}

#[tokio::test]
async fn a_server_that_lists_no_endpoints_has_no_views() {
    let ctx = TestContext::with_config(
        None,
        serde_json::json!({"defaults": {}, "overrides": {"prefix": "catalogs/1"}}),
    )
    .await;
    Mock::given(wiremock::matchers::path_regex("/views"))
        .respond_with(ResponseTemplate::new(406))
        .expect(0)
        .mount(&ctx.server)
        .await;

    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let error = ctx.catalog.get_view(&namespace, "view1").await.unwrap_err();
    assert!(matches!(
        error,
        CatalogError::NotFound(CatalogObject::View, _)
    ));
    assert!(ctx.catalog.list_views(&namespace).await.unwrap().is_empty());
    ctx.catalog
        .drop_view(&namespace, "view1", DropViewOptions { if_exists: true })
        .await
        .unwrap();
    let error = ctx
        .catalog
        .create_view(
            &namespace,
            "view1",
            CreateViewOptions {
                columns: vec![],
                definition: "SELECT 1".to_string(),
                if_not_exists: false,
                replace: false,
                comment: None,
                properties: vec![],
                origin: Default::default(),
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(error, CatalogError::NotSupported(_)));
}

#[tokio::test]
async fn view_endpoints_can_be_enabled_for_a_server_that_lists_no_endpoints() {
    let ctx = TestContext::with_config(
        None,
        serde_json::json!({"defaults": {"view-endpoints-supported": "true"}, "overrides": {}}),
    )
    .await;
    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/db1/views/view1")))
        .respond_with(ResponseTemplate::new(404))
        .expect(1)
        .mount(&ctx.server)
        .await;

    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let error = ctx.catalog.get_view(&namespace, "view1").await.unwrap_err();
    assert!(matches!(
        error,
        CatalogError::NotFound(CatalogObject::View, _)
    ));
}

async fn test_create_database_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;

    Mock::given(method("POST"))
        .and(path(ctx.path("/namespaces").as_str()))
        .and(wiremock::matchers::body_json(serde_json::json!({
            "namespace": ["db1"],
            "properties": {
                "comment": "test database",
                "location": "s3://bucket/db1",
                "custom_prop": "custom_value"
            }
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "namespace": ["db1"],
            "properties": {
                "comment": "test database",
                "location": "s3://bucket/db1",
                "custom_prop": "custom_value"
            }
        })))
        .expect(1)
        .mount(&ctx.server)
        .await;

    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let result = ctx
        .catalog
        .create_database(
            &namespace,
            CreateDatabaseOptions {
                if_not_exists: false,
                comment: Some("test database".to_string()),
                location: Some("s3://bucket/db1".to_string()),
                properties: vec![("custom_prop".to_string(), "custom_value".to_string())],
            },
        )
        .await;

    assert!(result.is_ok());
    let db = result.unwrap();
    assert_eq!(db.database, vec!["db1".to_string()]);
    assert_eq!(db.comment, Some("test database".to_string()));
    assert_eq!(db.location, Some("s3://bucket/db1".to_string()));
    assert!(
        db.properties
            .iter()
            .any(|(k, v)| k == "custom_prop" && v == "custom_value")
    );

    Mock::given(method("POST"))
        .and(path(ctx.path("/namespaces").as_str()))
        .and(wiremock::matchers::body_json(serde_json::json!({
            "namespace": ["db1"],
        })))
        .respond_with(ResponseTemplate::new(409).set_body_json(serde_json::json!({
            "error": {
                "message": "Failed to create namespace: error in response: status code 409 Conflict",
                "type": "NamespaceAlreadyExistsException",
                "code": 409
            }
        })))
        .expect(1)
        .mount(&ctx.server)
        .await;

    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let result = ctx
        .catalog
        .create_database(
            &namespace,
            CreateDatabaseOptions {
                if_not_exists: false,
                comment: None,
                location: None,
                properties: vec![],
            },
        )
        .await;

    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("status code 409 Conflict"));

    Mock::given(method("POST"))
        .and(path(ctx.path("/namespaces").as_str()))
        .and(wiremock::matchers::body_json(serde_json::json!({
            "namespace": ["db1"],
            "properties": {
                "comment": "should be ignored",
                "location": "should be ignored"
            }
        })))
        .respond_with(ResponseTemplate::new(409).set_body_json(serde_json::json!({
            "error": {
                "message": "error in response: status code 409 Conflict",
                "type": "NamespaceAlreadyExistsException",
                "code": 409
            }
        })))
        .expect(1)
        .mount(&ctx.server)
        .await;

    Mock::given(method("GET"))
        .and(path(ctx.path("/namespaces/db1").as_str()))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
           "namespace": ["db1"],
           "properties": {
               "comment": "test database",
               "location": "s3://bucket/db1",
               "custom_prop": "custom_value"
           }
        })))
        .expect(1)
        .mount(&ctx.server)
        .await;

    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let result = ctx
        .catalog
        .create_database(
            &namespace,
            CreateDatabaseOptions {
                if_not_exists: true,
                comment: Some("should be ignored".to_string()),
                location: Some("should be ignored".to_string()),
                properties: vec![],
            },
        )
        .await;

    assert!(result.is_ok());
    let db = result.unwrap();
    assert_eq!(db.database, vec!["db1".to_string()]);
    assert_eq!(db.comment, Some("test database".to_string()));
    assert_eq!(db.location, Some("s3://bucket/db1".to_string()));
    assert!(
        db.properties
            .iter()
            .any(|(k, v)| k == "custom_prop" && v == "custom_value")
    );
}

#[tokio::test]
async fn test_create_database() {
    test_create_database_impl(None).await;
    test_create_database_impl(Some("test")).await;
}

async fn test_get_database_impl(name: Option<&str>) {
    let ctx = TestContext::new(name).await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

    ctx.mock_get_json(
        &ctx.path("/namespaces/db1"),
        serde_json::json!({
            "namespace": ["db1"],
            "properties": {
                "comment": "test database",
                "location": "s3://bucket/db1",
                "owner": "alice",
                "custom_prop": "custom_value"
            }
        }),
    )
    .await;

    let result = ctx.catalog.get_database(&namespace).await.unwrap();

    assert_eq!(result.database, vec!["db1".to_string()]);
    assert_eq!(result.comment, Some("test database".to_string()));
    assert_eq!(result.location, Some("s3://bucket/db1".to_string()));
    assert!(
        result
            .properties
            .iter()
            .any(|(k, v)| k == "comment" && v == "test database")
    );
    assert!(
        result
            .properties
            .iter()
            .any(|(k, v)| k == "location" && v == "s3://bucket/db1")
    );
    assert!(
        result
            .properties
            .iter()
            .any(|(k, v)| k == "owner" && v == "alice")
    );
    assert!(
        result
            .properties
            .iter()
            .any(|(k, v)| k == "custom_prop" && v == "custom_value")
    );

    ctx.mock_get_json(
        &ctx.path("/namespaces/db2"),
        serde_json::json!({
            "namespace": ["db2"],
            "properties": {}
        }),
    )
    .await;

    let namespace = Namespace::try_from(vec!["db2".to_string()]).unwrap();
    let result = ctx.catalog.get_database(&namespace).await.unwrap();

    assert_eq!(result.database, vec!["db2".to_string()]);
    assert_eq!(result.comment, None);
    assert_eq!(result.location, None);
    assert_eq!(result.properties.len(), 0);

    ctx.mock_get_json(
        &ctx.path("/namespaces/db3"),
        serde_json::json!({
            "namespace": ["db3"],
            "properties": {
                "COMMENT": "case insensitive",
                "LOCATION": "s3://bucket/db3"
            }
        }),
    )
    .await;

    let namespace = Namespace::try_from(vec!["db3".to_string()]).unwrap();
    let result = ctx.catalog.get_database(&namespace).await.unwrap();

    assert_eq!(result.database, vec!["db3".to_string()]);
    assert_eq!(result.comment, Some("case insensitive".to_string()));
    assert_eq!(result.location, Some("s3://bucket/db3".to_string()));
}

#[tokio::test]
async fn test_get_database() {
    test_get_database_impl(None).await;
    test_get_database_impl(Some("test")).await;
}

#[tokio::test]
async fn publish_deadline_is_checked_after_signing_even_on_the_auth_retry() {
    #[derive(Debug)]
    struct Signer(AtomicUsize);
    #[async_trait::async_trait]
    impl RequestSigner for Signer {
        async fn sign(
            &self,
            request: reqwest::Request,
        ) -> Result<reqwest::Request, Box<dyn std::error::Error + Send + Sync>> {
            if self.0.fetch_add(1, Ordering::SeqCst) == 1 {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Ok(request)
        }
    }
    let mut ctx = TestContext::new(Some("test")).await;
    ctx.catalog.resolved_catalog_config().await.unwrap();
    let signer = Arc::new(Signer(AtomicUsize::new(0)));
    ctx.catalog.signer = Some(signer.clone());
    Mock::given(method("POST"))
        .and(path(ctx.path("/namespaces/db1/tables/table1")))
        .respond_with(ResponseTemplate::new(401).set_body_string("unauthorized"))
        .expect(1)
        .mount(&ctx.server)
        .await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    let deadline = PublishDeadline::from_unix_millis(now.as_millis() as i64 + 1000);
    let err = ctx.commit_with_deadline(Some(deadline)).await.unwrap_err();
    assert!(matches!(err, CatalogError::CommitRejected(_)), "{err}");
    assert_eq!(signer.0.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn review_commit_does_not_follow_a_write_redirect_without_a_deadline() {
    let ctx = TestContext::new(Some("test")).await;
    Mock::given(method("POST"))
        .and(path(ctx.path("/namespaces/db1/tables/table1")))
        .respond_with(ResponseTemplate::new(307).insert_header("Location", "/replayed"))
        .mount(&ctx.server)
        .await;
    Mock::given(method("POST"))
        .and(path("/replayed"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(create_table_response_with_access_session_hints()),
        )
        .expect(0)
        .mount(&ctx.server)
        .await;
    let _ = ctx.commit_table().await;
}

#[tokio::test]
async fn review_gateway_timeout_and_unrecognized_server_errors_are_unknown() {
    for status in [408, 507, 599] {
        let ctx = TestContext::new(Some("test")).await;
        Mock::given(method("POST"))
            .and(path(ctx.path("/namespaces/db1/tables/table1")))
            .respond_with(ResponseTemplate::new(status))
            .mount(&ctx.server)
            .await;
        assert!(
            matches!(
                ctx.commit_table().await,
                Ok(LakehouseCommitOutcome::StateUnknown { .. })
            ),
            "{status}"
        );
    }
}

#[tokio::test]
async fn commit_reports_unknown_state_without_retrying() {
    for status in [200, 500, 502, 503, 504] {
        for json_body in [false, true] {
            let ctx = TestContext::new(Some("test")).await;
            let response = ResponseTemplate::new(status);
            let response = if json_body {
                response.set_body_json(serde_json::json!({
                    "error": {"code": status, "type": "ServerError", "message": "uncertain"}
                }))
            } else {
                response.set_body_string("invalid response body")
            };
            Mock::given(method("POST"))
                .and(path(ctx.path("/namespaces/db1/tables/table1")))
                .respond_with(response)
                .expect(1)
                .mount(&ctx.server)
                .await;

            assert!(
                matches!(
                    ctx.commit_table().await.unwrap(),
                    LakehouseCommitOutcome::StateUnknown { .. }
                ),
                "status {status}, JSON body {json_body}"
            );
        }
    }
}

#[tokio::test]
async fn commit_preserves_definite_failures() {
    for status in [400, 401, 403, 404, 409, 422, 429, 501] {
        let ctx = TestContext::new(Some("test")).await;
        Mock::given(method("POST"))
            .and(path(ctx.path("/namespaces/db1/tables/table1")))
            .respond_with(ResponseTemplate::new(status).set_body_string("rejected"))
            .expect(if status == 401 { 2 } else { 1 })
            .mount(&ctx.server)
            .await;

        let error = ctx.commit_table().await.unwrap_err();
        assert!(matches!(
            (status, error),
            (401, CatalogError::Unauthorized(_))
                | (403, CatalogError::Forbidden(_))
                | (404, CatalogError::NotFound(CatalogObject::Table, _))
                | (409, CatalogError::Conflict(_))
                | (429, CatalogError::RateLimited(_))
                | (400 | 422 | 501, CatalogError::External(_))
        ));
    }
}

#[tokio::test]
async fn commit_response_timeout_is_unknown() {
    let mut ctx = TestContext::new(Some("test")).await;
    ctx.catalog.resolved_catalog_config().await.unwrap();
    ctx.catalog.write_http_client =
        rest_http_client(reqwest::Client::builder(), Duration::from_millis(100), true).unwrap();
    Mock::given(method("POST"))
        .and(path(ctx.path("/namespaces/db1/tables/table1")))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(create_table_response_with_access_session_hints())
                .set_delay(std::time::Duration::from_secs(1)),
        )
        .expect(1)
        .mount(&ctx.server)
        .await;

    assert!(matches!(
        ctx.commit_table().await.unwrap(),
        LakehouseCommitOutcome::StateUnknown { .. }
    ));
}

#[tokio::test]
async fn a_commit_is_not_cut_off_at_the_time_limit_of_reads() {
    let mut ctx = TestContext::new(Some("test")).await;
    ctx.catalog.resolved_catalog_config().await.unwrap();
    ctx.catalog.http_client =
        rest_http_client(reqwest::Client::builder(), Duration::from_millis(100), true).unwrap();
    ctx.catalog.write_http_client =
        rest_http_client(reqwest::Client::builder(), Duration::from_secs(5), true).unwrap();
    Mock::given(method("POST"))
        .and(path(ctx.path("/namespaces/db1/tables/table1")))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(create_table_response_with_access_session_hints())
                .set_delay(Duration::from_millis(500)),
        )
        .expect(1)
        .mount(&ctx.server)
        .await;

    assert!(matches!(
        ctx.commit_table().await.unwrap(),
        LakehouseCommitOutcome::Committed { .. }
    ));
}

#[tokio::test]
async fn commit_connection_failure_is_definite() {
    let mut ctx = TestContext::new(Some("test")).await;
    ctx.catalog.resolved_catalog_config().await.unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    ctx.catalog.write_http_client = reqwest::Client::builder()
        .proxy(reqwest::Proxy::all(format!("http://{address}")).unwrap())
        .build()
        .unwrap();

    assert!(matches!(
        ctx.commit_table().await,
        Err(CatalogError::External(_))
    ));
}

#[tokio::test]
async fn commit_valid_response_is_committed() {
    let ctx = TestContext::new(Some("test")).await;
    ctx.mock_post_json(
        &ctx.path("/namespaces/db1/tables/table1"),
        create_table_response_with_access_session_hints(),
    )
    .await;
    assert!(matches!(
        ctx.commit_table().await.unwrap(),
        LakehouseCommitOutcome::Committed {
            payload: Some(_),
            ..
        }
    ));
}

fn error_with_status(status: reqwest::StatusCode) -> ApiError<()> {
    ApiError::Unknown(Box::new(crate::r#gen::Response {
        inner: (),
        status,
        headers: reqwest::header::HeaderMap::new(),
    }))
}

#[tokio::test]
async fn bootstrap_config_recovers_when_token_rotates_before_response() {
    let dir = TempDir::new().unwrap();
    let token_path = dir.path().join("token");
    std::fs::write(&token_path, "token-a").unwrap();

    let server = MockServer::start().await;
    let rotate_path = token_path.clone();
    Mock::given(method("GET"))
        .and(path("/v1/config"))
        .and(header("authorization", "Bearer token-a"))
        .respond_with(move |_req: &Request| {
            std::fs::write(&rotate_path, "token-b").unwrap();
            ResponseTemplate::new(401).set_body_json(serde_json::json!({
                "error": {
                    "message": "token expired",
                    "type": "NotAuthorizedException",
                    "code": 401
                }
            }))
        })
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/config"))
        .and(header("authorization", "Bearer token-b"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "overrides": { "warehouse": "s3://iceberg-catalog" },
            "defaults": {}
        })))
        .expect(1)
        .mount(&server)
        .await;

    let properties = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]);
    let catalog = IcebergRestCatalogProvider::try_new(
        String::new(),
        IcebergRestCatalogOptions {
            credentials: Arc::new(FileCatalogCredentials::new(&token_path)),
            properties,
            sigv4: None,
            table_state: TableStateOptions::default(),
            metadata_files: None,
            warehouse_location: None,
            gzip: true,
            vended_credentials: true,
        },
    )
    .unwrap();

    let config = catalog.resolved_catalog_config().await.unwrap();
    assert_eq!(config.warehouse().as_deref(), Some("s3://iceberg-catalog"));
    assert_eq!(std::fs::read_to_string(&token_path).unwrap(), "token-b");
}

#[tokio::test]
async fn table_load_classifies_fast_catalog_errors_after_auth_retry() {
    let ctx = TestContext::new(None).await;
    let config = ctx.catalog.resolved_catalog_config().await.unwrap();
    let endpoint = ctx.catalog.endpoint(config).unwrap();
    for status in [400, 401, 403, 404, 409, 429, 500, 503] {
        let table = format!("t{status}");
        Mock::given(method("GET"))
            .and(path(format!("/v1/namespaces/db/tables/{table}")))
            .respond_with(ResponseTemplate::new(status).set_body_json(serde_json::json!({
                "error": {"message": "catalog error", "type": "CatalogException", "code": status}
            })))
            .expect(if status == 401 { 2 } else { 1 })
            .mount(&ctx.server).await;
        let key = TableKey {
            namespace: "db".into(),
            table: table.clone(),
            data_access: None,
        };
        let outcome = fetch_table(&endpoint, None, key, None, table, None).await;
        assert!(
            match status {
                401 | 403 | 404 => matches!(outcome, Err(FetchError::Gone(_))),
                429 | 500 | 503 => matches!(outcome, Err(FetchError::Unavailable(_))),
                _ => matches!(outcome, Err(FetchError::Failed(_))),
            },
            "status {status}"
        );
    }
}

#[tokio::test]
async fn with_auth_retry_retries_once_on_unauthorized() {
    let ctx = TestContext::new(None).await;
    let calls = AtomicUsize::new(0);
    let outcome: Result<(), ApiError<()>> = ctx
        .catalog
        .with_auth_retry(|_client| {
            let attempt = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if attempt == 0 {
                    Err(error_with_status(reqwest::StatusCode::UNAUTHORIZED))
                } else {
                    Ok(())
                }
            }
        })
        .await
        .unwrap();
    assert!(outcome.is_ok());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn with_auth_retry_does_not_retry_more_than_once() {
    let ctx = TestContext::new(None).await;
    let calls = AtomicUsize::new(0);
    let outcome: Result<(), ApiError<()>> = ctx
        .catalog
        .with_auth_retry(|_client| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move { Err(error_with_status(reqwest::StatusCode::UNAUTHORIZED)) }
        })
        .await
        .unwrap();
    assert!(outcome.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn with_auth_retry_does_not_retry_non_unauthorized() {
    let ctx = TestContext::new(None).await;
    let calls = AtomicUsize::new(0);
    let outcome: Result<(), ApiError<()>> = ctx
        .catalog
        .with_auth_retry(|_client| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move {
                Err(error_with_status(
                    reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                ))
            }
        })
        .await
        .unwrap();
    assert!(outcome.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn drop_database_cascade_recovers_when_token_rotates_midway() {
    let dir = TempDir::new().unwrap();
    let token_path = dir.path().join("token");
    std::fs::write(&token_path, "token-a").unwrap();

    let server = MockServer::start().await;

    // Bootstrap config. Reachable with the original token.
    Mock::given(method("GET"))
        .and(path("/v1/config"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "overrides": { "warehouse": "s3://iceberg-catalog" },
            "defaults": { "view-endpoints-supported": "true" }
        })))
        .mount(&server)
        .await;

    // The namespace still holds one table when the cascade begins. Listing
    // is authorized with the original token.
    Mock::given(method("GET"))
        .and(path("/v1/namespaces/dbc/tables"))
        .and(header("authorization", "Bearer token-a"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "identifiers": [ { "namespace": ["dbc"], "name": "t1" } ]
        })))
        .mount(&server)
        .await;

    // The first drop of the table arrives with the old token. The server
    // rejects it with 401 and, at that moment, the projected token file
    // rotates to a new value (as kubelet would swap it).
    let rotate_path = token_path.clone();
    Mock::given(method("DELETE"))
        .and(path("/v1/namespaces/dbc/tables/t1"))
        .and(header("authorization", "Bearer token-a"))
        .respond_with(move |_req: &Request| {
            std::fs::write(&rotate_path, "token-b").unwrap();
            ResponseTemplate::new(401).set_body_json(serde_json::json!({
                "error": {
                    "message": "token expired",
                    "type": "NotAuthorizedException",
                    "code": 401
                }
            }))
        })
        .expect(1)
        .mount(&server)
        .await;

    // The retry re-reads the rotated token and is authorized.
    Mock::given(method("DELETE"))
        .and(path("/v1/namespaces/dbc/tables/t1"))
        .and(header("authorization", "Bearer token-b"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&server)
        .await;

    // The remaining cascade requests all use the rotated token.
    Mock::given(method("GET"))
        .and(path("/v1/namespaces/dbc/views"))
        .and(header("authorization", "Bearer token-b"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "identifiers": []
        })))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("DELETE"))
        .and(path("/v1/namespaces/dbc"))
        .and(header("authorization", "Bearer token-b"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&server)
        .await;

    let props = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]);
    let options = IcebergRestCatalogOptions {
        credentials: Arc::new(FileCatalogCredentials::new(&token_path)),
        properties: props,
        sigv4: None,
        table_state: TableStateOptions::default(),
        metadata_files: None,
        warehouse_location: None,
        gzip: true,
        vended_credentials: true,
    };
    let catalog = IcebergRestCatalogProvider::try_new(String::new(), options).unwrap();

    let namespace = Namespace::try_from(vec!["dbc".to_string()]).unwrap();
    let result = catalog
        .drop_database(
            &namespace,
            DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            },
        )
        .await;

    assert!(result.is_ok(), "cascade drop should succeed: {result:?}");
    // The rotated token is the one the file ends up holding, and every
    // mounted request expectation (including the retried table drop) is
    // verified when the server is dropped.
    assert_eq!(
        std::fs::read_to_string(&token_path).unwrap(),
        "token-b".to_string()
    );
}

fn glue_signing_options() -> SigV4Options {
    SigV4Options {
        region: "us-west-2".to_string(),
        service: Some("glue".to_string()),
    }
}

async fn glue_guard_context(column: &str) -> (TempDir, TestContext) {
    let directory = TempDir::new().unwrap();
    let location = format!("file://{}/v1.metadata.json", directory.path().display());
    let mut recorded = metadata_with_snapshots("s3://bucket/table/", &[1]);
    recorded["schemas"][0]["fields"][0]["name"] = serde_json::json!(column);
    std::fs::write(
        directory.path().join("v1.metadata.json"),
        serde_json::to_vec(&recorded).unwrap(),
    )
    .unwrap();
    let loaded = ResponseTemplate::new(200).set_body_json(serde_json::json!({
        "metadata-location": location,
        "metadata": metadata_with_snapshots("s3://bucket/table/", &[1]),
    }));
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/config"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"defaults":{},"overrides":{}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/namespaces/db1/tables/table1"))
        .respond_with(loaded)
        .mount(&server)
        .await;
    let mut catalog = IcebergRestCatalogProvider::try_new(
        "test".to_string(),
        test_options(HashMap::from([(
            REST_CATALOG_PROP_URI.to_string(),
            server.uri(),
        )])),
    )
    .unwrap();
    catalog.options.sigv4 = Some(glue_signing_options());
    catalog.options.metadata_files = Some(Arc::new(TableMetadataFiles {
        prefetch_on_refresh: true,
        object_stores: Arc::new(
            datafusion::execution::object_store::DefaultObjectStoreRegistry::new(),
        ),
        cache: Arc::new(lakeserve_iceberg::cache::IcebergMetadataCache::new(
            &Default::default(),
        )),
    }));
    let context = TestContext {
        name: "test".to_string(),
        server,
        catalog,
    };
    (directory, context)
}

#[tokio::test]
async fn glue_schema_guard_rejects_existing_spelling_before_append_and_properties() {
    let (_directory, context) = glue_guard_context("ShopID").await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let status = context
        .catalog
        .get_table(&namespace, "table1")
        .await
        .unwrap();
    let TableKind::Table { columns, .. } = status.kind else {
        panic!("not a table");
    };
    assert_eq!(columns[0].name, "ShopID");
    let error = context.commit_table().await.unwrap_err();
    assert!(matches!(&error, CatalogError::CommitRejected(_)), "{error}");
    assert!(error.to_string().contains("publication refused"), "{error}");
    let error = context
        .catalog
        .alter_table(
            &namespace,
            "table1",
            AlterTableOptions::SetTableProperties {
                properties: vec![("probe".to_string(), "true".to_string())],
            },
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("publication refused"), "{error}");
    assert!(
        context
            .server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|r| r.method.as_str() != "POST")
    );
}

#[tokio::test]
async fn glue_schema_guard_rejects_unreadable_authoritative_metadata() {
    let (directory, context) = glue_guard_context("id").await;
    std::fs::remove_file(directory.path().join("v1.metadata.json")).unwrap();
    let error = context.commit_table().await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("cannot verify authoritative metadata"),
        "{error}"
    );
    assert!(
        context
            .server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|r| r.method.as_str() != "POST")
    );
}

#[tokio::test]
async fn glue_schema_guard_checks_create_replace_and_nested_requested_schemas() {
    let (_directory, context) = glue_guard_context("id").await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let nested = DataType::Struct(
        vec![Arc::new(arrow::datatypes::Field::new(
            "Inner",
            DataType::Int64,
            true,
        ))]
        .into(),
    );
    for data_type in [
        nested.clone(),
        DataType::List(Arc::new(arrow::datatypes::Field::new(
            "item",
            nested.clone(),
            true,
        ))),
        DataType::Map(
            Arc::new(arrow::datatypes::Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Arc::new(arrow::datatypes::Field::new("key", DataType::Utf8, false)),
                        Arc::new(arrow::datatypes::Field::new("value", nested, true)),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        ),
    ] {
        let mut options = simple_create_table_options();
        options.phase = CreateTablePhase::Statement;
        options.columns[0].data_type = data_type;
        let request = create_table_request("new", options.clone()).unwrap();
        let error = context
            .catalog
            .send_create_table(&namespace, &request, None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Inner"), "{error}");
        let mut commit = serde_json::from_value(serde_json::json!({
            "requirements": [{"type":"assert-create"}],
            "updates": [{"action":"add-schema", "schema": request.schema}],
        }))
        .unwrap();
        let error = context
            .catalog
            .validate_glue_commit(&namespace, "new", &mut commit)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Inner"), "{error}");
        options.mode = spec::CreateTableMode::Replace;
        let error = context
            .catalog
            .create_table(&namespace, "table1", options)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Inner"), "{error}");
    }
    assert!(
        context
            .server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|r| r.method.as_str() != "POST")
    );
}

#[tokio::test]
async fn glue_schema_guard_rejects_rename_and_registration_before_publication() {
    let (directory, context) = glue_guard_context("id").await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let error = context
        .catalog
        .alter_table(
            &namespace,
            "table1",
            AlterTableOptions::AlterColumns {
                changes: vec![spec::ColumnChange::Rename {
                    path: vec!["id".to_string()],
                    name: "Renamed".to_string(),
                }],
                case_sensitive: true,
            },
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Renamed"), "{error}");
    let mut schema = metadata_with_snapshots("s3://bucket/table/", &[1])["schemas"][0].clone();
    schema["fields"][0]["name"] = serde_json::json!("Renamed");
    let mut request = serde_json::from_value(serde_json::json!({
        "requirements": [], "updates": [{"action":"add-schema", "schema":schema}],
    }))
    .unwrap();
    let error = context
        .catalog
        .validate_glue_commit(&namespace, "table1", &mut request)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Renamed"), "{error}");
    let mut recorded = metadata_with_snapshots("s3://bucket/table/", &[1]);
    recorded["schemas"][0] = schema;
    let path = directory.path().join("registered.metadata.json");
    std::fs::write(&path, serde_json::to_vec(&recorded).unwrap()).unwrap();
    let mut options = simple_create_table_options();
    options.phase = CreateTablePhase::Statement;
    options.properties.push((
        METADATA_LOCATION_KEY.to_string(),
        format!("file://{}", path.display()),
    ));
    let error = context
        .catalog
        .create_table(&namespace, "new", options)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Renamed"), "{error}");
    assert!(
        context
            .server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|r| r.method.as_str() != "POST")
    );
}

#[tokio::test]
async fn glue_schema_guard_allows_lowercase_with_schema_precondition() {
    let (_directory, context) = glue_guard_context("id").await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    let mut request = serde_json::from_value(serde_json::json!({
        "requirements": [], "updates": [{"action":"set-properties", "updates":{"probe":"true"}}],
    }))
    .unwrap();
    context
        .catalog
        .validate_glue_commit(&namespace, "table1", &mut request)
        .await
        .unwrap();
    assert!(
        serde_json::to_value(request.requirements)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .any(|r| { r["type"] == "assert-current-schema-id" && r["current-schema-id"] == 0 })
    );
}

#[test]
fn a_create_request_refuses_a_version_3_type_in_a_version_2_table() {
    let options = |format_version: &str| {
        let mut options = simple_create_table_options();
        options.columns[0].name = "event_time".to_string();
        options.columns[0].data_type =
            DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None);
        options.properties = vec![("format-version".to_string(), format_version.to_string())];
        options
    };
    let error = create_table_request("t", options("2")).unwrap_err();
    assert!(matches!(error, CatalogError::InvalidArgument(_)), "{error}");
    assert!(
        error.to_string().contains(
            "Invalid schema for v2:\n- Invalid type for event_time: timestamp_ns is not supported until v3\n\
                 To use these columns, create the table with TBLPROPERTIES ('format-version' = '3')."
        ),
        "{error}"
    );
    create_table_request("t", options("3")).unwrap();
}

#[tokio::test]
async fn glue_schema_guard_does_not_infer_glue_from_urls_or_other_signing_services() {
    let (_directory, mut context) = glue_guard_context("ID").await;
    let schema = create_table_request("table", {
        let mut options = simple_create_table_options();
        options.columns[0].name = "ID".to_string();
        options
    })
    .unwrap()
    .schema;
    for service in [None, Some("execute-api"), Some("s3tables")] {
        context.catalog.options.sigv4.as_mut().unwrap().service = service.map(str::to_string);
        context.catalog.validate_glue_schema(&schema).unwrap();
    }
    context.catalog.options.sigv4 = None;
    context.catalog.options.properties.insert(
        REST_CATALOG_PROP_URI.to_string(),
        "https://glue.us-west-2.amazonaws.com/iceberg".to_string(),
    );
    context.catalog.validate_glue_schema(&schema).unwrap();
}

#[tokio::test]
async fn glue_schema_guard_stale_safe_schema_conflicts_at_publication() {
    let (directory, context) = glue_guard_context("id").await;
    let location = directory.path().join("v1.metadata.json");
    let initial = std::fs::read(&location).unwrap();
    let publications = Arc::new(AtomicUsize::new(0));
    let published = Arc::clone(&publications);
    Mock::given(method("POST"))
        .and(path("/v1/namespaces/db1/tables/table1"))
        .respond_with(move |request: &Request| {
            let request: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
            let mut current = metadata_with_snapshots("s3://bucket/table/", &[1]);
            current["current-schema-id"] = serde_json::json!(1);
            current["schemas"][0]["schema-id"] = serde_json::json!(1);
            current["schemas"][0]["fields"][0]["name"] = serde_json::json!("NewName");
            let conflict = request["requirements"].as_array().unwrap().iter().any(|requirement| {
                (requirement["type"] == "assert-current-schema-id"
                    && requirement["current-schema-id"] != current["current-schema-id"])
                    || (requirement["type"] == "assert-table-uuid"
                        && requirement["uuid"] != current["table-uuid"])
            });
            if conflict {
                ResponseTemplate::new(409).set_body_json(serde_json::json!({
                    "error": {"message":"schema changed before publication", "type":"CommitFailedException", "code":409},
                }))
            } else {
                published.fetch_add(1, Ordering::SeqCst);
                table_committed()
            }
        })
        .expect(1)
        .mount(&context.server)
        .await;
    let error = context.commit_table().await.unwrap_err();
    assert!(matches!(error, CatalogError::Conflict(_)), "{error}");
    assert_eq!(publications.load(Ordering::SeqCst), 0);
    assert_eq!(std::fs::read(location).unwrap(), initial);
    let requests = context.server.received_requests().await.unwrap();
    let posted = requests
        .iter()
        .find(|request| request.method.as_str() == "POST")
        .unwrap();
    let posted: serde_json::Value = serde_json::from_slice(&posted.body).unwrap();
    assert!(
        posted["requirements"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["type"] == "assert-table-uuid")
    );
    assert!(
        posted["requirements"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["type"] == "assert-current-schema-id" && r["current-schema-id"] == 0)
    );
}

#[tokio::test]
async fn glue_schema_guard_keeps_same_and_conflicting_caller_preconditions() {
    let (_directory, context) = glue_guard_context("id").await;
    let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
    for (uuid, schema_id) in [
        ("12345678-1234-1234-1234-123456789012", 0),
        ("87654321-4321-4321-4321-210987654321", 7),
    ] {
        let original = serde_json::json!([
            {"type":"assert-table-uuid", "uuid":uuid},
            {"type":"assert-current-schema-id", "current-schema-id":schema_id},
        ]);
        let mut request = serde_json::from_value(serde_json::json!({
            "requirements":original, "updates":[],
        }))
        .unwrap();
        context
            .catalog
            .validate_glue_commit(&namespace, "table1", &mut request)
            .await
            .unwrap();
        let requirements = serde_json::to_value(request.requirements).unwrap();
        let requirements = requirements.as_array().unwrap();
        assert_eq!(&requirements[..2], original.as_array().unwrap());
        assert_eq!(requirements.len(), 4);
        assert_eq!(
            requirements[2],
            serde_json::json!({"type":"assert-table-uuid", "uuid":"12345678-1234-1234-1234-123456789012"})
        );
        assert_eq!(
            requirements[3],
            serde_json::json!({"type":"assert-current-schema-id", "current-schema-id":0})
        );
    }
}

#[tokio::test]
async fn glue_schema_guard_checks_historical_schemas_too() {
    let (directory, context) = glue_guard_context("id").await;
    let location = directory.path().join("history.metadata.json");
    let mut metadata = metadata_with_snapshots("s3://bucket/table/", &[1]);
    let mut historical = metadata["schemas"][0].clone();
    historical["schema-id"] = serde_json::json!(1);
    historical["fields"][0]["name"] = serde_json::json!("HistoricalName");
    metadata["schemas"].as_array_mut().unwrap().push(historical);
    std::fs::write(&location, serde_json::to_vec(&metadata).unwrap()).unwrap();
    let error = context
        .catalog
        .validate_glue_metadata_location(&format!("file://{}", location.display()))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("HistoricalName"), "{error}");
}
