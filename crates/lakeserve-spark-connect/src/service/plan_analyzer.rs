use datafusion::arrow::datatypes::SchemaRef;
use datafusion::logical_expr::InvariantLevel;
use datafusion::optimizer::AnalyzerRule;
use datafusion::optimizer::analyzer::function_rewrite::ApplyFunctionRewrites;
use datafusion::prelude::SessionContext;
use lakeserve_common::spec;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::rename::schema::rename_schema;
use lakeserve_common_datafusion::session::user_defined_type::ClientUserDefinedTypes;
use lakeserve_plan::explain::{ExplainOptions, explain_string};
use lakeserve_plan::resolver::PlanResolver;
use lakeserve_plan::resolver::plan::NamedPlan;
use log::warn;

use crate::config::SPARK_VERSION;
use crate::error::{ProtoFieldExt, SparkError, SparkResult};
use crate::proto::data_type::parse_spark_data_type;
use crate::proto::data_type_json::parse_spark_json_data_type;
use crate::schema::{to_ddl_string, to_spark_schema, to_tree_string};
use crate::session::SparkSession;
use crate::spark::connect as sc;
use crate::spark::connect::analyze_plan_request::explain::ExplainMode;
use crate::spark::connect::analyze_plan_request::{
    DdlParse as DdlParseRequest, Explain as ExplainRequest,
    GetStorageLevel as GetStorageLevelRequest, InputFiles as InputFilesRequest,
    IsLocal as IsLocalRequest, IsStreaming as IsStreamingRequest, JsonToDdl as JsonToDdlRequest,
    Persist as PersistRequest, SameSemantics as SameSemanticsRequest, Schema as SchemaRequest,
    SemanticHash as SemanticHashRequest, SparkVersion as SparkVersionRequest,
    TreeString as TreeStringRequest, Unpersist as UnpersistRequest,
};
use crate::spark::connect::analyze_plan_response::{
    DdlParse as DdlParseResponse, Explain as ExplainResponse,
    GetStorageLevel as GetStorageLevelResponse, InputFiles as InputFilesResponse,
    IsLocal as IsLocalResponse, IsStreaming as IsStreamingResponse, JsonToDdl as JsonToDdlResponse,
    Persist as PersistResponse, SameSemantics as SameSemanticsResponse, Schema as SchemaResponse,
    SemanticHash as SemanticHashResponse, SparkVersion as SparkVersionResponse,
    TreeString as TreeStringResponse, Unpersist as UnpersistResponse,
};
use crate::spark::connect::{StorageLevel, plan};

async fn analyze_schema(ctx: &SessionContext, plan: sc::Plan) -> SparkResult<sc::DataType> {
    let schema = analyzed_schema(ctx, plan.try_into()?).await?;
    // A session that does not keep its client's user-defined types sends none.
    let types = ctx
        .extension::<ClientUserDefinedTypes>()
        .unwrap_or_default();
    to_spark_schema(schema, &types)
}

/// The Arrow schema of the rows of `plan`, as execution analyzes it.
async fn analyzed_schema(ctx: &SessionContext, plan: spec::QueryPlan) -> SparkResult<SchemaRef> {
    let spark = ctx.extension::<SparkSession>()?;
    let resolver = PlanResolver::new(ctx, spark.plan_config()?);
    let NamedPlan { mut plan, fields } =
        resolver.resolve_named_plan(spec::Plan::Query(plan)).await?;
    let session_state = ctx.state();
    let analyzer = session_state.analyzer();
    let config = session_state.config_options();
    // Apply the same analysis rules as execution so coercion and UDF resolution
    // determine the final schema. Do not validate executable invariants here:
    // DataFusion recursively checks subqueries both explicitly and through
    // apply_with_subqueries, making that validation exponential in nesting depth.
    // Execution still performs its normal validation before optimization.
    plan.check_invariants(InvariantLevel::Always)?;
    if !analyzer.function_rewrites.is_empty() {
        plan = ApplyFunctionRewrites::new(analyzer.function_rewrites.clone())
            .analyze(plan, config.as_ref())?;
    }
    for rule in &analyzer.rules {
        plan = rule
            .analyze(plan, config.as_ref())
            .map_err(|error| error.context(rule.name()))?;
    }
    Ok(if let Some(fields) = fields {
        rename_schema(plan.schema().inner(), fields.as_slice())?
    } else {
        plan.schema().inner().clone()
    })
}

/// The Arrow schema of the rows that the SQL statement `sql` returns if it is a query, which is
/// resolved and analyzed but not run; `None` if it is a command.
pub(crate) async fn analyze_sql_schema(
    ctx: &SessionContext,
    sql: String,
) -> SparkResult<Option<SchemaRef>> {
    let relation = sc::Relation {
        common: None,
        rel_type: Some(sc::relation::RelType::Sql(sc::Sql {
            query: sql,
            ..Default::default()
        })),
    };
    match relation.try_into()? {
        spec::Plan::Query(plan) => Ok(Some(analyzed_schema(ctx, plan).await?)),
        spec::Plan::Command(_) => Ok(None),
    }
}

pub(crate) async fn handle_analyze_schema(
    ctx: &SessionContext,
    request: SchemaRequest,
) -> SparkResult<SchemaResponse> {
    let SchemaRequest { plan } = request;
    let plan = plan.required("plan")?;
    let schema = analyze_schema(ctx, plan).await?;
    Ok(SchemaResponse {
        schema: Some(schema),
    })
}

pub(crate) async fn handle_analyze_explain(
    ctx: &SessionContext,
    request: ExplainRequest,
) -> SparkResult<ExplainResponse> {
    let spark = ctx.extension::<SparkSession>()?;
    let ExplainRequest { plan, explain_mode } = request;
    let plan = plan.required("plan")?;
    let explain_mode = ExplainMode::try_from(explain_mode)?;
    let spec_mode = explain_mode.try_into()?;
    let options = ExplainOptions::from_mode(spec_mode);
    let explain = explain_string(
        ctx,
        spark.plan_config()?,
        spec::Plan::Query(plan.try_into()?),
        options,
    )
    .await?;
    Ok(ExplainResponse {
        explain_string: explain.output,
    })
}

pub(crate) async fn handle_analyze_tree_string(
    ctx: &SessionContext,
    request: TreeStringRequest,
) -> SparkResult<TreeStringResponse> {
    let TreeStringRequest { plan, level } = request;
    let plan = plan.required("plan")?;
    let schema = analyze_schema(ctx, plan).await?;
    Ok(TreeStringResponse {
        tree_string: to_tree_string(&schema, level),
    })
}

pub(crate) async fn handle_analyze_is_local(
    _ctx: &SessionContext,
    request: IsLocalRequest,
) -> SparkResult<IsLocalResponse> {
    let IsLocalRequest { plan } = request;
    let plan = plan.required("plan")?;
    let is_local = analyze_is_local(plan)?;
    Ok(IsLocalResponse { is_local })
}

pub(crate) async fn handle_analyze_is_streaming(
    _ctx: &SessionContext,
    request: IsStreamingRequest,
) -> SparkResult<IsStreamingResponse> {
    let IsStreamingRequest { plan } = request;
    let plan = plan.required("plan")?;
    let is_streaming = analyze_is_streaming(plan)?;
    Ok(IsStreamingResponse { is_streaming })
}

pub(crate) async fn handle_analyze_input_files(
    ctx: &SessionContext,
    request: InputFilesRequest,
) -> SparkResult<InputFilesResponse> {
    let InputFilesRequest { plan } = request;
    let plan = plan.required("plan")?;
    let spark = ctx.extension::<SparkSession>()?;
    let resolver = PlanResolver::new(ctx, spark.plan_config()?);
    let NamedPlan { plan, .. } = resolver
        .resolve_named_plan(spec::Plan::Query(plan.try_into()?))
        .await?;
    let files = lakeserve_data_source::listing::input_files::input_files(ctx, plan).await?;
    Ok(InputFilesResponse { files })
}

pub(crate) async fn handle_analyze_spark_version(
    _ctx: &SessionContext,
    _request: SparkVersionRequest,
) -> SparkResult<SparkVersionResponse> {
    Ok(SparkVersionResponse {
        version: SPARK_VERSION.to_string(),
    })
}

pub(crate) async fn handle_analyze_ddl_parse(
    ctx: &SessionContext,
    request: DdlParseRequest,
) -> SparkResult<DdlParseResponse> {
    let data_type = parse_spark_data_type(request.ddl_string.as_str())?;
    let spark = ctx.extension::<SparkSession>()?;
    let resolver = PlanResolver::new(ctx, spark.plan_config()?);
    let data_type = resolver.resolve_data_type_for_plan(&data_type)?;
    Ok(DdlParseResponse {
        parsed: Some(data_type.try_into()?),
    })
}

pub(crate) async fn handle_analyze_same_semantics(
    _ctx: &SessionContext,
    _request: SameSemanticsRequest,
) -> SparkResult<SameSemanticsResponse> {
    Err(SparkError::todo("handle analyze same semantics"))
}

pub(crate) async fn handle_analyze_semantic_hash(
    _ctx: &SessionContext,
    _request: SemanticHashRequest,
) -> SparkResult<SemanticHashResponse> {
    Err(SparkError::todo("handle analyze semantic hash"))
}

pub(crate) async fn handle_analyze_persist(
    _ctx: &SessionContext,
    _request: PersistRequest,
) -> SparkResult<PersistResponse> {
    // TODO: Implement
    warn!("Persist operation is not yet supported and is a no-op");
    Ok(PersistResponse {})
}

pub(crate) async fn handle_analyze_unpersist(
    _ctx: &SessionContext,
    _request: UnpersistRequest,
) -> SparkResult<UnpersistResponse> {
    // TODO: Implement
    warn!("Unpersist operation is not yet supported and is a no-op");
    Ok(UnpersistResponse {})
}

pub(crate) async fn handle_analyze_get_storage_level(
    _ctx: &SessionContext,
    _request: GetStorageLevelRequest,
) -> SparkResult<GetStorageLevelResponse> {
    Ok(GetStorageLevelResponse {
        storage_level: Some(StorageLevel {
            use_disk: false,
            use_memory: true,
            use_off_heap: true,
            deserialized: false,
            replication: 1,
        }),
    })
}

pub(crate) async fn handle_analyze_json_to_ddl(
    _ctx: &SessionContext,
    request: JsonToDdlRequest,
) -> SparkResult<JsonToDdlResponse> {
    let data_type = parse_spark_json_data_type(&request.json_string)?;
    let ddl_string = to_ddl_string(&data_type)?;
    Ok(JsonToDdlResponse { ddl_string })
}

fn analyze_is_local(plan: sc::Plan) -> SparkResult<bool> {
    let sc::Plan { op_type: op } = plan;
    match op.required("plan op")? {
        plan::OpType::Command(_) => Ok(true),
        plan::OpType::Root(relation) => {
            let plan: spec::Plan = relation.try_into()?;
            Ok(matches!(
                plan,
                spec::Plan::Command(_)
                    | spec::Plan::Query(spec::QueryPlan {
                        node: spec::QueryNode::LocalRelation { .. }
                            | spec::QueryNode::CachedLocalRelation { .. },
                        ..
                    })
            ))
        }
        plan::OpType::CompressedOperation(_) => {
            Err(SparkError::unsupported("compressed operation"))
        }
    }
}

fn analyze_is_streaming(plan: sc::Plan) -> SparkResult<bool> {
    let sc::Plan { op_type: op } = plan;
    match op.required("plan op")? {
        plan::OpType::Command(_) => Ok(false),
        plan::OpType::Root(relation) => {
            let plan: spec::Plan = relation.try_into()?;
            match plan {
                spec::Plan::Command(_) => Ok(false),
                spec::Plan::Query(query) => Ok(is_streaming_query_plan(&query)),
            }
        }
        plan::OpType::CompressedOperation(_) => {
            Err(SparkError::unsupported("compressed operation"))
        }
    }
}

fn is_streaming_query_plan(plan: &spec::QueryPlan) -> bool {
    is_streaming_query_node(&plan.node)
}

fn is_streaming_query_node(node: &spec::QueryNode) -> bool {
    match node {
        spec::QueryNode::Read { is_streaming, .. } => *is_streaming,
        // leaf nodes with no query plan inputs
        spec::QueryNode::LocalRelation { .. }
        | spec::QueryNode::CachedLocalRelation { .. }
        | spec::QueryNode::CachedRemoteRelation { .. }
        | spec::QueryNode::Range(_)
        | spec::QueryNode::Empty { .. }
        | spec::QueryNode::Values(_)
        | spec::QueryNode::CommonInlineUserDefinedTableFunction(_) => false,
        // single required input
        spec::QueryNode::Filter { input, .. }
        | spec::QueryNode::Sort { input, .. }
        | spec::QueryNode::Limit { input, .. }
        | spec::QueryNode::SubqueryAlias { input, .. }
        | spec::QueryNode::Repartition { input, .. }
        | spec::QueryNode::ToDf { input, .. }
        | spec::QueryNode::WithColumnsRenamed { input, .. }
        | spec::QueryNode::Drop { input, .. }
        | spec::QueryNode::Tail { input, .. }
        | spec::QueryNode::WithColumns { input, .. }
        | spec::QueryNode::Hint { input, .. }
        | spec::QueryNode::ToSchema { input, .. }
        | spec::QueryNode::RepartitionByExpression { input, .. }
        | spec::QueryNode::ScriptTransformation { input, .. }
        | spec::QueryNode::MapPartitions { input, .. }
        | spec::QueryNode::CollectMetrics { input, .. }
        | spec::QueryNode::FillNa { input, .. }
        | spec::QueryNode::DropNa { input, .. }
        | spec::QueryNode::Replace { input, .. }
        | spec::QueryNode::StatSummary { input, .. }
        | spec::QueryNode::StatDescribe { input, .. }
        | spec::QueryNode::StatCrosstab { input, .. }
        | spec::QueryNode::StatCov { input, .. }
        | spec::QueryNode::StatCorr { input, .. }
        | spec::QueryNode::StatApproxQuantile { input, .. }
        | spec::QueryNode::StatFreqItems { input, .. }
        | spec::QueryNode::StatSampleBy { input, .. }
        | spec::QueryNode::WithParameters { input, .. }
        | spec::QueryNode::PipeInput { input }
        | spec::QueryNode::TableAlias { input, .. }
        | spec::QueryNode::TableSample { input, .. } => is_streaming_query_plan(input),
        // single optional input - None input means no source, which is not streaming
        spec::QueryNode::Project { input, .. } | spec::QueryNode::LateralView { input, .. } => {
            input.as_ref().is_some_and(|i| is_streaming_query_plan(i))
        }
        // nested struct with single input
        spec::QueryNode::Aggregate(agg) => is_streaming_query_plan(&agg.input),
        spec::QueryNode::Sample(s) => is_streaming_query_plan(&s.input),
        spec::QueryNode::Deduplicate(d) => is_streaming_query_plan(&d.input),
        spec::QueryNode::Pivot(p) => is_streaming_query_plan(&p.input),
        spec::QueryNode::Unpivot(u) => is_streaming_query_plan(&u.input),
        spec::QueryNode::Transpose(t) => is_streaming_query_plan(&t.input),
        spec::QueryNode::Parse(p) => is_streaming_query_plan(&p.input),
        spec::QueryNode::WithWatermark(w) => is_streaming_query_plan(&w.input),
        spec::QueryNode::ApplyInPandasWithState(a) => is_streaming_query_plan(&a.input),
        spec::QueryNode::NamedWindows { input, windows: _ } => is_streaming_query_plan(input),
        // multiple inputs
        spec::QueryNode::Join(j) => {
            is_streaming_query_plan(&j.left) || is_streaming_query_plan(&j.right)
        }
        spec::QueryNode::AsOfJoin(j) => {
            is_streaming_query_plan(&j.left) || is_streaming_query_plan(&j.right)
        }
        spec::QueryNode::NearestByJoin(j) => {
            is_streaming_query_plan(&j.left) || is_streaming_query_plan(&j.right)
        }
        spec::QueryNode::SetOperation(s) => {
            is_streaming_query_plan(&s.left) || is_streaming_query_plan(&s.right)
        }
        spec::QueryNode::UnionAll { inputs } => inputs.iter().any(is_streaming_query_plan),
        spec::QueryNode::CoGroupMap(c) => {
            is_streaming_query_plan(&c.input) || is_streaming_query_plan(&c.other)
        }
        spec::QueryNode::GroupMap(g) => {
            is_streaming_query_plan(&g.input)
                || g.initial_input
                    .as_ref()
                    .is_some_and(|i| is_streaming_query_plan(i))
        }
        spec::QueryNode::WithCtes { input, ctes, .. } => {
            is_streaming_query_plan(input)
                || ctes.iter().any(|cte| is_streaming_query_plan(&cte.query))
        }
        spec::QueryNode::WithRelations { root, references } => {
            is_streaming_query_plan(root) || references.iter().any(is_streaming_query_plan)
        }
        spec::QueryNode::LateralJoin { left, right, .. } => {
            is_streaming_query_plan(left) || is_streaming_query_plan(right)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::Duration;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::ipc::writer::FileWriter;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::prelude::SessionConfig;
    use lakeserve_data_source::formats::arrow::ArrowDataSource;
    use lakeserve_data_source::formats::parquet::ParquetDataSource;
    use lakeserve_source::datasource::DataSourceRegistry;

    use super::*;
    use crate::session::SparkSessionOptions;
    use crate::spark::connect::data_type::Kind;
    use crate::spark::connect::read::{DataSource, ReadType};

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    const PICKLE: &str = "gASVcGlja2xlZCBjbGFzcw==";

    /// The UDT metadata that the plan resolver keeps for a Python user-defined type of `PICKLE`.
    fn udt_metadata() -> SparkResult<String> {
        Ok(serde_json::to_string(&spec::SparkUdtMetadata {
            jvm_class: None,
            python_class: Some("app.PointUDT".to_string()),
            serialized_python_class: Some(PICKLE.to_string()),
        })?)
    }

    /// A Spark session that reads Arrow and Parquet files.
    fn session() -> SparkResult<SessionContext> {
        let spark = SparkSession::try_new(
            "s".to_string(),
            "u".to_string(),
            SparkSessionOptions {
                execution_heartbeat_interval: Duration::from_secs(3600),
                reattach_timeout: Duration::from_secs(60),
            },
        )?;
        let registry = DataSourceRegistry::new();
        registry.register_data_source(Arc::new(ArrowDataSource::default()))?;
        registry.register_data_source(Arc::new(ParquetDataSource::default()))?;
        let config = SessionConfig::new()
            .with_extension(Arc::new(spark))
            .with_extension(Arc::new(registry))
            .with_extension(Arc::new(ClientUserDefinedTypes::new()));
        Ok(SessionContext::new_with_config(config))
    }

    /// A file schema whose column `top` and field `nested.point` carry `metadata` as UDT
    /// metadata, as a file that someone else wrote may.
    fn file_schema(metadata: &str) -> Arc<Schema> {
        let udt = |name: &str| {
            Field::new(name, DataType::Int64, true).with_metadata(HashMap::from([(
                spec::SPARK_UDT_METADATA_KEY.to_string(),
                metadata.to_string(),
            )]))
        };
        Arc::new(Schema::new(vec![
            udt("top"),
            Field::new("nested", DataType::Struct(vec![udt("point")].into()), true),
        ]))
    }

    /// A new empty directory for the files of a test.
    fn directory() -> std::io::Result<PathBuf> {
        let dir = std::env::temp_dir().join(format!("lakeserve-udt-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        Ok(dir)
    }

    fn write_parquet(path: &Path, schema: Arc<Schema>) -> TestResult {
        let writer = ArrowWriter::try_new(std::fs::File::create(path)?, schema, None)?;
        writer.close()?;
        Ok(())
    }

    fn write_arrow(path: &Path, schema: &Schema) -> TestResult {
        let mut writer = FileWriter::try_new(std::fs::File::create(path)?, schema)?;
        writer.finish()?;
        Ok(())
    }

    fn root(rel_type: sc::relation::RelType) -> sc::Plan {
        sc::Plan {
            op_type: Some(plan::OpType::Root(sc::Relation {
                common: None,
                rel_type: Some(rel_type),
            })),
        }
    }

    fn read(format: &str, path: &Path, options: &[(&str, &str)]) -> sc::Plan {
        root(sc::relation::RelType::Read(sc::Read {
            is_streaming: false,
            read_type: Some(ReadType::DataSource(DataSource {
                format: Some(format.to_string()),
                options: options
                    .iter()
                    .map(|(key, value)| (key.to_string(), value.to_string()))
                    .collect(),
                paths: vec![path.display().to_string()],
                ..Default::default()
            })),
        }))
    }

    #[tokio::test]
    async fn test_schema_of_a_file_has_no_user_defined_type_of_the_file() -> TestResult {
        let dir = directory()?;
        let schema = file_schema(&udt_metadata()?);
        let parquet = dir.join("t.parquet");
        write_parquet(&parquet, Arc::clone(&schema))?;
        let arrow = dir.join("t.arrow");
        write_arrow(&arrow, &schema)?;
        let reads = [
            // Parquet keeps the metadata of nested fields, and with `skipMetadata` off, of
            // columns too.
            read("parquet", &parquet, &[]),
            read("parquet", &parquet, &[("skipMetadata", "false")]),
            // Arrow keeps the metadata of every field.
            read("arrow", &arrow, &[]),
        ];
        for plan in reads {
            let ctx = session()?;
            let schema = analyze_schema(&ctx, plan).await?;
            let text = format!("{schema:?}");
            assert!(!text.contains("Udt("), "{text}");
            assert!(!text.contains(PICKLE), "{text}");
            assert_eq!(
                to_ddl_string(&schema)?,
                "top BIGINT, nested STRUCT<point: BIGINT>"
            );
        }
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    #[tokio::test]
    async fn test_schema_of_a_local_relation_keeps_the_user_defined_type_of_the_client()
    -> TestResult {
        let ctx = session()?;
        let udt = serde_json::json!({
            "type": "udt",
            "pyClass": "app.PointUDT",
            "serializedClass": PICKLE,
            "sqlType": "long",
        });
        let local = sc::LocalRelation {
            data: None,
            schema: Some(
                serde_json::json!({
                    "type": "struct",
                    "fields": [{"name": "p", "type": udt, "nullable": true, "metadata": {}}],
                })
                .to_string(),
            ),
        };
        let schema =
            analyze_schema(&ctx, root(sc::relation::RelType::LocalRelation(local))).await?;
        let Some(Kind::Struct(schema)) = schema.kind else {
            return Err(format!("not a struct: {schema:?}").into());
        };
        let udt = schema
            .fields
            .first()
            .and_then(|field| match &field.data_type {
                Some(sc::DataType {
                    kind: Some(Kind::Udt(udt)),
                }) => Some(udt),
                _ => None,
            });
        let Some(udt) = udt else {
            return Err(format!("no user-defined type: {schema:?}").into());
        };
        assert_eq!(udt.python_class.as_deref(), Some("app.PointUDT"));
        assert_eq!(udt.serialized_python_class.as_deref(), Some(PICKLE));

        // Another session does not take the type for its own client's.
        let dir = directory()?;
        let path = dir.join("t.arrow");
        write_arrow(&path, &file_schema(&udt_metadata()?))?;
        let schema = analyze_schema(&session()?, read("arrow", &path, &[])).await?;
        assert!(!format!("{schema:?}").contains(PICKLE));
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }
}
