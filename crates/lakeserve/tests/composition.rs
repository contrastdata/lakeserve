//! A provider linked into a different binary, using only the public server API.

use std::process::ExitCode;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int32Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result, not_impl_err};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::functions_aggregate::min_max::MaxAccumulator;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{
    LogicalPlan, TableScan, TableSource, UserDefinedLogicalNode, Volatility, create_udaf,
    create_udf,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use lakeserve::Server;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::provider::{AlterTableOptions, CatalogProvider};
use lakeserve_catalog_memory::MemoryCatalogProvider;
use lakeserve_source::datasource::{DataSource, SinkInfo, SourceInfo};
use lakeserve_source::lakerelation::{
    LakeRelation, LakeRelationAccess, LakeRelationProvider, LakeRelationResolution,
    LakeRelationTimeTravel,
};
use lakeserve_source::lakesource::LakeSource;

/// Each location holds a different revision of a one-row table.
struct Fixture(Arc<MemoryCatalogProvider>);

struct Revision(RecordBatch);

impl TableSource for Revision {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }
}

fn revision(info: SourceInfo, column: &str) -> Result<Arc<dyn TableSource>> {
    let location = info.paths.first().map(String::as_str);
    let context = info.lakehouse_table.as_ref();
    assert_eq!(
        location,
        context.and_then(|c| c.table_identity.table_uri.as_deref())
    );
    let version = match location {
        Some("file:///v1") => 1,
        Some("file:///v2") => 2,
        _ => return datafusion::common::plan_err!("unexpected fixture revision: {location:?}"),
    };
    let values: ArrayRef = Arc::new(Int32Array::from(vec![version]));
    let batch = RecordBatch::try_from_iter([(column, values)])?;
    Ok(Arc::new(Revision(batch)))
}

// The extra planner must see the custom TableSource before DataFusion can execute this scan.
#[tonic::async_trait]
impl ExtensionPlanner for Fixture {
    async fn plan_extension(
        &self,
        _: &dyn PhysicalPlanner,
        _: &dyn UserDefinedLogicalNode,
        _: &[&LogicalPlan],
        _: &[Arc<dyn ExecutionPlan>],
        _: &dyn Session,
        _: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(None)
    }

    async fn plan_table_scan(
        &self,
        _: &dyn PhysicalPlanner,
        scan: &TableScan,
        _: &dyn Session,
        _: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(revision) = scan.source.downcast_ref::<Revision>() else {
            return Ok(None);
        };
        Ok(Some(MemorySourceConfig::try_new_exec(
            &[vec![revision.0.clone()]],
            revision.schema(),
            scan.projection.clone(),
        )?))
    }
}

#[tonic::async_trait]
impl DataSource for Fixture {
    fn name(&self) -> &str {
        "fixture"
    }

    fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
        Some(self)
    }

    async fn create_source(
        &self,
        _: &dyn Session,
        info: SourceInfo,
    ) -> Result<Arc<dyn TableSource>> {
        // Simulate a commit between binding the base table and binding its relation.
        self.0
            .alter_table(
                &self.0.default_namespace(),
                "runs",
                AlterTableOptions::SetLocation {
                    location: "file:///v2".into(),
                },
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        revision(info, "id")
    }

    async fn create_writer(&self, _: &dyn Session, _: SinkInfo) -> Result<LogicalPlan> {
        not_impl_err!("read-only fixture")
    }
}

impl LakeSource for Fixture {
    fn relation_provider(self: Arc<Self>) -> Option<Arc<dyn LakeRelationProvider>> {
        Some(self)
    }
}

#[tonic::async_trait]
impl LakeRelationProvider for Fixture {
    fn resolve_relation(&self, name: &str) -> LakeRelationResolution {
        if name != "steps" {
            return LakeRelationResolution::Unrecognized;
        }
        LakeRelationResolution::Supported(LakeRelation::new(
            name,
            LakeRelationAccess::DataRead,
            LakeRelationTimeTravel::Unsupported,
        ))
    }

    async fn create_relation(
        &self,
        _: &dyn Session,
        info: SourceInfo,
        _: LakeRelation,
    ) -> Result<Arc<dyn TableSource>> {
        revision(info, "run_id")
    }
}

// One process can run one server.
#[test]
fn a_relation_shares_its_base_revision_and_sql_calls_a_registered_function()
-> Result<(), Box<dyn std::error::Error>> {
    let highest = create_udaf(
        "highest",
        vec![DataType::Int32],
        Arc::new(DataType::Int32),
        Volatility::Immutable,
        Arc::new(|_| Ok(Box::new(MaxAccumulator::try_new(&DataType::Int32)?))),
        Arc::new(vec![DataType::Int32]),
    );
    let catalog = Arc::new(MemoryCatalogProvider::new(
        "custom".into(),
        vec!["demo"].try_into()?,
        None,
    ));
    let fixture = Arc::new(Fixture(catalog.clone()));
    let server = Server::new()
        .with_source(fixture.clone())
        .with_planner(fixture)
        .with_catalog(catalog)
        .with_aggregate_function(Arc::new(highest))
        .with_session_initializer(|ctx| {
            let state = ctx.state();
            assert!(state.aggregate_functions().contains_key("highest"));
            let catalog = state
                .config()
                .get_extension::<CatalogManager>()
                .ok_or_else(|| DataFusionError::Plan("missing catalog".into()))?;
            let identity = create_udf(
                "keep_int",
                vec![DataType::Int32],
                DataType::Int32,
                Volatility::Immutable,
                Arc::new(|args| Ok(args[0].clone())),
            );
            catalog
                .register_function(identity.clone())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            ctx.register_udf(identity);
            Ok(())
        })
        .with_session_initializer(|ctx| {
            assert!(ctx.state().scalar_functions().contains_key("keep_int"));
            Ok(())
        });
    let sql = "
        CREATE TABLE custom.demo.runs (id INT) USING fixture LOCATION 'file:///v1';
        CREATE TABLE people USING iceberg AS SELECT 1 AS id, 'Ada' AS name;
        SELECT assert_true(count(*) = 1)
        FROM custom.demo.runs r
        JOIN custom.demo.runs.steps s ON r.id = s.run_id
        JOIN people p ON p.id = s.run_id
        WHERE p.name = 'Ada';
        SELECT assert_true(max(KEEP_INT(run_id)) = 2) FROM custom.demo.runs.steps;
        SELECT assert_true(count(*) = 2 AND sum(top) = 12) FROM (
          SELECT k, HIGHEST(v) FILTER (WHERE v < 10) AS top
          FROM VALUES (1, 2), (1, 3), (2, 9), (2, 10) AS t(k, v) GROUP BY k);
    ";
    assert_eq!(
        server.run_from(["demo", "local", "--query", sql]),
        ExitCode::SUCCESS
    );
    Ok(())
}
