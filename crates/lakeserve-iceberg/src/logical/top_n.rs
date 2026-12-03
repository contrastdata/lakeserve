//! A top-N over an Iceberg table reads only the files that may hold its rows.
//!
//! `ORDER BY c LIMIT k` over a table keeps rows that only the files whose bounds of `c` come
//! first may hold. The rewrite hands the top-N's order and row count to the table's
//! scan, whose planning takes the top-N of its files relation, by the bounds that Iceberg's
//! metrics give each file, before it plans any file: the files that cannot hold the first rows
//! are never planned or opened.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, Result};
use datafusion::logical_expr::{Expr, LogicalPlan, Projection, SortExpr, SubqueryAlias, TableScan};
use lakeserve_common_datafusion::logical_expr::unalias_all;
use lakeserve_common_datafusion::logical_rewriter::LogicalRewriter;

use super::IcebergTableSource;
use crate::datasource::scan::TopNFiles;

#[derive(Debug)]
pub struct IcebergTopNRewriter;

#[async_trait]
impl LogicalRewriter for IcebergTopNRewriter {
    fn name(&self) -> &str {
        "iceberg_top_n_files"
    }

    async fn rewrite(
        &self,
        plan: LogicalPlan,
        _session: &dyn Session,
    ) -> Result<Transformed<LogicalPlan>> {
        plan.transform_down_with_subqueries(|plan| {
            let LogicalPlan::Sort(sort) = &plan else {
                return Ok(Transformed::no(plan));
            };
            let (
                Some(fetch),
                Some(SortExpr {
                    expr,
                    asc,
                    nulls_first,
                }),
            ) = (sort.fetch, sort.expr.first())
            else {
                return Ok(Transformed::no(plan));
            };
            let Expr::Column(column) = expr else {
                return Ok(Transformed::no(plan));
            };
            let order = Order {
                descending: !asc,
                nulls_first: *nulls_first,
                fetch,
            };
            let Some(input) = with_top_n(&sort.input, column, &order)? else {
                return Ok(Transformed::no(plan));
            };
            let mut sort = sort.clone();
            sort.input = Arc::new(input);
            Ok(Transformed::yes(LogicalPlan::Sort(sort)))
        })
    }
}

/// The order and row count of a top-N.
struct Order {
    descending: bool,
    nulls_first: bool,
    fetch: usize,
}

/// `plan`, which outputs `column`, with the Iceberg scan that `column` comes from
/// reading only the files that may hold the first rows of `order` by it; `None` if `column`
/// does not come from such a scan through projections and aliases alone.
fn with_top_n(plan: &LogicalPlan, column: &Column, order: &Order) -> Result<Option<LogicalPlan>> {
    match plan {
        LogicalPlan::Projection(projection) => {
            let Ok(index) = projection.schema.index_of_column(column) else {
                return Ok(None);
            };
            let Expr::Column(source) = unalias_all(&projection.expr[index]) else {
                return Ok(None);
            };
            let Some(input) = with_top_n(&projection.input, source, order)? else {
                return Ok(None);
            };
            Ok(Some(LogicalPlan::Projection(
                Projection::try_new_with_schema(
                    projection.expr.clone(),
                    Arc::new(input),
                    Arc::clone(&projection.schema),
                )?,
            )))
        }
        LogicalPlan::SubqueryAlias(alias) => {
            let Ok(index) = alias.schema.index_of_column(column) else {
                return Ok(None);
            };
            let source = Column::from(alias.input.schema().qualified_field(index));
            let Some(input) = with_top_n(&alias.input, &source, order)? else {
                return Ok(None);
            };
            Ok(Some(LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                Arc::new(input),
                alias.alias.clone(),
            )?)))
        }
        LogicalPlan::TableScan(scan) => Ok(scan_with_top_n(scan, column, order)),
        _ => Ok(None),
    }
}

fn scan_with_top_n(scan: &TableScan, column: &Column, order: &Order) -> Option<LogicalPlan> {
    // A scan that takes a limit keeps rows in no order. Planning counts the rows of a file only
    // where the metrics show all of them to pass the scan's filters; a filter that the scan
    // does not apply exactly stays above it, where the rewrite does not reach.
    if scan.fetch.is_some() {
        return None;
    }
    let source = scan.source.downcast_ref::<IcebergTableSource>()?;
    let index = scan.projected_schema.index_of_column(column).ok()?;
    let name = scan.projected_schema.field(index).name();
    let field_id = source.scan().top_n_field(name)?;
    let top_n = TopNFiles {
        field_id,
        descending: order.descending,
        nulls_first: order.nulls_first,
        fetch: order.fetch,
    };
    let source =
        IcebergTableSource::new(Arc::new(source.scan().as_ref().clone().with_top_n(top_n)));
    let mut scan = scan.clone();
    scan.source = Arc::new(source);
    Some(LogicalPlan::TableScan(scan))
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::common::Result;
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder, col, lit};
    use datafusion::prelude::SessionContext;
    use lakeserve_common_datafusion::logical_rewriter::LogicalRewriter;

    use super::IcebergTopNRewriter;
    use crate::datasource::scan::{IcebergScan, TopNFiles};
    use crate::logical::IcebergTableSource;
    use crate::spec::types::{NestedField, PrimitiveType, Type};
    use crate::spec::{PartitionSpec, Schema};

    fn table() -> Result<LogicalPlanBuilder> {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "name",
                    Type::Primitive(PrimitiveType::Binary),
                )),
            ])
            .build()
            .expect("schema");
        let scan = IcebergScan::new_empty(
            "file:///tmp/top-n/".to_string(),
            schema,
            vec![PartitionSpec::unpartitioned_spec()],
            0,
        )?;
        LogicalPlanBuilder::scan("t", Arc::new(IcebergTableSource::new(Arc::new(scan))), None)
    }

    /// The top-N that the rewrite hands the scan of `plan`.
    async fn rewritten(plan: LogicalPlan) -> Result<Option<TopNFiles>> {
        let ctx = SessionContext::new();
        let plan = IcebergTopNRewriter.rewrite(plan, &ctx.state()).await?.data;
        let mut top_n = None;
        plan.apply(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                let source = scan
                    .source
                    .downcast_ref::<IcebergTableSource>()
                    .expect("Iceberg scan");
                top_n = source.scan().top_n().cloned();
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(top_n)
    }

    #[tokio::test]
    async fn a_top_n_over_projections_hands_its_order_to_the_scan() -> Result<()> {
        let plan = table()?
            .project(vec![col("id").alias("key"), col("name")])?
            .alias("aliased")?
            .sort_with_limit(vec![col("key").sort(false, false)], Some(5))?
            .build()?;
        assert_eq!(
            rewritten(plan).await?,
            Some(TopNFiles {
                field_id: 1,
                descending: true,
                nulls_first: false,
                fetch: 5,
            })
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_top_n_hands_the_scan_nothing_it_cannot_select_files_by() -> Result<()> {
        // A filter above the scan, which the scan does not apply exactly, drops rows that the
        // bounds count.
        let plan = table()?
            .filter(col("id").gt(lit(3_i64)))?
            .sort_with_limit(vec![col("id").sort(true, true)], Some(5))?
            .build()?;
        assert_eq!(rewritten(plan).await?, None);
        // An expression's order is not its column's.
        let plan = table()?
            .sort_with_limit(vec![(col("id") * lit(-1_i64)).sort(true, true)], Some(5))?
            .build()?;
        assert_eq!(rewritten(plan).await?, None);
        // A sort without a limit keeps every row.
        let plan = table()?.sort(vec![col("id").sort(true, true)])?.build()?;
        assert_eq!(rewritten(plan).await?, None);
        // Metrics do not bound binary columns in a sort's order here.
        let plan = table()?
            .sort_with_limit(vec![col("name").sort(true, true)], Some(5))?
            .build()?;
        assert_eq!(rewritten(plan).await?, None);
        Ok(())
    }
}
