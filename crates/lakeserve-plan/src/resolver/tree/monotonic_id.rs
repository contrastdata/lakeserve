use std::mem;
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNodeRewriter};
use datafusion::common::{Column, DataFusionError, Result};
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion_expr::expr::{ScalarFunction, WindowFunction};
use datafusion_expr::{
    Expr, ExprFunctionExt, Extension, LogicalPlan, LogicalPlanBuilder, cast, ident, lit,
};
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::scalar::misc::distributed_sequence_id::DistributedSequenceId;
use lakeserve_function::scalar::misc::monotonically_increasing_id::SparkMonotonicallyIncreasingId;
use lakeserve_logical_plan::monotonic_id::MonotonicIdNode;

use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;
use crate::resolver::tree::{PlanRewriter, empty_logical_plan};

/// Puts the plan that numbers the rows under `monotonically_increasing_id()` and
/// `distributed_sequence_id()`.
pub(crate) struct MonotonicIdRewriter<'s> {
    plan: LogicalPlan,
    state: &'s mut PlanResolverState,
    column_name: Option<String>,
    row_number: Option<Column>,
}

impl<'s> PlanRewriter<'s> for MonotonicIdRewriter<'s> {
    fn new_from_plan(plan: LogicalPlan, state: &'s mut PlanResolverState) -> Self {
        Self {
            plan,
            state,
            column_name: None,
            row_number: None,
        }
    }

    fn into_plan(self) -> LogicalPlan {
        self.plan
    }
}

impl MonotonicIdRewriter<'_> {
    /// The column of the plan with the monotonic ID of each row.
    fn monotonic_id(&mut self) -> Result<String> {
        if let Some(column) = &self.column_name {
            return Ok(column.clone());
        }
        // Create an internal-only field ID without a referenceable name.
        let column = self.state.next_field_id();
        let plan = mem::replace(&mut self.plan, empty_logical_plan());
        // Row numbers depend on the user's input order even when the consumer does not.
        let (plan, _, _) = PlanResolver::require_input_sort_inner(plan)
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        self.plan = LogicalPlan::Extension(Extension {
            node: Arc::new(MonotonicIdNode::try_new(Arc::new(plan), column.clone())?),
        });
        self.column_name = Some(column.clone());
        Ok(column)
    }

    /// The column of the plan with the number of each row, from 1, in the order of their
    /// monotonic IDs.
    fn row_number(&mut self) -> Result<Column> {
        if let Some(column) = &self.row_number {
            return Ok(column.clone());
        }
        let id = self.monotonic_id()?;
        let number = Expr::from(WindowFunction::new(row_number_udwf(), vec![]))
            .order_by(vec![ident(id).sort(true, false)])
            .build()?;
        let plan = mem::replace(&mut self.plan, empty_logical_plan());
        let plan = LogicalPlanBuilder::from(plan).window([number])?.build()?;
        let column = Column::from(
            plan.schema()
                .qualified_field(plan.schema().fields().len() - 1),
        );
        self.plan = plan;
        self.row_number = Some(column.clone());
        Ok(column)
    }
}

impl TreeNodeRewriter for MonotonicIdRewriter<'_> {
    type Node = Expr;

    fn f_up(&mut self, node: Expr) -> Result<Transformed<Expr>> {
        let (func, args) = match node {
            Expr::ScalarFunction(ScalarFunction { func, args }) => (func, args),
            _ => return Ok(Transformed::no(node)),
        };
        if func.inner().is::<SparkMonotonicallyIncreasingId>() {
            // `monotonically_increasing_id()` is nullary
            args.zero()?;
            let column = self.monotonic_id()?;
            return Ok(Transformed::yes(ident(&column).alias(&column)));
        }
        if func.inner().is::<DistributedSequenceId>() {
            let number = cast(Expr::Column(self.row_number()?), DataType::Int64);
            return Ok(Transformed::yes(number - lit(1_i64)));
        }
        Ok(Transformed::no(func.call(args)))
    }
}
