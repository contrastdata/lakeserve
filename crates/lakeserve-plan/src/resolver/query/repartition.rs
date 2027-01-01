use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::DataType;
use datafusion::functions::expr_fn::coalesce;
use datafusion_common::{Column, DFSchema};
use datafusion_expr::expr::Sort;
use datafusion_expr::{
    AggregateUDF, Expr, ExprSchemable, Extension, LogicalPlan, LogicalPlanBuilder, Projection,
    ScalarUDF, cast, lit, scalar_subquery,
};
use lakeserve_common::spec;
use lakeserve_function::aggregate::range_bounds::RangeBounds;
use lakeserve_function::range_keys::sort_orders;
use lakeserve_function::scalar::misc::range_partition_id::RangePartitionId;
use lakeserve_logical_plan::repartition::{ExplicitRepartitionKind, ExplicitRepartitionNode};

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::{check_distribution_key, check_order, type_name};
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_repartition(
        &self,
        input: spec::QueryPlan,
        num_partitions: usize,
        shuffle: bool,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;
        let kind = if shuffle {
            ExplicitRepartitionKind::RoundRobin
        } else {
            ExplicitRepartitionKind::Coalesce
        };
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(ExplicitRepartitionNode::new(
                Arc::new(input),
                Some(num_partitions),
                kind,
                vec![],
            )),
        }))
    }

    pub(super) async fn resolve_query_repartition_by_expression(
        &self,
        input: spec::QueryPlan,
        keys: spec::RepartitionKeys,
        num_partitions: Option<usize>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;
        self.resolve_repartition_by_expression(input, keys, num_partitions, state)
            .await
    }

    pub(super) async fn resolve_repartition_by_expression(
        &self,
        input: LogicalPlan,
        keys: spec::RepartitionKeys,
        num_partitions: Option<usize>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let output_schema = Arc::clone(input.schema());
        let (keys, orders, kind) = match keys {
            spec::RepartitionKeys::Hash(keys) => (keys, vec![], ExplicitRepartitionKind::Hash),
            spec::RepartitionKeys::Range(orders) => {
                let keys = orders.iter().map(|order| order.child.as_ref().clone());
                (keys.collect(), orders, ExplicitRepartitionKind::PartitionId)
            }
            spec::RepartitionKeys::PartitionId(id) => {
                (vec![*id], vec![], ExplicitRepartitionKind::PartitionId)
            }
        };
        // Like a filter, Spark recovers partitioning attributes removed by the input.
        let (keys, input) = self
            .resolve_expressions_with_missing_inputs(keys, input, state)
            .await?;
        for (i, key) in keys.iter().enumerate() {
            check_distribution_key(key, input.schema())?;
            if i < orders.len() {
                check_order("sortorder", &key.get_type(input.schema())?)?;
            }
        }
        let (mut input, mut keys) = self.rewrite_partition_expressions(input, keys, state)?;
        let mut num_partitions = num_partitions;
        if matches!(kind, ExplicitRepartitionKind::PartitionId) {
            let query_partitions = self.ctx.state_ref().read().config().target_partitions();
            let partitions = num_partitions.unwrap_or(query_partitions.max(1));
            let id = if orders.is_empty() {
                Self::partition_of_id(&keys, partitions, input.schema())?
            } else {
                let sorts = keys.into_iter().zip(orders).map(|(key, order)| {
                    Self::sort_with_options(key, order.direction, order.null_ordering)
                });
                Self::partition_of_range(sorts.collect(), partitions, &input)?
            };
            // The partitioning compares the partition of each row with the numbers of partitions,
            // so this is a column.
            let name = state.register_field_name("");
            let columns = input.schema().columns().into_iter().map(Expr::Column);
            let columns: Vec<_> = columns.chain([id.alias(&name)]).collect();
            input = LogicalPlan::Projection(Projection::try_new(columns, Arc::new(input))?);
            keys = vec![Expr::Column(Column::new_unqualified(name))];
            num_partitions = Some(partitions);
        }
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(ExplicitRepartitionNode::new(
                Arc::new(input),
                num_partitions,
                kind,
                keys,
            )),
        });
        Self::restore_missing_input_output(plan, output_schema)
    }

    /// The partition that a query gives as an INT: modulo the number of partitions, and the first
    /// for NULL.
    fn partition_of_id(ids: &[Expr], partitions: usize, schema: &DFSchema) -> PlanResult<Expr> {
        let [id] = ids else {
            return Err(PlanError::internal("expected one partition ID"));
        };
        let data_type = id.get_type(schema)?;
        if !matches!(data_type, DataType::Int32 | DataType::Null) {
            return Err(PlanError::analysis(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"direct_shuffle_partition_id\" due to data type mismatch: The first parameter requires the \"INT\" type, but it has the type \"{}\". SQLSTATE: 42K09",
                type_name(&data_type)
            )));
        }
        let partitions = lit(i64::try_from(partitions)
            .map_err(|_| PlanError::invalid(format!("{partitions} partitions")))?);
        let id = cast(id.clone(), DataType::Int64) % partitions.clone();
        let id = cast((id + partitions.clone()) % partitions, DataType::Int32);
        Ok(coalesce(vec![id, lit(0_i32)]))
    }

    /// The partition of a row, of `partitions` ranges of the keys `sorts` with about as many rows
    /// each. Like Spark, this reads the input once more, for a sample of its keys.
    fn partition_of_range(
        sorts: Vec<Sort>,
        partitions: usize,
        input: &LogicalPlan,
    ) -> PlanResult<Expr> {
        if partitions < 2 {
            return Ok(lit(0_i32));
        }
        let count = i64::try_from(partitions)
            .map_err(|_| PlanError::invalid(format!("{partitions} partitions")))?;
        let orders = sort_orders(sorts.iter().map(|sort| SortOptions {
            descending: !sort.asc,
            nulls_first: sort.nulls_first,
        }));
        let keys = sorts.into_iter().map(|sort| sort.expr);
        let keys: Vec<_> = [orders].into_iter().chain(keys).collect();
        let bounds = AggregateUDF::from(RangeBounds::new())
            .call([lit(count)].into_iter().chain(keys.clone()).collect());
        let bounds = LogicalPlanBuilder::from(input.clone())
            .aggregate(Vec::<Expr>::new(), vec![bounds])?
            .build()?;
        let keys = [scalar_subquery(Arc::new(bounds))].into_iter().chain(keys);
        Ok(ScalarUDF::from(RangePartitionId::new()).call(keys.collect()))
    }
}
