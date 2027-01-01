//! Which queries may be kept, as their text says it: the nodes and expressions whose meaning is
//! in the query itself, the session's settings, and the files and tables it reads.
//! Each node and expression is named, so that one added later is decided here.

use lakeserve_common::spec::{self, Expr, QueryNode, QueryPlan, ReadType};

use crate::resolver::query::read::is_file_read_function;

/// Whether the optimized plan of `plan` may be kept, as far as the query tells. A name may still
/// be a view of a catalog, and a function one that gives another value next time: resolving
/// the query tells those.
pub(super) fn query(plan: &QueryPlan) -> bool {
    match &plan.node {
        QueryNode::Read {
            read_type,
            is_streaming,
        } => !is_streaming && read(read_type),
        QueryNode::Project {
            input,
            expressions,
            pipe: _,
        } => input.as_deref().is_none_or(query) && all(expressions),
        QueryNode::Filter { input, condition } => query(input) && expr(condition),
        QueryNode::Join(spec::Join {
            left,
            right,
            join_type: _,
            join_criteria,
            join_data_type: _,
        }) => {
            query(left)
                && query(right)
                && match join_criteria {
                    Some(spec::JoinCriteria::On(condition)) => expr(condition),
                    Some(spec::JoinCriteria::Natural | spec::JoinCriteria::Using(_)) | None => true,
                }
        }
        QueryNode::LateralJoin {
            left,
            right,
            join_condition,
            join_type: _,
        } => query(left) && query(right) && optional(join_condition.as_ref()),
        QueryNode::SetOperation(spec::SetOperation { left, right, .. }) => {
            query(left) && query(right)
        }
        QueryNode::UnionAll { inputs } => inputs.iter().all(query),
        QueryNode::Sort {
            input,
            order,
            is_global: _,
        } => query(input) && orders(order),
        QueryNode::Limit { input, skip, limit } => {
            query(input) && optional(skip.as_ref()) && optional(limit.as_ref())
        }
        QueryNode::Aggregate(spec::Aggregate {
            input,
            grouping,
            grouping_sets,
            aggregate,
            having,
            with_grouping_expressions: _,
            is_pipe: _,
        }) => {
            query(input)
                && all(grouping)
                && grouping_sets.iter().flatten().all(|set| all(set))
                && all(aggregate)
                && optional(having.as_ref())
        }
        QueryNode::Deduplicate(spec::Deduplicate {
            input,
            within_watermark,
            ..
        }) => !within_watermark && query(input),
        QueryNode::Drop { input, columns, .. } => query(input) && all(columns),
        QueryNode::WithColumns { input, aliases } => query(input) && all(aliases),
        QueryNode::PipeInput { input }
        | QueryNode::SubqueryAlias { input, .. }
        | QueryNode::TableAlias { input, .. }
        | QueryNode::ToDf { input, .. }
        | QueryNode::WithColumnsRenamed { input, .. } => query(input),
        QueryNode::WithCtes {
            input,
            recursive,
            ctes,
        } => !recursive && ctes.iter().all(|cte| query(&cte.query)) && query(input),
        QueryNode::NamedWindows { input, windows } => {
            query(input) && windows.iter().all(|(_, name)| window(name))
        }
        QueryNode::WithRelations { root, references } => {
            query(root) && references.iter().all(query)
        }
        QueryNode::WithParameters {
            input,
            positional_arguments,
            named_arguments,
        } => {
            query(input)
                && all(positional_arguments)
                && named_arguments.iter().all(|(_, value)| expr(value))
        }
        QueryNode::Values(rows) => rows.iter().all(|row| all(row)),
        QueryNode::Empty { .. } => true,
        // They draw a seed, run a query, or name what the session or its client holds.
        QueryNode::Sample(_)
        | QueryNode::TableSample { .. }
        | QueryNode::StatSampleBy { .. }
        | QueryNode::Pivot(_)
        | QueryNode::Tail { .. }
        | QueryNode::StatCrosstab { .. }
        | QueryNode::LocalRelation { .. }
        | QueryNode::CachedLocalRelation { .. }
        | QueryNode::CachedRemoteRelation { .. }
        | QueryNode::ScriptTransformation { .. }
        | QueryNode::MapPartitions { .. }
        | QueryNode::GroupMap(_)
        | QueryNode::CoGroupMap(_)
        | QueryNode::ApplyInPandasWithState(_)
        | QueryNode::CommonInlineUserDefinedTableFunction(_)
        | QueryNode::WithWatermark(_)
        | QueryNode::Transpose(_) => false,
        // Nothing speaks against them but that nobody has looked.
        QueryNode::Range(_)
        | QueryNode::AsOfJoin(_)
        | QueryNode::NearestByJoin(_)
        | QueryNode::Repartition { .. }
        | QueryNode::RepartitionByExpression { .. }
        | QueryNode::Hint { .. }
        | QueryNode::Unpivot(_)
        | QueryNode::ToSchema { .. }
        | QueryNode::CollectMetrics { .. }
        | QueryNode::Parse(_)
        | QueryNode::FillNa { .. }
        | QueryNode::DropNa { .. }
        | QueryNode::Replace { .. }
        | QueryNode::StatSummary { .. }
        | QueryNode::StatDescribe { .. }
        | QueryNode::StatCov { .. }
        | QueryNode::StatCorr { .. }
        | QueryNode::StatApproxQuantile { .. }
        | QueryNode::StatFreqItems { .. }
        | QueryNode::LateralView { .. } => false,
    }
}

fn read(read: &ReadType) -> bool {
    match read {
        ReadType::NamedTable(table) => {
            let spec::ReadNamedTable {
                // A path, a CTE or a table: resolving it tells.
                name: _,
                temporal,
                sample,
                options: _,
            } = table.as_ref();
            temporal.is_none() && sample.is_none()
        }
        ReadType::Udtf(function) => {
            let spec::ReadUdtf {
                name,
                arguments,
                named_arguments,
                options: _,
            } = function.as_ref();
            is_file_read_function(name)
                && all(arguments)
                && named_arguments.iter().all(|(_, value)| expr(value))
        }
        ReadType::DataSource(_) => true,
        // The table's name is computed.
        ReadType::DynamicTable(_) => false,
    }
}

fn all(exprs: &[Expr]) -> bool {
    exprs.iter().all(expr)
}

fn optional(value: Option<&Expr>) -> bool {
    value.is_none_or(expr)
}

fn orders(orders: &[spec::SortOrder]) -> bool {
    orders.iter().all(|order| expr(&order.child))
}

fn window(window: &spec::Window) -> bool {
    match window {
        spec::Window::Named(_) => true,
        spec::Window::Unnamed {
            cluster_by,
            partition_by,
            order_by,
            frame,
        } => {
            all(cluster_by)
                && all(partition_by)
                && orders(order_by)
                && frame
                    .as_ref()
                    .is_none_or(|frame| bound(&frame.lower) && bound(&frame.upper))
        }
    }
}

fn bound(bound: &spec::WindowFrameBoundary) -> bool {
    use spec::WindowFrameBoundary;
    match bound {
        WindowFrameBoundary::CurrentRow
        | WindowFrameBoundary::UnboundedPreceding
        | WindowFrameBoundary::UnboundedFollowing => true,
        WindowFrameBoundary::Preceding(value)
        | WindowFrameBoundary::Following(value)
        | WindowFrameBoundary::Value(value) => expr(value),
    }
}

fn expr(value: &Expr) -> bool {
    match value {
        Expr::Literal(_)
        | Expr::UnresolvedAttribute { .. }
        | Expr::UnresolvedRegex { .. }
        | Expr::UnresolvedNamedLambdaVariable(_)
        | Expr::Placeholder(_)
        | Expr::UnresolvedDate { .. }
        | Expr::UnresolvedTime { .. }
        | Expr::UnresolvedTimestamp { .. } => true,
        Expr::UnresolvedStar {
            wildcard_options, ..
        } => wildcard_options
            .replace_columns
            .iter()
            .flatten()
            .all(|column| expr(&column.expression)),
        Expr::UnresolvedFunction(spec::UnresolvedFunction {
            // A function that the session registered is told by its catalog manager.
            function_name: _,
            arguments,
            named_arguments,
            is_distinct: _,
            is_user_defined_function,
            is_internal: _,
            ignore_nulls: _,
            filter,
            order_by,
        }) => {
            !is_user_defined_function
                && all(arguments)
                && named_arguments.iter().all(|(_, value)| expr(value))
                && optional(filter.as_deref())
                && order_by.as_deref().is_none_or(orders)
        }
        Expr::Alias { expr: value, .. }
        | Expr::Cast { expr: value, .. }
        | Expr::NamedArgument { value, .. }
        | Expr::IsFalse(value)
        | Expr::IsNotFalse(value)
        | Expr::IsTrue(value)
        | Expr::IsNotTrue(value)
        | Expr::IsNull(value)
        | Expr::IsNotNull(value)
        | Expr::IsUnknown(value)
        | Expr::IsNotUnknown(value) => expr(value),
        Expr::SortOrder(order) => expr(&order.child),
        Expr::LambdaFunction { function, .. } => expr(function),
        Expr::Window {
            window_function,
            window: over,
        } => expr(window_function) && window(over),
        Expr::UnresolvedExtractValue { child, extraction } => expr(child) && expr(extraction),
        Expr::UpdateFields {
            struct_expression,
            field_name: _,
            value_expression,
        } => expr(struct_expression) && optional(value_expression.as_deref()),
        Expr::Rollup(values) | Expr::Cube(values) => all(values),
        Expr::GroupingSets(sets) => sets.iter().all(|set| all(set)),
        Expr::InSubquery {
            expr: value,
            subquery,
            negated: _,
        } => expr(value) && query(subquery),
        Expr::ScalarSubquery { subquery }
        | Expr::Exists {
            subquery,
            negated: _,
        } => query(subquery),
        // The plan it refers to is one of the query's own.
        Expr::Subquery {
            in_subquery_values, ..
        } => all(in_subquery_values),
        Expr::InList {
            expr: value, list, ..
        } => expr(value) && all(list),
        Expr::Between {
            expr: value,
            low,
            high,
            negated: _,
        } => expr(value) && expr(low) && expr(high),
        Expr::IsDistinctFrom { left, right } | Expr::IsNotDistinctFrom { left, right } => {
            expr(left) && expr(right)
        }
        Expr::SimilarTo {
            expr: value,
            pattern,
            ..
        } => expr(value) && expr(pattern),
        // They name what a client shipped or registered, or compute a name.
        Expr::CommonInlineUserDefinedFunction(_)
        | Expr::CallFunction { .. }
        | Expr::DefaultColumnValue
        | Expr::Table { .. }
        | Expr::IdentifierClause { .. } => false,
    }
}
