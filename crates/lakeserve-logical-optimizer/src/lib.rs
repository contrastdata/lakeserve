//! The analyzer and optimizer rules of a session: [`default_analyzer_rules`] and
//! [`default_optimizer_rules`] return DataFusion's rules with Lakeserve's in place of or ahead of
//! them, chiefly for Spark's type coercion and the decorrelation of subqueries and lateral joins.

use std::sync::Arc;

use datafusion::functions::core::coalesce;
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::optimizer::push_down_limit::PushDownLimit as DataFusionPushDownLimit;
use datafusion::optimizer::scalar_subquery_to_join::ScalarSubqueryToJoin;
use datafusion::optimizer::single_distinct_to_groupby::SingleDistinctToGroupBy;
use datafusion::optimizer::{Analyzer, AnalyzerRule, Optimizer, OptimizerRule};

mod aggregate_subquery;
mod correlated_limit;
mod deduplicate;
mod defer_integer_formatting;
mod distinct_semi_join;
mod extrema_membership;
mod first_row_totals;
pub mod fused_aggregates;
mod input_file_metadata;
mod join_condition_subquery;
mod lateral_domain;
mod lateral_join;
pub mod materialized_cte;
mod narrow_projections;
mod outer_subquery;
mod qualifying_groups;
mod ranked_group_join;
mod resolve_lambda_variables;
mod rewrite_binary_grouping;
mod scalar_subquery_domain;
mod scalar_subquery_keys;
mod scalar_subquery_window;
mod session_timestamp;
mod simplify_expressions;
mod subquery_aliases;
mod subquery_domain;
pub mod type_coercion;
mod window_subquery;

use input_file_metadata::PushDownLimit;
use lateral_join::DecorrelateLateralProjection;
use resolve_lambda_variables::ResolveLambdaVariables;
use rewrite_binary_grouping::RewriteBinaryGrouping;
use scalar_subquery_keys::NormalizeScalarSubqueryKeys;

use crate::type_coercion::TypeCoercion;

pub fn default_analyzer_rules() -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
    // Lakeserve's `TypeCoercion` replaces DataFusion's, whose implementation is incorrect for
    // Spark.
    let Analyzer {
        function_rewrites: _,
        rules: built_in_rules,
    } = Analyzer::default();
    let mut rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>> = vec![
        // First, so that no other rule walks the columns of a wide view that the query never reads.
        Arc::new(narrow_projections::NarrowProjections),
        Arc::new(ResolveLambdaVariables),
        Arc::new(subquery_aliases::NormalizeSubqueryAliases),
        Arc::new(join_condition_subquery::ProjectJoinConditionSubqueries),
        Arc::new(window_subquery::ProjectWindowSubqueries),
    ];
    rules.extend(built_in_rules.into_iter().map(|rule| {
        if rule.name() == datafusion::optimizer::analyzer::type_coercion::TypeCoercion::new().name()
        {
            Arc::new(TypeCoercion::new())
        } else {
            rule
        }
    }));
    rules
}

/// The distinct rewrite with the `sum` and `coalesce` that turn the counts of the inner groups
/// into a count: the session's registry holds Spark's functions, not these.
/// [`SingleDistinctToGroupBy::with_merged_states`] also plans `avg` and the like beside the
/// distinct aggregate; the stage codec carries their state and merge functions.
pub fn single_distinct_to_group_by() -> SingleDistinctToGroupBy {
    SingleDistinctToGroupBy::new().with_sum_of_counts(sum_udaf(), coalesce())
}

pub fn default_optimizer_rules() -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    use datafusion::optimizer::decorrelate_lateral_join::DecorrelateLateralJoin;
    use datafusion::optimizer::decorrelate_predicate_subquery::DecorrelatePredicateSubquery;
    use lateral_domain::DecorrelateLateralDomain;
    use subquery_domain::DecorrelateSubqueryDomain;

    let Optimizer { rules } = Optimizer::default();
    // Custom rules are prepended so they run before DataFusion's built-in rules.
    // `DecorrelateLateralProjection` must run before `DecorrelateLateralJoin`
    // because it handles the simple case where OuterRef only appears in
    // Projection expressions (e.g. `LATERAL (SELECT t1.a + 1)`), rewriting
    // it into a CrossJoin + Projection. The remaining complex cases (OuterRef
    // in Filter/Aggregate) are left for DataFusion's `DecorrelateLateralJoin`.
    // `HoistOuterSubqueries` turns a subquery that refers two queries up into a
    // correlated subquery of the query it refers to, before any decorrelation.
    let mut custom: Vec<Arc<dyn OptimizerRule + Send + Sync>> = vec![
        Arc::new(outer_subquery::HoistOuterSubqueries),
        Arc::new(first_row_totals::FuseRankedGroup),
        Arc::new(DecorrelateLateralProjection::new()),
    ];
    for rule in rules {
        if rule.name() == simplify_expressions::SimplifyExpressions::default().name() {
            custom.push(Arc::new(
                simplify_expressions::SimplifyExpressions::default(),
            ));
            // Conditions are in one form by now, so equal ones compare equal, and still above
            // the joins, where the later rules push those of the fused aggregate down.
            custom.push(Arc::new(fused_aggregates::FuseScalarAggregates::default()));
            continue;
        }
        if rule.name() == deduplicate::SimplifyDeduplicate::default().name() {
            custom.push(Arc::new(deduplicate::SimplifyDeduplicate::default()));
            continue;
        }
        if rule.name() == DecorrelatePredicateSubquery::new().name() {
            // The IN predicate still identifies the key of the qualifying groups.
            custom.push(Arc::new(qualifying_groups::ReuseQualifyingGroups));
            custom.push(Arc::new(DecorrelateSubqueryDomain::Misread));
        }
        if rule.name() == ScalarSubqueryToJoin::new().name() {
            // SimplifyExpressions must first fold LIMIT/OFFSET casts into
            // literals. Decorrelate before limit pushdown can turn the sort
            // into a global top-k or scalar-subquery conversion consumes it.
            custom.push(Arc::new(aggregate_subquery::ProjectAggregateSubqueries));
            custom.push(Arc::new(scalar_subquery_window::ScalarSubqueryToWindow));
            custom.push(Arc::new(correlated_limit::DecorrelateLimit));
            custom.push(Arc::new(
                scalar_subquery_domain::NormalizeScalarSubqueryDomain,
            ));
            custom.push(Arc::new(NormalizeScalarSubqueryKeys));
            custom.push(rule);
            custom.push(Arc::new(DecorrelateSubqueryDomain::Remaining));
            continue;
        }
        if rule.name() == SingleDistinctToGroupBy::new().name() {
            // With `avg` beside an integer distinct count, the two aggregates of merged
            // states cost at least as much CPU as the grouped accumulators, so the default
            // rule leaves them to the accumulators.
            custom.push(Arc::new(single_distinct_to_group_by()));
            continue;
        }
        if rule.name() == DecorrelateLateralJoin::new().name() {
            custom.push(Arc::new(DecorrelateLateralDomain::Misread));
            custom.push(rule);
            custom.push(Arc::new(DecorrelateLateralDomain::Remaining));
            continue;
        }
        if rule.name() == DataFusionPushDownLimit::new().name() {
            custom.push(Arc::new(PushDownLimit));
        } else {
            custom.push(rule);
        }
    }
    custom.push(Arc::new(defer_integer_formatting::DeferIntegerFormatting));
    custom.push(Arc::new(RewriteBinaryGrouping));
    // `ResolveLambdaVariables` must run after the built-in rules: constant
    // folding can change the type or nullability of higher-order function
    // arguments, and the lambda variable fields must be refreshed to match.
    custom.push(Arc::new(ResolveLambdaVariables));
    custom.push(Arc::new(extrema_membership::ExtremaMembership));
    custom.push(Arc::new(ranked_group_join::RankedGroupJoin));
    custom.push(Arc::new(distinct_semi_join::DistinctSemiJoin));
    custom
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::functions_aggregate::count::{count, count_distinct};
    use datafusion::logical_expr::{LogicalPlanBuilder, col, lit};
    use datafusion::optimizer::OptimizerContext;
    use datafusion_common::DFSchema;
    use datafusion_expr::{EmptyRelation, LogicalPlan};

    use super::*;

    /// A count of rows beside a distinct count. The default rules plan it as two aggregates, and
    /// the count of rows stays a non-null `BIGINT`.
    #[test]
    fn default_rules_rewrite_a_count_beside_a_distinct_count() -> datafusion_common::Result<()> {
        let schema = Schema::new(vec![
            Field::new("page", DataType::Utf8, true),
            Field::new("session_id", DataType::Utf8, true),
        ]);
        let input = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::try_from(schema)?),
        });
        let rule_name = SingleDistinctToGroupBy::new().name().to_string();
        let rules: Vec<_> = default_optimizer_rules()
            .into_iter()
            .filter(|rule| rule.name() == rule_name)
            .collect();
        assert_eq!(rules.len(), 1);
        for group in [vec![col("page")], vec![]] {
            let plan = LogicalPlanBuilder::from(input.clone())
                .aggregate(
                    group,
                    vec![count(lit(1i64)), count_distinct(col("session_id"))],
                )?
                .build()?;
            let optimized = Optimizer::with_rules(rules.clone()).optimize(
                plan.clone(),
                &OptimizerContext::new(),
                |_, _| {},
            )?;
            let text = optimized.display_indent().to_string();
            assert!(text.contains("session_id AS alias1"), "{text}");
            assert!(text.contains("coalesce(sum(alias2), Int64(0))"), "{text}");
            for (before, after) in plan
                .schema()
                .fields()
                .iter()
                .zip(optimized.schema().fields())
            {
                assert_eq!(before.name(), after.name());
                assert_eq!(before.data_type(), after.data_type());
                assert_eq!(
                    before.is_nullable(),
                    after.is_nullable(),
                    "{}",
                    before.name()
                );
            }
        }
        Ok(())
    }

    #[test]
    fn default_analyzer_rules_skip_datafusion_type_coercion() {
        let Analyzer {
            function_rewrites: _,
            rules: datafusion_built_in_rules,
        } = Analyzer::default();
        assert!(
            datafusion_built_in_rules
                .iter()
                .any(|r| r.name() == "type_coercion")
        );

        let datafusion_built_in_rules: Vec<_> = datafusion_built_in_rules
            .into_iter()
            .filter(|r| r.name() != "type_coercion")
            .collect();
        assert!(
            !datafusion_built_in_rules
                .iter()
                .any(|r| r.name() == "type_coercion")
        );

        let rules = default_analyzer_rules();
        let datafusion_analyzer_names: Vec<&str> = datafusion_built_in_rules
            .iter()
            .map(|rule| rule.name())
            .collect();
        let actual_datafusion_analyzer_names: Vec<&str> = rules
            .iter()
            .map(|rule| rule.name())
            .filter(|name| datafusion_analyzer_names.contains(name))
            .collect();
        assert_eq!(
            datafusion_analyzer_names, actual_datafusion_analyzer_names,
            "the custom analyzer rules should include all the default DataFusion analyzer rules except type_coercion in the same order"
        );
    }
}
