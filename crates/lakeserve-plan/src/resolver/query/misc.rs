use std::sync::Arc;

use datafusion::catalog::MemTable;
use datafusion_common::float_semantics::canonicalize_batch_nans;
use datafusion_common::{DFSchema, DFSchemaRef, ScalarValue};
use datafusion_expr::{EmptyRelation, Expr, Extension, LogicalPlan, UNNAMED_TABLE, lit};
use lakeserve_common::spec;
use lakeserve_common_datafusion::array::record_batch::{
    cast_record_batch_positionally, read_record_batches,
};
use lakeserve_common_datafusion::literal::LiteralEvaluator;
use lakeserve_logical_plan::range::RangeNode;
use lakeserve_logical_plan::repartition::{ExplicitRepartitionKind, ExplicitRepartitionNode};
use log::warn;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::state::{Parameters, PlanResolverState};

impl PlanResolver<'_> {
    /// Resolves a query plan that produces an empty relation.
    /// When `produce_one_row` is true, it can be used for literal projection with no input.
    pub(super) fn resolve_query_empty(&self, produce_one_row: bool) -> PlanResult<LogicalPlan> {
        Ok(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row,
            schema: DFSchemaRef::new(DFSchema::empty()),
        }))
    }

    pub(super) async fn resolve_query_range(
        &self,
        range: spec::Range,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::Range {
            start,
            end,
            step,
            num_partitions,
        } = range;
        let start = start.unwrap_or(0);
        // TODO: use parallelism in Spark configuration as the default
        let num_partitions = num_partitions.unwrap_or(1);
        if num_partitions < 1 {
            return Err(PlanError::invalid(format!(
                "invalid number of partitions: {num_partitions}"
            )));
        }
        let alias = state.register_field_name("id");
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(RangeNode::try_new(alias, start, end, step, num_partitions)?),
        }))
    }

    pub(super) async fn resolve_query_with_parameters(
        &self,
        input: spec::QueryPlan,
        positional: Vec<spec::Expr>,
        named: Vec<(String, spec::Expr)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let parameters = self.evaluate_parameters(positional, named, state).await?;
        let mut scope = state.enter_parameters_scope(parameters);
        self.resolve_query_plan_with_hidden_fields(input, scope.state())
            .await
    }

    /// The values of the parameters of a statement, which cannot read columns.
    pub(in crate::resolver) async fn evaluate_parameters(
        &self,
        positional: Vec<spec::Expr>,
        named: Vec<(String, spec::Expr)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<Parameters> {
        let mut parameters = Parameters::default();
        for argument in positional {
            let value = self.evaluate_parameter(argument, state).await?;
            parameters.positional.push(value);
        }
        for (name, argument) in named {
            let value = self.evaluate_parameter(argument, state).await?;
            parameters.named.insert(name, value);
        }
        Ok(parameters)
    }

    async fn evaluate_parameter(
        &self,
        argument: spec::Expr,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let schema = Arc::new(DFSchema::empty());
        let named = self
            .resolve_named_expression(argument, &schema, state)
            .await?;
        let value = LiteralEvaluator::new()
            .evaluate(&named.expr)
            .map_err(|e| PlanError::invalid(e.to_string()))?;
        Ok(NamedExpr {
            expr: lit(value),
            ..named
        })
    }

    pub(super) async fn resolve_query_local_relation(
        &self,
        data: Option<Vec<u8>>,
        schema: Option<spec::Schema>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let batches = if let Some(data) = data {
            // NumPy returns a NaN with the sign bit set for `0.0 / 0.0` on x86.
            read_record_batches(&data)?
                .into_iter()
                .map(canonicalize_batch_nans)
                .collect::<datafusion_common::Result<_>>()?
        } else {
            vec![]
        };
        let (schema, batches) = if let Some(schema) = schema {
            let schema = Arc::new(self.resolve_schema(schema, state)?);
            let batches = batches
                .into_iter()
                .map(|b| Ok(cast_record_batch_positionally(b, schema.clone())?))
                .collect::<PlanResult<_>>()?;
            (schema, batches)
        } else if let [batch, ..] = batches.as_slice() {
            (batch.schema(), batches)
        } else {
            return Err(PlanError::invalid("missing schema for local relation"));
        };
        let table_provider = Arc::new(MemTable::try_new(schema, vec![batches])?);
        self.resolve_table_provider_with_rename(
            table_provider,
            UNNAMED_TABLE,
            None,
            vec![],
            None,
            state,
        )
    }

    pub(super) async fn resolve_query_hint(
        &self,
        input: spec::QueryPlan,
        name: String,
        parameters: Vec<spec::Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;

        let by_range = name.eq_ignore_ascii_case("REPARTITION_BY_RANGE");
        if by_range || name.eq_ignore_ascii_case("REPARTITION") {
            let mut parameters = parameters.into_iter().peekable();
            let num_partitions = if parameters.peek().is_some_and(is_partition_count_literal) {
                let parameter = parameters
                    .next()
                    .ok_or_else(|| PlanError::internal("missing hint parameter"))?;
                Some(
                    self.resolve_hint_partition_count(&name, &[parameter], input.schema(), state)
                        .await?,
                )
            } else {
                None
            };
            let columns = parameters
                .map(|parameter| match parameter {
                    spec::Expr::UnresolvedAttribute { .. } => Ok(parameter),
                    spec::Expr::Literal(spec::Literal::Utf8 { value: Some(name) }) => {
                        let name = lakeserve_sql_analyzer::expression::from_ast_object_name(
                            lakeserve_sql_analyzer::parser::parse_object_name(&name)
                                .map_err(|e| PlanError::analysis(e.to_string()))?,
                        )?;
                        Ok(spec::Expr::UnresolvedAttribute {
                            name,
                            plan_id: None,
                            is_metadata_column: false,
                        })
                    }
                    _ => Err(PlanError::analysis(format!(
                        "{} hint parameters must be column names after the optional partition count",
                        name.to_uppercase()
                    ))),
                })
                .collect::<PlanResult<Vec<_>>>()?;
            // Without a count, the repartition is into the query's partitions, as `repartition`
            // without one is: they follow the cores of the processes that run the query.
            if !columns.is_empty() {
                let keys = if by_range {
                    let ascending = |column| spec::SortOrder {
                        child: Box::new(column),
                        direction: spec::SortDirection::Unspecified,
                        null_ordering: spec::NullOrdering::Unspecified,
                    };
                    spec::RepartitionKeys::Range(columns.into_iter().map(ascending).collect())
                } else {
                    spec::RepartitionKeys::Hash(columns)
                };
                return self
                    .resolve_repartition_by_expression(input, keys, num_partitions, state)
                    .await;
            }
            return Ok(LogicalPlan::Extension(Extension {
                node: Arc::new(ExplicitRepartitionNode::new(
                    Arc::new(input),
                    num_partitions,
                    ExplicitRepartitionKind::RoundRobin,
                    vec![],
                )),
            }));
        }

        let repartition_kind = if name.eq_ignore_ascii_case("COALESCE") {
            Some(ExplicitRepartitionKind::Coalesce)
        } else {
            None
        };

        if let Some(repartition_kind) = repartition_kind {
            let num_partitions = self
                .resolve_hint_partition_count(&name, &parameters, input.schema(), state)
                .await?;
            return Ok(LogicalPlan::Extension(Extension {
                node: Arc::new(ExplicitRepartitionNode::new(
                    Arc::new(input),
                    Some(num_partitions),
                    repartition_kind,
                    vec![],
                )),
            }));
        }

        warn!("Hint operation is not yet supported and is a no-op");
        Ok(input)
    }

    async fn resolve_hint_partition_count(
        &self,
        hint_name: &str,
        parameters: &[spec::Expr],
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<usize> {
        let hint_name = hint_name.to_uppercase();
        let [parameter] = parameters else {
            return Err(PlanError::analysis(format!(
                "{hint_name} hint requires exactly one partition count"
            )));
        };

        let expr = self
            .resolve_expression(parameter.clone(), schema, state)
            .await?;
        let value = literal_partition_count(&hint_name, &expr)?;
        if value < 1 {
            return Err(PlanError::invalid(format!(
                "{hint_name} hint requires at least one partition"
            )));
        }
        Ok(value)
    }

    /// A watermark only bounds the state of a streaming query; on a batch query, which is all a
    /// relation read here is, Spark drops it (`EliminateEventTimeWatermark`) once the event time
    /// resolves, without checking its type.
    pub(super) async fn resolve_query_with_watermark(
        &self,
        watermark: spec::WithWatermark,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::WithWatermark {
            input,
            event_time,
            delay_threshold: _,
        } = watermark;
        let input = self.resolve_query_plan(*input, state).await?;
        self.resolve_one_column(input.schema(), &event_time, state)?;
        Ok(input)
    }
}

fn is_partition_count_literal(expr: &spec::Expr) -> bool {
    // SQL signs are represented as unary functions before expression resolution.
    let expr = if let spec::Expr::UnresolvedFunction(function) = expr
        && matches!(function.function_name.parts(), [name] if matches!(name.as_ref(), "+" | "-"))
        && let [argument] = function.arguments.as_slice()
    {
        argument
    } else {
        expr
    };
    // Lakeserve also recognizes Int64 counts; Spark only recognizes Int8/Int16/Int32.
    matches!(
        expr,
        spec::Expr::Literal(
            spec::Literal::Int8 { .. }
                | spec::Literal::Int16 { .. }
                | spec::Literal::Int32 { .. }
                | spec::Literal::Int64 { .. }
        )
    )
}

// Int64 hint counts are a Lakeserve extension: plans use usize and worker messages use u64.
// Accepting the type does not guarantee that an arbitrarily large count is executable.
fn literal_partition_count(hint_name: &str, expr: &Expr) -> PlanResult<usize> {
    match expr {
        Expr::Literal(ScalarValue::Int8(Some(value)), _metadata) => {
            usize::try_from(i64::from(*value)).map_err(|_| {
                PlanError::invalid(format!("{hint_name} hint requires at least one partition"))
            })
        }
        Expr::Literal(ScalarValue::Int16(Some(value)), _metadata) => {
            usize::try_from(i64::from(*value)).map_err(|_| {
                PlanError::invalid(format!("{hint_name} hint requires at least one partition"))
            })
        }
        Expr::Literal(ScalarValue::Int32(Some(value)), _metadata) => {
            usize::try_from(i64::from(*value)).map_err(|_| {
                PlanError::invalid(format!("{hint_name} hint requires at least one partition"))
            })
        }
        Expr::Literal(ScalarValue::Int64(Some(value)), _metadata) => usize::try_from(*value)
            .map_err(|_| {
                PlanError::invalid(format!("{hint_name} hint partition count is out of range"))
            }),
        _ => Err(PlanError::analysis(format!(
            "{hint_name} hint partition count must be an integer"
        ))),
    }
}
