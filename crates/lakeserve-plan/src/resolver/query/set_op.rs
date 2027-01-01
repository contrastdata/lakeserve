use std::sync::Arc;

use datafusion::arrow::datatypes::Field;
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion::logical_expr::expr::NullTreatment;
use datafusion::optimizer::AnalyzerRule;
use datafusion_common::{Column, DFSchema, JoinType, NullEquality, ScalarValue};
use datafusion_expr::builder::project;
use datafusion_expr::expr::WindowFunctionParams;
use datafusion_expr::{
    Expr, LogicalPlan, LogicalPlanBuilder, Union, WindowFrame, WindowFunctionDefinition, expr,
};
use lakeserve_common::error_condition::condition_message;
use lakeserve_common::spec;
use lakeserve_common::spec::SPARK_INTERVAL_METADATA_KEY;
use lakeserve_common::stack::check_depth;
use lakeserve_common_datafusion::schema::with_nullable_values;
use lakeserve_common_datafusion::type_name::spark_sql_type;
use lakeserve_logical_optimizer::type_coercion::{TypeCoercion, with_names_of};

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::{
    Widening, cast_implicitly, check_distinct_columns, common_type, with_units_of,
};
use crate::resolver::state::PlanResolverState;

/// Whether two columns are of one type, with the same units if it is an interval.
/// The error of inputs of a set operation that differ in their number of columns.
pub(super) fn column_count_mismatch(operation: &str, left: usize, right: usize) -> PlanError {
    PlanError::analysis(condition_message(
        "NUM_COLUMNS_MISMATCH",
        &[
            ("operator", operation),
            ("firstNumColumns", &left.to_string()),
            ("invalidOrdinalNum", "second"),
            ("invalidNumColumns", &right.to_string()),
        ],
    ))
}

fn same_type(left: &Field, right: &Field) -> bool {
    let units = |field: &Field| field.metadata().get(SPARK_INTERVAL_METADATA_KEY).cloned();
    left.data_type() == right.data_type() && units(left) == units(right)
}

/// What a set operation does with its inputs.
#[derive(Debug)]
pub(super) struct SetOperator {
    pub(super) set_op_type: spec::SetOpType,
    pub(super) is_all: bool,
    by_name: bool,
    allow_missing_columns: bool,
}

impl SetOperator {
    /// The inputs of a set operation, and what it does with them.
    pub(super) fn of(op: spec::SetOperation) -> (spec::QueryPlan, spec::QueryPlan, Self) {
        let spec::SetOperation {
            left,
            right,
            set_op_type,
            is_all,
            by_name,
            allow_missing_columns,
        } = op;
        let operator = Self {
            set_op_type,
            is_all,
            by_name,
            allow_missing_columns,
        };
        (*left, *right, operator)
    }
}

impl PlanResolver<'_> {
    /// Align nested structs by name before UNION type coercion. The null parent
    /// remains null rather than becoming a non-null struct of null children.
    fn align_union_structs(
        &self,
        left: Expr,
        left_type: &datafusion_common::arrow::datatypes::DataType,
        right: Expr,
        right_type: &datafusion_common::arrow::datatypes::DataType,
        allow_missing: bool,
    ) -> PlanResult<(Expr, Expr)> {
        use datafusion_common::arrow::datatypes::DataType;
        use datafusion_expr::{ScalarUDF, lit, when};
        use lakeserve_function::scalar::struct_function::StructFunction;
        let (DataType::Struct(left_fields), DataType::Struct(right_fields)) =
            (left_type, right_type)
        else {
            return Ok((left, right));
        };
        if !allow_missing {
            return Ok((left, right));
        }
        let mut names = vec![];
        let mut left_values = vec![];
        let mut right_values = vec![];
        let field_expr = |expr: &Expr, name: &str| {
            datafusion_functions::core::get_field().call(vec![expr.clone(), lit(name.to_string())])
        };
        for field in left_fields {
            names.push(field.name().clone());
            let l = field_expr(&left, field.name());
            if let Some(r) = right_fields
                .iter()
                .find(|r| self.merge_name_key(r.name()) == self.merge_name_key(field.name()))
            {
                let (l, r) = self.align_union_structs(
                    l,
                    field.data_type(),
                    field_expr(&right, r.name()),
                    r.data_type(),
                    true,
                )?;
                left_values.push(l);
                right_values.push(r);
            } else {
                left_values.push(l);
                right_values.push(lit(ScalarValue::try_from(field.data_type())?));
            }
        }
        for field in right_fields {
            if !left_fields
                .iter()
                .any(|l| self.merge_name_key(l.name()) == self.merge_name_key(field.name()))
            {
                names.push(field.name().clone());
                left_values.push(lit(ScalarValue::try_from(field.data_type())?));
                right_values.push(field_expr(&right, field.name()));
            }
        }
        let function = ScalarUDF::from(StructFunction::new(names));
        Ok((
            when(left.is_null(), lit(ScalarValue::Null)).otherwise(function.call(left_values))?,
            when(right.is_null(), lit(ScalarValue::Null)).otherwise(function.call(right_values))?,
        ))
    }

    pub(super) async fn resolve_query_set_operation(
        &self,
        op: spec::SetOperation,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let (left, right, operator) = SetOperator::of(op);
        let resolved_plans = state.resolved_plans();
        let left = self.resolve_query_plan(left, state).await?;
        let right = self.resolve_query_plan(right, state).await?;
        if operator.set_op_type == spec::SetOpType::Union {
            state.forget_plans(resolved_plans);
        }
        self.combine_query_set_operation(left, right, operator, state)
    }

    /// The set operation of two resolved inputs.
    pub(super) fn combine_query_set_operation(
        &self,
        left: LogicalPlan,
        right: LogicalPlan,
        operator: SetOperator,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        use spec::SetOpType;

        let SetOperator {
            set_op_type,
            is_all,
            by_name,
            allow_missing_columns,
        } = operator;
        match set_op_type {
            SetOpType::Union => {
                let (left, right) = if by_name {
                    let left_names = Self::get_field_names(left.schema(), state)?;
                    let right_names = Self::get_field_names(right.schema(), state)?;
                    let (mut left_reordered_columns, mut right_reordered_columns): (
                        Vec<Expr>,
                        Vec<Expr>,
                    ) = left_names
                        .iter()
                        .enumerate()
                        .map(|(left_idx, left_name)| {
                            match right_names.iter().position(|right_name| {
                                self.merge_name_key(left_name) == self.merge_name_key(right_name)
                            }) {
                                Some(right_idx) => {
                                    let left_col =
                                        Column::from(left.schema().qualified_field(left_idx));
                                    let right_col =
                                        Column::from(right.schema().qualified_field(right_idx));
                                    let (left_expr, right_expr) = self.align_union_structs(
                                        Expr::Column(left_col.clone()),
                                        left.schema().field(left_idx).data_type(),
                                        Expr::Column(right_col.clone()),
                                        right.schema().field(right_idx).data_type(),
                                        allow_missing_columns,
                                    )?;
                                    Ok((
                                        left_expr.alias_qualified(left_col.relation, left_col.name),
                                        right_expr
                                            .alias_qualified(right_col.relation, right_col.name),
                                    ))
                                }
                                None if allow_missing_columns => Ok((
                                    Expr::Column(Column::from(
                                        left.schema().qualified_field(left_idx),
                                    )),
                                    Expr::Literal(ScalarValue::Null, None)
                                        .alias(state.register_field_name(left_name)),
                                )),
                                None => Err(PlanError::condition(
                                    "UNRESOLVED_COLUMN_AMONG_FIELD_NAMES",
                                    &[
                                        ("colName", left_name),
                                        ("fieldNames", &right_names.join(", ")),
                                    ],
                                )),
                            }
                        })
                        .collect::<PlanResult<Vec<(Expr, Expr)>>>()?
                        .into_iter()
                        .unzip();
                    if allow_missing_columns {
                        let (left_extra_columns, right_extra_columns): (Vec<Expr>, Vec<Expr>) =
                            right_names
                                .into_iter()
                                .enumerate()
                                .filter(|(_, right_name)| {
                                    !left_names.iter().any(|left_name| {
                                        self.merge_name_key(left_name)
                                            == self.merge_name_key(right_name)
                                    })
                                })
                                .map(|(right_idx, right_name)| {
                                    (
                                        Expr::Literal(ScalarValue::Null, None)
                                            .alias(state.register_field_name(right_name)),
                                        Expr::Column(Column::from(
                                            right.schema().qualified_field(right_idx),
                                        )),
                                    )
                                })
                                .collect::<Vec<(Expr, Expr)>>()
                                .into_iter()
                                .unzip();
                        right_reordered_columns.extend(right_extra_columns);
                        left_reordered_columns.extend(left_extra_columns);
                        (
                            project(left, left_reordered_columns)?,
                            project(right, right_reordered_columns)?,
                        )
                    } else {
                        (left, project(right, right_reordered_columns)?)
                    }
                } else {
                    (left, right)
                };
                let (left, right) = self.unify_set_operation_inputs("UNION", left, right)?;
                if !is_all {
                    check_distinct_columns(&left.schema().columns(), left.schema(), state)?;
                }
                // Spark Connect treats Union as a leaf for DataFrame plan IDs.
                // WithCTE restores separately reachable definition bindings.
                for field in left.schema().fields() {
                    state.clear_plan_columns(field.name())?;
                }
                if is_all {
                    Ok(LogicalPlanBuilder::new(left).union(right)?.build()?)
                } else {
                    Ok(LogicalPlanBuilder::new(left)
                        .union_distinct(right)?
                        .build()?)
                }
            }
            SetOpType::Except | SetOpType::Intersect => {
                // Set equality and multiplicity apply to coerced values. In
                // particular, distinct integers may become the same float.
                check_distinct_columns(&left.schema().columns(), left.schema(), state)?;
                let config = self.ctx.state();
                let left = TypeCoercion::new().analyze(left, config.config_options())?;
                let right = TypeCoercion::new().analyze(right, config.config_options())?;
                let join_type = if matches!(set_op_type, SetOpType::Intersect) {
                    JoinType::LeftSemi
                } else {
                    JoinType::LeftAnti
                };
                let operation = match set_op_type {
                    SetOpType::Intersect => "INTERSECT",
                    _ => "EXCEPT",
                };
                let (left, right) = self.unify_set_operation_inputs(operation, left, right)?;

                let mut join_keys = left
                    .schema()
                    .fields()
                    .iter()
                    .zip(right.schema().fields().iter())
                    .map(|(left_field, right_field)| {
                        (
                            Column::from_name(left_field.name()),
                            Column::from_name(right_field.name()),
                        )
                    })
                    .collect::<Vec<_>>();

                let plan = if is_all {
                    // The row numbers are internal and must not be referenceable by name.
                    let left_row_number_alias = state.next_field_id();
                    let right_row_number_alias = state.next_field_id();
                    let left_row_number_window =
                        Expr::WindowFunction(Box::new(expr::WindowFunction {
                            fun: WindowFunctionDefinition::WindowUDF(row_number_udwf()),
                            params: WindowFunctionParams {
                                args: vec![],
                                partition_by: left
                                    .schema()
                                    .fields()
                                    .iter()
                                    .map(|field| Expr::Column(Column::from_name(field.name())))
                                    .collect::<Vec<_>>(),
                                order_by: vec![],
                                window_frame: WindowFrame::new(None),
                                filter: None,
                                null_treatment: Some(NullTreatment::RespectNulls),
                                distinct: false,
                            },
                        }))
                        .alias(left_row_number_alias.as_str());
                    let right_row_number_window =
                        Expr::WindowFunction(Box::new(expr::WindowFunction {
                            fun: WindowFunctionDefinition::WindowUDF(row_number_udwf()),
                            params: WindowFunctionParams {
                                args: vec![],
                                partition_by: right
                                    .schema()
                                    .fields()
                                    .iter()
                                    .map(|field| Expr::Column(Column::from_name(field.name())))
                                    .collect::<Vec<_>>(),
                                order_by: vec![],
                                window_frame: WindowFrame::new(None),
                                filter: None,
                                null_treatment: Some(NullTreatment::RespectNulls),
                                distinct: false,
                            },
                        }))
                        .alias(right_row_number_alias.as_str());
                    let left = LogicalPlanBuilder::from(left)
                        .window(vec![left_row_number_window])?
                        .build()?;
                    let right = LogicalPlanBuilder::from(right)
                        .window(vec![right_row_number_window])?
                        .build()?;
                    let left_join_columns = join_keys
                        .iter()
                        .map(|(left_col, _)| left_col.clone())
                        .collect::<Vec<_>>();
                    join_keys.push((
                        Column::from_name(left_row_number_alias),
                        Column::from_name(right_row_number_alias),
                    ));
                    LogicalPlanBuilder::from(left)
                        .join_detailed(
                            right,
                            join_type,
                            join_keys.into_iter().unzip(),
                            None,
                            NullEquality::NullEqualsNull,
                        )?
                        .project(left_join_columns)?
                        .build()
                } else {
                    LogicalPlanBuilder::from(left)
                        .distinct()?
                        .join_detailed(
                            right,
                            join_type,
                            join_keys.into_iter().unzip(),
                            None,
                            NullEquality::NullEqualsNull,
                        )?
                        .build()
                }?;
                Ok(plan)
            }
        }
    }

    /// Casts the columns of an input of a set operation to the types of the operation.
    pub(super) fn cast_set_operation_input(
        &self,
        plan: LogicalPlan,
        types: &[Field],
    ) -> PlanResult<LogicalPlan> {
        let schema = plan.schema();
        if schema
            .fields()
            .iter()
            .zip(types)
            .all(|(from, to)| same_type(from, to))
        {
            return Ok(plan);
        }
        let exprs = schema
            .columns()
            .into_iter()
            .zip(schema.fields())
            .zip(types)
            .map(|((column, from), to)| {
                let value = Expr::Column(column.clone());
                if same_type(from, to) {
                    return Ok(value);
                }
                let value = if from.data_type() == to.data_type() {
                    with_units_of(value, to.clone())
                } else {
                    cast_implicitly(value, from, to, schema, &self.config)?
                };
                Ok(value.alias_qualified(column.relation, column.name))
            })
            .collect::<PlanResult<Vec<_>>>()?;
        Ok(LogicalPlanBuilder::from(plan).project(exprs)?.build()?)
    }

    /// Resolves a long chain of `UNION ALL` to the union that nested set operations resolve to, but
    /// that consecutive inputs of the same types are inputs of one union.
    pub(super) async fn resolve_query_union_all(
        &self,
        inputs: Vec<spec::QueryPlan>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let union = |inputs: Vec<Arc<LogicalPlan>>| {
            Union::try_new_with_loose_types(inputs).map(LogicalPlan::Union)
        };
        let same_types = |left: &LogicalPlan, right: &LogicalPlan| {
            let (left, right) = (left.schema().fields(), right.schema().fields());
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| same_type(left, right))
        };
        let resolved_plans = state.resolved_plans();
        // Resolves to one plan at least, as the first input does.
        let mut open: Vec<Arc<LogicalPlan>> = vec![];
        let mut levels = 0;
        for input in inputs {
            let input = self.resolve_query_plan(input, state).await?;
            state.forget_plans(resolved_plans);
            let Some(first) = open.first() else {
                open.push(Arc::new(input));
                continue;
            };
            for field in first.schema().fields() {
                state.clear_plan_columns(field.name())?;
            }
            if same_types(first, &input) {
                open.push(Arc::new(input));
                continue;
            }
            // Types are found for two inputs at a time, from the left, so that a value is cast
            // through the same types, as from INT to DOUBLE to STRING.
            levels += 1;
            check_depth(levels)?;
            let left = match open.len() {
                1 => open.remove(0),
                _ => Arc::new(union(std::mem::take(&mut open))?),
            };
            let (left, right) =
                self.unify_set_operation_inputs("UNION", Arc::unwrap_or_clone(left), input)?;
            open = vec![Arc::new(union(vec![Arc::new(left), Arc::new(right)])?)];
        }
        match open.len() {
            1 => Ok(Arc::unwrap_or_clone(open.remove(0))),
            _ => Ok(union(open)?),
        }
    }

    /// Casts the columns of the inputs of a set operation to their common types.
    fn unify_set_operation_inputs(
        &self,
        operation: &str,
        left: LogicalPlan,
        right: LogicalPlan,
    ) -> PlanResult<(LogicalPlan, LogicalPlan)> {
        let types = self.set_operation_types(operation, left.schema(), right.schema())?;
        Ok((
            self.cast_set_operation_input(left, &types)?,
            self.cast_set_operation_input(right, &types)?,
        ))
    }

    /// The types of the columns of a set operation.
    fn set_operation_types(
        &self,
        operation: &str,
        left: &DFSchema,
        right: &DFSchema,
    ) -> PlanResult<Vec<Field>> {
        let (left, right) = (left.fields(), right.fields());
        if left.len() != right.len() {
            return Err(column_count_mismatch(operation, left.len(), right.len()));
        }
        left.iter()
            .zip(right)
            .map(|(left, right)| {
                self.set_operation_type(left, right).ok_or_else(|| {
                    PlanError::analysis(format!(
                        "[INCOMPATIBLE_COLUMN_TYPE] a set operation has columns with compatible \
                         types, but their types are {} and {}",
                        spark_sql_type(left),
                        spark_sql_type(right)
                    ))
                })
            })
            .collect()
    }

    /// The type of a column of a set operation. Spark also takes types that only differ in the names
    /// of the fields of structs, which are then those of the first input.
    pub(super) fn set_operation_type(&self, left: &Field, right: &Field) -> Option<Field> {
        let timezone = self.config.session_timezone_label();
        let common = common_type(Widening::WithStrings, &timezone, &self.config);
        common.of([left, right]).or_else(|| {
            let renamed = with_names_of(right.data_type(), left.data_type());
            let is_same = with_nullable_values(&renamed) == with_nullable_values(left.data_type());
            let renamed = right.clone().with_data_type(renamed);
            is_same.then(|| common.of([left, &renamed])).flatten()
        })
    }
}
