use std::cmp::Ordering;

use arrow::datatypes::{DataType, IntervalDayTime};
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::{
    Expr, ExprSchemable, ScalarUDF, WindowFrame, WindowFrameBound, WindowFrameUnits, expr,
};
use lakeserve_common::spec::{self};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::plan::PlanService;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::scalar::normalize_float_keys::NormalizeFloatKeys;

use crate::error::{PlanError, PlanResult};
use crate::function::argument_count::check_argument_count;
use crate::function::common::{FunctionContextInput, WinFunctionInput, evaluate_constant};
use crate::function::{
    filter_window_aggregate, get_built_in_aggregate_function, get_built_in_window_function,
};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::expression::naming::{AggregateClauses, WindowText, window_frame_text};
use crate::resolver::expression::ordering::check_window_partition;
use crate::resolver::function::unsupported_udf;
use crate::resolver::state::PlanResolverState;

/// Whether an aggregate function has `WITHIN GROUP (ORDER BY ...)`. `mode` has it too, but orders no
/// values by it.
fn takes_within_group(name: &str) -> bool {
    matches!(
        name,
        "listagg" | "percentile_cont" | "percentile_disc" | "string_agg"
    )
}

impl PlanResolver<'_> {
    pub(super) async fn resolve_expression_window(
        &self,
        window_function: spec::Expr,
        window: spec::Window,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let window = match window {
            spec::Window::Named(name) => state
                .get_window(name.as_ref())
                .ok_or_else(|| PlanError::analysis(format!("undefined window: {}", name.as_ref())))?
                .clone(),
            w => w,
        };

        let spec::Window::Unnamed {
            cluster_by,
            partition_by,
            order_by,
            frame,
        } = window
        else {
            return Err(PlanError::analysis("named windows in window expressions"));
        };
        if !cluster_by.is_empty() {
            return Err(PlanError::unsupported(
                "CLUSTER BY clause in window expression",
            ));
        }
        let mut partition_text = Vec::with_capacity(partition_by.len());
        let mut partitions = Vec::with_capacity(partition_by.len());
        for expression in partition_by {
            let (written, expr) = self
                .resolve_written_expression(expression, schema, state)
                .await?;
            partition_text.push(written);
            partitions.push(expr);
        }
        let partition_by = partitions
            .into_iter()
            .map(|expr| {
                check_window_partition(&expr, schema)?;
                normalize_float_key(expr, schema)
            })
            .collect::<PlanResult<Vec<_>>>()?;
        // Spark treats literals as constants in ORDER BY window definition
        let sorts = self
            .resolve_written_sort_orders(order_by, false, schema, state)
            .await?;
        let frame_text = match &frame {
            Some(frame) => Some(self.window_frame_text(frame, schema, state).await?),
            None => None,
        };
        let window_text = WindowText::new(partition_text, &sorts, frame_text);
        let sorts = sorts
            .into_iter()
            .map(|(_, sort)| {
                Ok(expr::Sort {
                    expr: normalize_float_key(sort.expr, schema)?,
                    ..sort
                })
            })
            .collect::<PlanResult<Vec<_>>>()?;
        let has_frame = frame.is_some();
        let window_frame = if let Some(frame) = frame {
            self.resolve_window_frame(frame, &sorts, schema, state)
                .await?
        } else {
            WindowFrame::new(if sorts.is_empty() {
                None
            } else {
                // Spark's default frame with an ordering is
                // RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW.
                Some(false)
            })
        };
        let is_whole_partition = !has_frame && sorts.is_empty();
        let (window, name) = match window_function {
            spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name,
                arguments,
                named_arguments,
                is_user_defined_function: false,
                is_internal: _,
                is_distinct,
                ignore_nulls,
                filter,
                order_by: within_group,
            }) => {
                let Ok(function_name) = <Vec<String>>::from(function_name).one() else {
                    return Err(PlanError::unsupported("qualified window function name"));
                };
                if !named_arguments.is_empty() {
                    return Err(PlanError::todo("named window function arguments"));
                }
                let canonical_function_name = function_name.to_ascii_lowercase();
                check_argument_count(&canonical_function_name, arguments.len())?;
                let (arguments, within_group) = Self::convert_mode_within_group(
                    &canonical_function_name,
                    arguments,
                    within_group,
                )?;
                let (argument_display_names, arguments) = self
                    .resolve_function_arguments(
                        &canonical_function_name,
                        is_distinct,
                        arguments,
                        schema,
                        state,
                    )
                    .await?;
                let function = get_built_in_window_function(&canonical_function_name)?;
                // As in Spark, a ranking or offset function rejects `DISTINCT` and `FILTER` as
                // syntax and an aggregate function rejects `DISTINCT` as a distinct window
                // function.
                let unsupported_syntax = if is_distinct {
                    Some("DISTINCT")
                } else {
                    filter.as_ref().map(|_| "FILTER clause")
                };
                if let Some(syntax) = unsupported_syntax
                    && get_built_in_aggregate_function(&canonical_function_name).is_err()
                {
                    return Err(PlanError::analysis(format!(
                        "[INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX] Invalid SQL syntax: The function `{canonical_function_name}` does not support {syntax}."
                    )));
                }
                if is_distinct {
                    let service = self.ctx.extension::<PlanService>()?;
                    let name = service.plan_formatter().function_to_string(
                        canonical_function_name.as_str(),
                        argument_display_names.iter().map(|x| x.as_str()).collect(),
                        true,
                    )?;
                    return Err(PlanError::analysis(format!(
                        "[DISTINCT_WINDOW_FUNCTION_UNSUPPORTED] Distinct window functions are not supported: \"{name}\"."
                    )));
                }
                let arguments = self.cast_arguments(
                    &canonical_function_name,
                    arguments,
                    &argument_display_names,
                    None,
                    schema,
                )?;
                // The values that such a function orders are those of a whole partition, so that the
                // order of the window is free for them.
                let (within_group, sorts, window_frame) = match within_group {
                    None => (None, sorts, window_frame),
                    Some(_) if !takes_within_group(&canonical_function_name) => {
                        return Err(PlanError::analysis(format!(
                            "[INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX] Invalid SQL syntax: The function `{canonical_function_name}` does not support WITHIN GROUP (ORDER BY ...)."
                        )));
                    }
                    Some(_) if !is_whole_partition => {
                        return Err(PlanError::analysis(format!(
                            "[INVALID_WINDOW_SPEC_FOR_AGGREGATION_FUNC] Cannot specify ORDER BY or a window frame for \"{canonical_function_name}\"."
                        )));
                    }
                    Some(order) => {
                        let order = self
                            .resolve_written_sort_orders(order, false, schema, state)
                            .await?;
                        let sorts = order.iter().map(|(_, sort)| sort.clone()).collect();
                        let frame = WindowFrame::new_bounds(
                            WindowFrameUnits::Rows,
                            WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
                            WindowFrameBound::Following(ScalarValue::UInt64(None)),
                        );
                        (Some(order), sorts, frame)
                    }
                };
                let input = WinFunctionInput {
                    arguments,
                    partition_by,
                    order_by: sorts,
                    window_frame,
                    ignore_nulls,
                    function_context: FunctionContextInput {
                        argument_display_names: &argument_display_names,
                        plan_config: &self.config,
                        session_context: self.ctx,
                        schema,
                    },
                };
                let (condition, window) = match filter {
                    Some(filter) => {
                        let (condition, filter) = self
                            .resolve_aggregate_filter(*filter, schema, state)
                            .await?;
                        let window = filter_window_aggregate(function(input)?, &filter)?;
                        (Some(condition), window)
                    }
                    None => (None, function(input)?),
                };
                let clauses = AggregateClauses::new(
                    &canonical_function_name,
                    ignore_nulls,
                    within_group.as_deref(),
                    condition,
                );
                let mut arguments = argument_display_names;
                if matches!(canonical_function_name.as_str(), "lag" | "lead") {
                    let defaults = ["1", "NULL"]
                        .into_iter()
                        .skip(arguments.len().saturating_sub(1));
                    arguments.extend(defaults.map(str::to_string));
                }
                let name = match canonical_function_name.as_str() {
                    "rank" => "RANK",
                    "dense_rank" => "DENSE_RANK",
                    "percent_rank" => "PERCENT_RANK",
                    _ => clauses.function(&canonical_function_name),
                };
                let service = self.ctx.extension::<PlanService>()?;
                let call = service.plan_formatter().function_to_string(
                    name,
                    arguments.iter().map(|x| x.as_str()).collect(),
                    false,
                )?;
                let mut call = clauses.add_to(call);
                if canonical_function_name == "nth_value" && ignore_nulls == Some(true) {
                    call.push_str(" ignore nulls");
                }
                let name = window_text.over(&canonical_function_name, &arguments, &call);
                (window, name)
            }
            spec::Expr::CommonInlineUserDefinedFunction(function) => {
                return Err(unsupported_udf(&function.function));
            }
            _ => {
                return Err(PlanError::invalid(
                    "the expression before OVER must be a window or aggregate function call",
                ));
            }
        };
        NamedExpr::new(vec![name], window).with_interval_units(schema)
    }

    async fn window_frame_text(
        &self,
        frame: &spec::WindowFrame,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<String> {
        use spec::WindowFrameBoundary as Bound;

        let mut values = [None, None];
        for (bound, text) in [&frame.lower, &frame.upper].into_iter().zip(&mut values) {
            if let Bound::Preceding(value) | Bound::Following(value) | Bound::Value(value) = bound {
                let value = value.as_ref().clone();
                let (value, _) = self
                    .resolve_written_expression(value, schema, state)
                    .await?;
                *text = Some(value);
            }
        }
        Ok(window_frame_text(frame, values))
    }

    async fn resolve_window_frame(
        &self,
        frame: spec::WindowFrame,
        order_by: &[expr::Sort],
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<WindowFrame> {
        use spec::WindowFrameType;

        let spec::WindowFrame {
            frame_type,
            lower,
            upper,
        } = frame;

        let units = match frame_type {
            WindowFrameType::Row => WindowFrameUnits::Rows,
            WindowFrameType::Range => WindowFrameUnits::Range,
        };
        let (start, end) = match units {
            WindowFrameUnits::Rows | WindowFrameUnits::Groups => (
                self.resolve_window_boundary_offset(lower, schema, state)
                    .await?,
                self.resolve_window_boundary_offset(upper, schema, state)
                    .await?,
            ),
            WindowFrameUnits::Range => (
                self.resolve_window_boundary_value(lower, order_by, schema, state)
                    .await?,
                self.resolve_window_boundary_value(upper, order_by, schema, state)
                    .await?,
            ),
        };
        Ok(WindowFrame::new_bounds(units, start, end))
    }

    async fn resolve_window_boundary(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<ScalarValue> {
        if let spec::Expr::Literal(value) = expr {
            return self.resolve_literal(value, state);
        }
        let resolved = self.resolve_expression(expr, schema, state).await?;
        if let datafusion_expr::Expr::Literal(scalar, _) = resolved {
            return Ok(scalar);
        }
        evaluate_constant(resolved, schema).map_err(|e| {
            PlanError::invalid(format!(
                "window boundary must be a constant expression: {e}"
            ))
        })
    }

    async fn resolve_window_boundary_offset(
        &self,
        value: spec::WindowFrameBoundary,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<WindowFrameBound> {
        match value {
            spec::WindowFrameBoundary::CurrentRow => Ok(WindowFrameBound::CurrentRow),
            spec::WindowFrameBoundary::UnboundedPreceding => {
                Ok(WindowFrameBound::Preceding(ScalarValue::UInt64(None)))
            }
            spec::WindowFrameBoundary::UnboundedFollowing => {
                Ok(WindowFrameBound::Following(ScalarValue::UInt64(None)))
            }
            spec::WindowFrameBoundary::Preceding(expr) => {
                let value = self.resolve_window_boundary(*expr, schema, state).await?;
                Ok(WindowFrameBound::Preceding(
                    value.cast_to(&DataType::UInt64)?,
                ))
            }
            spec::WindowFrameBoundary::Following(expr) => {
                let value = self.resolve_window_boundary(*expr, schema, state).await?;
                Ok(WindowFrameBound::Following(
                    value.cast_to(&DataType::UInt64)?,
                ))
            }
            spec::WindowFrameBoundary::Value(expr) => {
                let value = self.resolve_window_boundary(*expr, schema, state).await?;
                let ScalarValue::Int64(Some(value)) = value.cast_to(&DataType::Int64)? else {
                    return Err(PlanError::invalid("invalid window boundary offset"));
                };
                match value {
                    i64::MIN => Ok(WindowFrameBound::Preceding(ScalarValue::UInt64(None))),
                    i64::MAX => Ok(WindowFrameBound::Following(ScalarValue::UInt64(None))),
                    0 => Ok(WindowFrameBound::CurrentRow),
                    x if x < 0 => Ok(WindowFrameBound::Preceding(ScalarValue::UInt64(Some(
                        -x as u64,
                    )))),
                    x => Ok(WindowFrameBound::Following(ScalarValue::UInt64(Some(
                        x as u64,
                    )))),
                }
            }
        }
    }

    async fn resolve_window_boundary_value(
        &self,
        value: spec::WindowFrameBoundary,
        order_by: &[expr::Sort],
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<WindowFrameBound> {
        // Helper to get the data type from the order_by expression for casting
        let get_order_by_type = || -> PlanResult<DataType> {
            let [order_by] = order_by else {
                return Err(PlanError::invalid(
                    "range window frame requires exactly one order by expression",
                ));
            };
            Ok(order_by.expr.to_field(schema)?.1.data_type().clone())
        };

        match value {
            spec::WindowFrameBoundary::CurrentRow => Ok(WindowFrameBound::CurrentRow),
            spec::WindowFrameBoundary::UnboundedPreceding => {
                Ok(WindowFrameBound::Preceding(ScalarValue::Null))
            }
            spec::WindowFrameBoundary::UnboundedFollowing => {
                Ok(WindowFrameBound::Following(ScalarValue::Null))
            }
            spec::WindowFrameBoundary::Preceding(expr) => {
                let value = self.resolve_window_boundary(*expr, schema, state).await?;
                let value = range_offset(value, &get_order_by_type()?)?;
                Ok(WindowFrameBound::Preceding(value))
            }
            spec::WindowFrameBoundary::Following(expr) => {
                let value = self.resolve_window_boundary(*expr, schema, state).await?;
                let value = range_offset(value, &get_order_by_type()?)?;
                Ok(WindowFrameBound::Following(value))
            }
            spec::WindowFrameBoundary::Value(expr) => {
                let value = self.resolve_window_boundary(*expr, schema, state).await?;
                if value.is_null() {
                    Err(PlanError::invalid("window boundary value cannot be null"))
                } else {
                    let value = range_offset(value, &get_order_by_type()?)?;
                    let zero = ScalarValue::new_zero(&value.data_type())?;
                    match value.partial_cmp(&zero) {
                        None => Err(PlanError::invalid(
                            "cannot compare window boundary value with zero",
                        )),
                        Some(Ordering::Less) => {
                            let value = value.arithmetic_negate()?;
                            Ok(WindowFrameBound::Preceding(value))
                        }
                        Some(Ordering::Greater) => Ok(WindowFrameBound::Following(value)),
                        Some(Ordering::Equal) => Ok(WindowFrameBound::CurrentRow),
                    }
                }
            }
        }
    }
}

/// `value` as an offset from an ORDER BY key of type `order_by` in a RANGE frame. The execution
/// takes an offset that it cannot add to the key for an overflow, and so for no bound at all.
fn range_offset(value: ScalarValue, order_by: &DataType) -> PlanResult<ScalarValue> {
    const MICROSECONDS_PER_DAY: i64 = 24 * 60 * 60 * 1_000_000;

    let offset_type = value.data_type();
    let invalid = || {
        PlanError::analysis(format!(
            "[DATATYPE_MISMATCH.RANGE_FRAME_INVALID_TYPE] The data type of the RANGE frame's \
             ORDER BY expression, {order_by}, does not take an offset of type {offset_type}."
        ))
    };
    match order_by {
        order_by if order_by.is_numeric() && (value.is_null() || offset_type.is_numeric()) => {
            Ok(value.cast_to(order_by)?)
        }
        DataType::Date32 | DataType::Date64 => {
            let days = match &value {
                ScalarValue::IntervalYearMonth(Some(_)) => return Ok(value),
                ScalarValue::DurationMicrosecond(Some(x)) if x % MICROSECONDS_PER_DAY == 0 => {
                    x / MICROSECONDS_PER_DAY
                }
                ScalarValue::IntervalDayTime(Some(x)) if x.milliseconds == 0 => i64::from(x.days),
                ScalarValue::IntervalMonthDayNano(Some(x)) if x.nanoseconds == 0 => {
                    return Ok(value);
                }
                value if offset_type.is_integer() => match value.cast_to(&DataType::Int64)? {
                    ScalarValue::Int64(Some(days)) => days,
                    _ => return Err(invalid()),
                },
                _ => return Err(invalid()),
            };
            let days = i32::try_from(days).map_err(|_| invalid())?;
            Ok(ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(
                days, 0,
            ))))
        }
        DataType::Timestamp(_, _)
            if !value.is_null()
                && matches!(offset_type, DataType::Duration(_) | DataType::Interval(_)) =>
        {
            Ok(value)
        }
        _ => Err(invalid()),
    }
}

/// `key` with its floating-point zeros and NaNs alike, as Spark compares the keys of windows.
fn normalize_float_key(key: Expr, schema: &DFSchemaRef) -> PlanResult<Expr> {
    if NormalizeFloatKeys::has_float(&key.get_type(schema)?) {
        Ok(ScalarUDF::from(NormalizeFloatKeys::new()).call(vec![key]))
    } else {
        Ok(key)
    }
}
