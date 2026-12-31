use std::ops::{Div, Mul, Rem, Sub};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, IntervalUnit, TimeUnit};
use async_recursion::async_recursion;
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, expr, lit, try_cast, when};
use lakeserve_common::spec;
use lakeserve_common::stack::Deeper;
use lakeserve_common::utils::datetime::time_unit_to_multiplier;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::plan::PlanService;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_common_datafusion::variant::is_variant_storage_field;
use lakeserve_function::scalar::datetime::spark_interval::{
    SparkCalendarInterval, SparkDayTimeInterval, SparkYearMonthInterval, YearMonthIntervalMonths,
};
use lakeserve_function::scalar::datetime::timestamp_cast::{
    cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
};
use lakeserve_function::scalar::spark_cast::{SparkCast, SparkCastMode};
use lakeserve_function::scalar::spark_to_string::{SparkToLargeUtf8, SparkToUtf8, SparkToUtf8View};
use lakeserve_function::scalar::string::make_valid_utf8::MakeValidUtf8;
use lakeserve_function::scalar::variant::spark_cast_to_variant::SparkCastToVariant;
use lakeserve_function::scalar::variant::spark_variant_get::SparkVariantGet;
use lakeserve_function::scalar::variant::spark_variant_to_json::SparkVariantToJsonUdf;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::expression::predicate::spark_interval_metadata_for_expression;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    /// Resolves a cast. Its column keeps the name of a value that has one, as in Spark, unless the
    /// cast is `in_cast`, the value of another: that one's name has both written out.
    #[async_recursion]
    pub(super) async fn resolve_expression_cast(
        &self,
        expr: spec::Expr,
        cast_to_type: spec::DataType,
        is_try: bool,
        in_cast: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        if let spec::DataType::UserDefined {
            jvm_class,
            python_class,
            ..
        } = &cast_to_type
        {
            let resolved = self
                .resolve_named_expression(expr.clone(), schema, state)
                .await?;
            let field = resolved.expr.to_field(schema)?.1;
            if let Some(metadata) = field.metadata().get(spec::SPARK_UDT_METADATA_KEY) {
                let source: spec::SparkUdtMetadata = serde_json::from_str(metadata)
                    .map_err(|e| PlanError::internal(format!("invalid UDT metadata: {e}")))?;
                let same_type = match (&source.jvm_class, jvm_class) {
                    (Some(source), Some(target)) => source == target,
                    (None, None) => {
                        source.python_class.is_some() && source.python_class == *python_class
                    }
                    _ => false,
                };
                if same_type {
                    return Ok(resolved);
                }
                // Different JVM UDTs can accept each other's user classes through
                // inheritance. Without that hierarchy, leave them unsupported.
                if source.jvm_class.is_none() || jvm_class.is_none() {
                    return Err(PlanError::analysis(
                        "cannot cast between incompatible user-defined types",
                    ));
                }
            }
        }

        let written_out = in_cast || matches!(expr, spec::Expr::Cast { .. });
        // CAST(expr AS VARIANT) is rewritten to the SparkCastToVariant UDF, before
        // resolve_data_type converts Variant to Struct.
        if matches!(cast_to_type, spec::DataType::Variant) {
            let NamedExpr { expr, name, .. } = self.resolve_cast_input(expr, schema, state).await?;
            let name = if written_out || need_rename_cast(&expr) {
                let prefix = if is_try { "TRY_" } else { "" };
                vec![format!("{}CAST({} AS VARIANT)", prefix, name.one()?)]
            } else {
                name
            };
            let expr = ScalarUDF::new_from_impl(SparkCastToVariant::new()).call(vec![expr]);
            return Ok(NamedExpr::new(name, expr));
        }

        // Extract the DayTimeInterval field unit before resolving to Arrow type,
        // since it determines the multiplier for numeric-to-interval casts.
        // Spark uses the end field (or start field for single-field intervals)
        // to interpret the numeric value: e.g. DayTimeIntervalType(DAY, DAY) treats
        // the value as days, while DayTimeIntervalType(DAY, SECOND) treats it as seconds.
        let day_time_interval_field = match &cast_to_type {
            spec::DataType::Interval {
                interval_unit: spec::IntervalUnit::DayTime,
                start_field,
                end_field,
            } => end_field.or(*start_field),
            _ => None,
        };
        let spark_interval_metadata = match &cast_to_type {
            spec::DataType::Interval {
                interval_unit,
                start_field,
                end_field,
            } => spec::SparkIntervalMetadata::try_new(*interval_unit, *start_field, *end_field)?
                .map(spec::SparkIntervalMetadata::to_json)
                .transpose()?,
            _ => None,
        };
        let cast_to_type = self.resolve_data_type(&cast_to_type, state)?;
        let NamedExpr { expr, name, .. } = self.resolve_cast_input(expr, schema, state).await?;
        let name = if written_out || need_rename_cast(&expr) {
            let service = self.ctx.extension::<PlanService>()?;
            let data_type_string = service
                .plan_formatter()
                .data_type_to_simple_string(&cast_to_type)?;
            vec![format!(
                "{}CAST({} AS {})",
                if is_try { "TRY_" } else { "" },
                name.one()?,
                data_type_string.to_ascii_uppercase()
            )]
        } else {
            name
        };
        let expr = self.cast_value(
            expr,
            cast_to_type,
            day_time_interval_field,
            is_try,
            self.config.ansi_mode,
            schema,
        )?;
        Ok(match spark_interval_metadata {
            Some(metadata) => {
                // Nested expressions consume the Expr without its NamedExpr metadata.
                // Keep the target qualifier on the cast field as well as the projection.
                let field = expr.to_field(schema)?.1;
                let mut field_metadata = field.metadata().clone();
                field_metadata.insert(
                    spec::SPARK_INTERVAL_METADATA_KEY.to_string(),
                    metadata.clone(),
                );
                let field = Arc::new(field.as_ref().clone().with_metadata(field_metadata));
                let expr = match expr {
                    expr::Expr::Cast(cast) => {
                        expr::Expr::Cast(expr::Cast::new_from_field(cast.expr, field))
                    }
                    expr::Expr::TryCast(cast) => {
                        expr::Expr::TryCast(expr::TryCast::new_from_field(cast.expr, field))
                    }
                    expr => expr::Expr::Cast(expr::Cast::new_from_field(Box::new(expr), field)),
                };
                NamedExpr::new(name, expr).with_metadata(vec![(
                    spec::SPARK_INTERVAL_METADATA_KEY.to_string(),
                    metadata,
                )])
            }
            None => NamedExpr::new(name, expr),
        })
    }

    async fn resolve_cast_input(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        match expr {
            spec::Expr::Cast {
                expr,
                cast_to_type,
                is_try,
                ..
            } => {
                let cast =
                    self.resolve_expression_cast(*expr, cast_to_type, is_try, true, schema, state);
                Deeper::new(cast).await
            }
            expr => self.resolve_named_expression(expr, schema, state).await,
        }
    }

    /// Casts a resolved value as Spark's CAST does; `ansi` selects ANSI or legacy behaviour.
    pub(crate) fn cast_value(
        &self,
        expr: expr::Expr,
        cast_to_type: DataType,
        day_time_interval_field: Option<spec::IntervalFieldType>,
        is_try: bool,
        ansi: bool,
        schema: &DFSchemaRef,
    ) -> PlanResult<expr::Expr> {
        let expr_field = expr.to_field(schema)?.1;
        let expr_type = expr_field.data_type().clone();
        let expr_is_variant = is_variant_storage_field(expr_field.as_ref());
        let mode = if is_try {
            SparkCastMode::Null
        } else {
            SparkCastMode::new(ansi)
        };
        if !expr_is_variant && SparkCast::applies(&expr_type, &cast_to_type) {
            return Ok(SparkCast::cast(expr, &expr_type, &cast_to_type, mode)?);
        }
        let override_string_cast = matches!(
            expr_type,
            DataType::Float32
                | DataType::Float64
                | DataType::Date32
                | DataType::Date64
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Duration(_)
                | DataType::Interval(_)
                | DataType::Timestamp(_, _)
                | DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(_, _)
                | DataType::ListView(_)
                | DataType::LargeListView(_)
                | DataType::Struct(_)
                | DataType::Map(_, _)
        );
        // Spark renders TIMESTAMP in the session time zone, whatever zone labels the values.
        let session_timezone = self.config.session_timezone_label();
        Ok(match (expr_type, cast_to_type.clone(), is_try) {
            (
                DataType::Timestamp(_, None),
                DataType::Timestamp(TimeUnit::Microsecond, Some(timezone)),
                is_try,
            ) => cast_timestamp_ntz_to_ltz(expr, &timezone, is_try),
            (DataType::Timestamp(_, Some(_)), DataType::Timestamp(unit, None), is_try) => {
                let local = cast_timestamp_ltz_to_ntz(expr, &session_timezone, is_try);
                if unit == TimeUnit::Microsecond {
                    local
                } else {
                    cast(local, cast_to_type)
                }
            }
            // Spark takes the date in the session time zone, whatever zone labels the values. The
            // analyzer converts a cast, and unwraps it in a comparison with a DATE constant, but
            // not a `try_cast`.
            (DataType::Timestamp(unit, Some(_)), DataType::Date32, true) => try_cast(
                cast(
                    expr,
                    DataType::Timestamp(unit, Some(Arc::clone(&session_timezone))),
                ),
                DataType::Date32,
            ),
            (_, DataType::Utf8, _) if expr_is_variant => cast(
                ScalarUDF::new_from_impl(SparkVariantToJsonUdf::new()).call(vec![expr]),
                DataType::Utf8,
            ),
            (_, DataType::LargeUtf8, _) if expr_is_variant => cast(
                ScalarUDF::new_from_impl(SparkVariantToJsonUdf::new()).call(vec![expr]),
                DataType::LargeUtf8,
            ),
            (_, DataType::Utf8View, _) if expr_is_variant => {
                ScalarUDF::new_from_impl(SparkVariantToJsonUdf::new()).call(vec![expr])
            }
            (_, to, is_try) if expr_is_variant => {
                let service = self.ctx.extension::<PlanService>()?;
                let data_type_string = service.plan_formatter().data_type_to_simple_string(&to)?;
                ScalarUDF::new_from_impl(SparkVariantGet::new(is_try)).call(vec![
                    expr,
                    lit("$"),
                    lit(data_type_string),
                ])
            }
            (from, DataType::Timestamp(time_unit, _) | DataType::Duration(time_unit), _)
                if from.is_numeric() =>
            {
                let multiplier = match (day_time_interval_field, &cast_to_type) {
                    (Some(field), DataType::Duration(_)) => day_time_field_to_microseconds(field),
                    _ => time_unit_to_multiplier(&time_unit),
                };
                cast(expr.mul(lit(multiplier)), cast_to_type)
            }
            (DataType::Timestamp(time_unit, _), to, _) if to.is_numeric() => {
                let units = cast(expr, DataType::Int64);
                let per_second = time_unit_to_multiplier(&time_unit);
                if to.is_integer() {
                    // Spark floors to whole seconds: one microsecond before the epoch is -1.
                    let seconds = units.clone().div(lit(per_second));
                    cast(
                        when(
                            units.rem(lit(per_second)).lt(lit(0_i64)),
                            seconds.clone().sub(lit(1_i64)),
                        )
                        .otherwise(seconds)?,
                        to,
                    )
                } else {
                    cast(
                        cast(units, DataType::Float64).div(lit(per_second as f64)),
                        to,
                    )
                }
            }
            // An interval that ends in days, hours or minutes is a number of those.
            (DataType::Duration(TimeUnit::Microsecond), to, is_try)
                if (to.is_integer() || to.is_decimal())
                    && let Some(field) = whole_day_time_unit(expr_field.as_ref())? =>
            {
                let units = cast(expr, DataType::Int64).div(lit(field));
                if is_try {
                    try_cast(units, to)
                } else {
                    cast(units, to)
                }
            }
            (from, DataType::Boolean, _) if from.is_decimal() => {
                expr.not_eq(lit(ScalarValue::new_zero(&from)?))
            }
            (DataType::Boolean, to, is_try) if to.is_decimal() => {
                let number = cast(expr, DataType::Int32);
                if is_try {
                    try_cast(number, to)
                } else {
                    cast(number, to)
                }
            }
            (DataType::Duration(time_unit), to, _) if to.is_numeric() => cast(
                lit(1.0)
                    .div(lit(time_unit_to_multiplier(&time_unit)))
                    .mul(cast(expr, DataType::Int64)),
                to,
            ),
            (DataType::Interval(IntervalUnit::YearMonth), to, is_try) if to.is_integer() => {
                let interval_metadata = expr_field
                    .metadata()
                    .get(spec::SPARK_INTERVAL_METADATA_KEY)
                    .map(|value| spec::SparkIntervalMetadata::from_json(value))
                    .transpose()?;
                let months = ScalarUDF::from(YearMonthIntervalMonths::new()).call(vec![expr]);
                let value = if matches!(
                    interval_metadata,
                    Some(spec::SparkIntervalMetadata::YearMonth {
                        end_field: spec::YearMonthIntervalField::Year,
                        ..
                    })
                ) {
                    months / lit(12_i32)
                } else {
                    months
                };
                if is_try {
                    try_cast(value, to)
                } else {
                    cast(value, to)
                }
            }
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Interval(IntervalUnit::YearMonth),
                _,
            ) => ScalarUDF::new_from_impl(SparkYearMonthInterval::new()).call(vec![expr]),
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Duration(TimeUnit::Microsecond),
                _,
            ) => ScalarUDF::new_from_impl(SparkDayTimeInterval::new()).call(vec![expr]),
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Interval(IntervalUnit::MonthDayNano),
                _,
            ) => ScalarUDF::new_from_impl(SparkCalendarInterval::new()).call(vec![expr]),
            // Spark keeps a BINARY's bytes as the string's, unchecked; an Arrow string holds valid
            // UTF-8, so invalid sequences become U+FFFD rather than an error.
            (
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                _,
            ) => cast(
                ScalarUDF::new_from_impl(MakeValidUtf8::for_binary_cast()).call(vec![expr]),
                cast_to_type,
            ),
            (_, DataType::Utf8, _) if override_string_cast => {
                SparkToUtf8::udf(Some(session_timezone))
                    .call(spark_string_cast_arguments(expr, schema)?)
            }
            (_, DataType::LargeUtf8, _) if override_string_cast => {
                SparkToLargeUtf8::udf(Some(session_timezone))
                    .call(spark_string_cast_arguments(expr, schema)?)
            }
            (_, DataType::Utf8View, _) if override_string_cast => {
                SparkToUtf8View::udf(Some(session_timezone))
                    .call(spark_string_cast_arguments(expr, schema)?)
            }
            (DataType::Date32 | DataType::Date64, to, _)
                if to.is_numeric() || matches!(to, DataType::Boolean) =>
            {
                if !is_try && ansi {
                    return Err(cast_mismatch(
                        to.is_numeric(),
                        "\"DATE\"",
                        &self.sql_type(&to)?,
                    ));
                }
                lit(ScalarValue::try_from(&to)?)
            }
            // Spark has no cast of a number or a boolean to a date, in either mode.
            (from, DataType::Date32 | DataType::Date64, _)
                if from.is_numeric() || matches!(from, DataType::Boolean) =>
            {
                return Err(cast_mismatch(
                    ansi && from.is_numeric(),
                    &self.sql_type(&from)?,
                    "\"DATE\"",
                ));
            }
            (_, to, true) => try_cast(expr, to),
            (_, to, _) => cast(expr, to),
        })
    }
}

/// The microseconds in the last field of a day-time interval's type, unless that is SECOND, which
/// has a fraction.
fn whole_day_time_unit(field: &Field) -> PlanResult<Option<i64>> {
    let Some(metadata) = field.metadata().get(spec::SPARK_INTERVAL_METADATA_KEY) else {
        return Ok(None);
    };
    Ok(match spec::SparkIntervalMetadata::from_json(metadata)? {
        spec::SparkIntervalMetadata::DayTime { end_field, .. } => match end_field {
            spec::DayTimeIntervalField::Day => Some(86_400_000_000),
            spec::DayTimeIntervalField::Hour => Some(3_600_000_000),
            spec::DayTimeIntervalField::Minute => Some(60_000_000),
            spec::DayTimeIntervalField::Second => None,
        },
        spec::SparkIntervalMetadata::YearMonth { .. } => None,
    })
}

/// Spark's error for a cast between types it cannot cast: with a suggestion of a function in
/// ANSI mode for numbers and dates.
fn cast_mismatch(with_suggestion: bool, from: &str, to: &str) -> PlanError {
    let class = if with_suggestion {
        "CAST_WITH_FUNC_SUGGESTION"
    } else {
        "CAST_WITHOUT_SUGGESTION"
    };
    PlanError::AnalysisError(format!(
        "[DATATYPE_MISMATCH.{class}] Cannot resolve the cast due to data type mismatch: cannot cast {from} to {to}."
    ))
}

fn spark_string_cast_arguments(
    expr: expr::Expr,
    schema: &DFSchemaRef,
) -> PlanResult<Vec<expr::Expr>> {
    let interval = spark_interval_metadata_for_expression(&expr, schema)?;
    let mut arguments = vec![expr];
    if let Some(interval) = interval {
        // Physical expression serialization does not preserve intermediate field metadata.
        arguments.push(lit(interval.to_json()?));
    }
    Ok(arguments)
}

fn day_time_field_to_microseconds(field: spec::IntervalFieldType) -> i64 {
    match field {
        spec::IntervalFieldType::Day => 86_400_000_000,
        spec::IntervalFieldType::Hour => 3_600_000_000,
        spec::IntervalFieldType::Minute => 60_000_000,
        // Second, or Year/Month (shouldn't appear for DayTime intervals)
        _ => 1_000_000,
    }
}

/// Whether Spark writes out the cast of `expr` in the name of its column. It keeps the name of one
/// that has a name.
fn need_rename_cast(expr: &expr::Expr) -> bool {
    !matches!(
        expr,
        expr::Expr::Alias(_) | expr::Expr::Column(_) | expr::Expr::OuterReferenceColumn(..)
    )
}
