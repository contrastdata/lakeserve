use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, TimeUnit};
use async_recursion::async_recursion;
use datafusion_common::DFSchemaRef;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, expr, lit, try_cast};
use lakeserve_common::spec;
use lakeserve_common::stack::Deeper;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::plan::PlanService;
use lakeserve_common_datafusion::type_name::spark_sql_type;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_common_datafusion::variant::is_variant_storage_field;
use lakeserve_function::scalar::datetime::timestamp_cast::{
    cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
};
use lakeserve_function::scalar::spark_cast::{SparkCast, SparkCastMode};
use lakeserve_function::scalar::spark_cast_check::cast_mismatch;
use lakeserve_function::scalar::spark_to_string::{SparkToLargeUtf8, SparkToUtf8, SparkToUtf8View};
use lakeserve_function::scalar::string::make_valid_utf8::MakeValidUtf8;
use lakeserve_function::scalar::variant::spark_cast_to_variant::SparkCastToVariant;
use lakeserve_function::scalar::variant::spark_variant_get::SparkVariantGet;
use lakeserve_function::scalar::variant::spark_variant_to_json::SparkVariantToJsonUdf;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::expression::coercion::in_zone;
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

        let to = self.cast_target(&cast_to_type, state)?;
        let spark_interval_metadata = to
            .metadata()
            .get(spec::SPARK_INTERVAL_METADATA_KEY)
            .cloned();
        let NamedExpr { expr, name, .. } = self.resolve_cast_input(expr, schema, state).await?;
        let name = if written_out || need_rename_cast(&expr) {
            vec![format!(
                "{}CAST({} AS {})",
                if is_try { "TRY_" } else { "" },
                name.one()?,
                spark_sql_type(&to)
            )]
        } else {
            name
        };
        let mode = if is_try {
            SparkCastMode::Null
        } else {
            SparkCastMode::new(self.config.ansi_mode)
        };
        let expr = self.cast_explicitly(expr, &to, mode, schema)?;
        let Some(metadata) = spark_interval_metadata else {
            return Ok(NamedExpr::new(name, expr));
        };
        // Expressions around the cast see its field, but not the metadata of the projection.
        let field = expr.to_field(schema)?.1;
        let expr = if field.metadata().get(spec::SPARK_INTERVAL_METADATA_KEY) == Some(&metadata) {
            expr
        } else {
            let mut field_metadata = field.metadata().clone();
            field_metadata.insert(
                spec::SPARK_INTERVAL_METADATA_KEY.to_string(),
                metadata.clone(),
            );
            let field = Arc::new(field.as_ref().clone().with_metadata(field_metadata));
            match expr {
                expr::Expr::Cast(cast) => {
                    expr::Expr::Cast(expr::Cast::new_from_field(cast.expr, field))
                }
                expr::Expr::TryCast(cast) => {
                    expr::Expr::TryCast(expr::TryCast::new_from_field(cast.expr, field))
                }
                expr => expr::Expr::Cast(expr::Cast::new_from_field(Box::new(expr), field)),
            }
        };
        Ok(NamedExpr::new(name, expr).with_metadata(vec![(
            spec::SPARK_INTERVAL_METADATA_KEY.to_string(),
            metadata,
        )]))
    }

    /// The type that a cast names, with the units of an interval in its metadata.
    pub(in crate::resolver) fn cast_target(
        &self,
        data_type: &spec::DataType,
        state: &mut PlanResolverState,
    ) -> PlanResult<Field> {
        let to = Field::new("value", self.resolve_data_type(data_type, state)?, true);
        let spec::DataType::Interval {
            interval_unit,
            start_field,
            end_field,
        } = data_type
        else {
            return Ok(to);
        };
        let units = spec::SparkIntervalMetadata::try_new(*interval_unit, *start_field, *end_field)?
            .map(spec::SparkIntervalMetadata::to_json)
            .transpose()?;
        let units = units.map(|units| (spec::SPARK_INTERVAL_METADATA_KEY.to_string(), units));
        Ok(to.with_metadata(units.into_iter().collect::<HashMap<_, _>>()))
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

    /// Casts a value where a query says so. Spark refuses this between some types.
    pub(crate) fn cast_explicitly(
        &self,
        expr: expr::Expr,
        to: &Field,
        mode: SparkCastMode,
        schema: &DFSchemaRef,
    ) -> PlanResult<expr::Expr> {
        let from = expr.to_field(schema)?.1;
        if !is_variant_storage_field(from.as_ref())
            && !is_variant_storage_field(to)
            && let Some(mismatch) = cast_mismatch(&from, to, mode)
        {
            return Err(PlanError::AnalysisError(mismatch));
        }
        self.cast_value(expr, to, mode, schema)
    }

    /// Casts a resolved value to the type of `to`, whose metadata tells the units of an interval, as
    /// Spark's CAST does.
    pub(crate) fn cast_value(
        &self,
        expr: expr::Expr,
        to: &Field,
        mode: SparkCastMode,
        schema: &DFSchemaRef,
    ) -> PlanResult<expr::Expr> {
        let is_try = mode == SparkCastMode::Null;
        let cast_to_type = to.data_type().clone();
        let expr_field = expr.to_field(schema)?.1;
        let expr_type = expr_field.data_type().clone();
        let expr_is_variant = is_variant_storage_field(expr_field.as_ref());
        // Spark renders TIMESTAMP in the session time zone, whatever zone labels the values.
        let session_timezone = self.config.session_timezone_label();
        if !expr_is_variant && SparkCast::applies_to_fields(&expr_field, to) {
            let local = in_zone(&expr_type, &session_timezone);
            return Ok(if expr_type.is_nested() && local != expr_type {
                let from = expr_field.as_ref().clone().with_data_type(local.clone());
                SparkCast::cast_field(cast(expr, local), &from, to, mode)?
            } else {
                SparkCast::cast_field(expr, &expr_field, to, mode)?
            });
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
            (_, to, true) => try_cast(expr, to),
            (_, to, _) => cast(expr, to),
        })
    }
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

/// Whether Spark writes out the cast of `expr` in the name of its column. It keeps the name of one
/// that has a name.
fn need_rename_cast(expr: &expr::Expr) -> bool {
    !matches!(
        expr,
        expr::Expr::Alias(_) | expr::Expr::Column(_) | expr::Expr::OuterReferenceColumn(..)
    )
}
