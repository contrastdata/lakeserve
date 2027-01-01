//! Spark's casts, where they differ from Arrow's: of strings to other types, and of numbers that may
//! not fit or that Arrow rounds otherwise, also in arrays, maps and structs.
//!
//! [`SparkCast::cast`] is the one way to plan such a cast. The conversions themselves are in
//! [`spark_string_cast`], [`spark_string_to_decimal`], [`spark_numeric_cast`], and with the functions
//! that also parse a DATE or a TIMESTAMP with a format.
//!
//! [`spark_string_cast`]: crate::scalar::spark_string_cast
//! [`spark_string_to_decimal`]: crate::scalar::spark_string_to_decimal
//! [`spark_numeric_cast`]: crate::scalar::spark_numeric_cast

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, Date32Array, FixedSizeListArray, GenericListArray,
    MapArray, OffsetSizeTrait, StructArray, new_null_array,
};
use datafusion::arrow::compute::kernels::cmp::neq;
use datafusion::arrow::compute::{CastOptions, can_cast_types, cast_with_options};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Decimal256Type, Field, FieldRef, Int8Type, Int16Type, Int32Type,
    Int64Type, IntervalUnit, TimeUnit,
};
use datafusion::physical_expr::expressions::{CastExpr, TryCastExpr};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion_common::config::ConfigTimeZone;
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::{
    ColumnarValue, Expr, ExprSchemable, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, TypeSignature, Volatility, cast, lit, try_cast,
};
use lakeserve_common::spec::SPARK_INTERVAL_METADATA_KEY;
use lakeserve_common_datafusion::type_name::{spark_field_type_to_string, spark_interval_type};
use lakeserve_common_datafusion::variant::is_marked_variant_storage_type;
use parquet_variant_compute::VariantArray;

use crate::scalar::datetime::convert_tz::ConvertTz;
use crate::scalar::datetime::spark_date::SparkDate;
use crate::scalar::datetime::spark_timestamp::SparkTimestamp;
use crate::scalar::datetime::utils::{special_constant, string_array_iter};
use crate::scalar::spark_numeric_cast::{self, overflow_error};
use crate::scalar::spark_string_cast::cast_strings;
use crate::scalar::spark_string_to_decimal::convert_strings;
use crate::scalar::spark_string_to_interval::cast_strings_to_intervals;
use crate::scalar::spark_temporal_cast::{from_number, to_number, truncate, unit};
use crate::scalar::spark_to_string::to_utf8;
use crate::scalar::string::make_valid_utf8::make_valid_utf8_inner;
use crate::scalar::variant::to_variant::variants;
use crate::scalar::variant::variant_cast::VariantCast;

/// What a cast does with a value that does not convert.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SparkCastMode {
    /// ANSI mode: fail.
    Fail,
    /// `try_cast`: NULL.
    Null,
    /// Without ANSI mode: NULL for a string, and Java's cast for a number.
    Legacy,
}

/// How to cast: the mode, and the time zone of the session, which the values of a VARIANT need.
#[derive(Debug, Clone, Copy)]
pub(super) struct CastContext<'a> {
    pub(super) mode: SparkCastMode,
    pub(super) timezone: &'a str,
}

impl SparkCastMode {
    /// The mode of `CAST`.
    pub fn new(ansi: bool) -> Self {
        if ansi { Self::Fail } else { Self::Legacy }
    }
}

/// `spark_*cast(value, NULL of the target type, name of the target type)`. The function's name tells
/// the mode, so that the name and the arguments are all it takes to send it to a worker. The type's
/// name is for whoever reads the plan, and tells the units of an interval. A cast of an interval has
/// the name of its type as well.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkCast {
    signature: Signature,
    mode: SparkCastMode,
    /// Whether it reads timestamps. One that is only a time depends on the current date, and those of
    /// a VARIANT on the time zone.
    reads_timestamps: bool,
}

impl SparkCast {
    /// Casts `value` from the type `from` to `to`: with Arrow's cast where it is Spark's.
    pub fn cast(value: Expr, from: &DataType, to: &DataType, mode: SparkCastMode) -> Result<Expr> {
        let field = |data_type: &DataType| Field::new("value", data_type.clone(), true);
        Self::cast_field(value, &field(from), &field(to), mode)
    }

    /// [`Self::cast`] between the types of two fields, which tell the units of intervals.
    pub fn cast_field(value: Expr, from: &Field, to: &Field, mode: SparkCastMode) -> Result<Expr> {
        let data_type = to.data_type();
        Ok(if Self::applies_to_fields(from, to) {
            // A VARIANT has strings and timestamps in it.
            let reads_timestamps = |(from, to): &(&Field, &Field)| {
                is_variant(from)
                    || from.data_type().is_string()
                        && matches!(to.data_type(), DataType::Timestamp(..))
            };
            let mut leaves = Leaves::default();
            leaves.add(from, to);
            let cast = Self::new(mode, leaves.types.iter().any(reads_timestamps));
            let mut arguments = vec![
                value,
                lit(ScalarValue::try_from(data_type)?),
                lit(spark_field_type_to_string(to)?),
            ];
            if is_interval(from.data_type()) {
                arguments.push(lit(spark_field_type_to_string(from)?));
            }
            cast.udf().call(arguments)
        } else if from.data_type() == data_type {
            value
        } else if mode == SparkCastMode::Null {
            try_cast(value, data_type.clone())
        } else {
            cast(value, data_type.clone())
        })
    }

    /// Whether this function casts `from` to `to`: if Spark's cast differs from Arrow's, for the type
    /// or for one in it.
    pub fn applies(from: &DataType, to: &DataType) -> bool {
        let field = |data_type: &DataType| Field::new("value", data_type.clone(), true);
        Self::applies_to_fields(&field(from), &field(to))
    }

    /// [`Self::applies`] for the types of two fields, which tell the units of intervals.
    pub fn applies_to_fields(from: &Field, to: &Field) -> bool {
        if !from.data_type().is_nested() {
            return differs(from, to);
        }
        let mut leaves = Leaves::default();
        let differs = |from, to| differs(from, to) || differs_in_nested(from, to);
        leaves.add(from, to)
            && (leaves.renamed || leaves.types.iter().any(|(from, to)| differs(from, to)))
            && leaves.types.iter().all(|(from, to)| {
                differs(from, to) || can_cast_types(from.data_type(), to.data_type())
            })
    }

    pub fn from_name(name: &str) -> Option<Self> {
        use SparkCastMode::*;
        [Fail, Null, Legacy]
            .into_iter()
            .flat_map(|mode| [false, true].map(|timestamps| Self::new(mode, timestamps)))
            .find(|cast| cast.name() == name)
    }

    /// The function, registered as one that gives the same result on every node.
    pub fn udf(self) -> ScalarUDF {
        ScalarUDF::from(self).with_reuse_registration("lakeserve.spark_cast")
    }

    fn new(mode: SparkCastMode, reads_timestamps: bool) -> Self {
        let volatility = if reads_timestamps {
            Volatility::Stable
        } else {
            Volatility::Immutable
        };
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(3), TypeSignature::Any(4)],
                volatility,
            ),
            mode,
            reads_timestamps,
        }
    }
}

/// The value that `expr` casts, if it is a cast, whether Arrow's or Spark's.
pub fn cast_input(expr: &Expr) -> Option<&Expr> {
    match expr {
        Expr::Cast(cast) => Some(&cast.expr),
        Expr::TryCast(cast) => Some(&cast.expr),
        Expr::ScalarFunction(call) if call.func.inner().is::<SparkCast>() => call.args.first(),
        _ => None,
    }
}

/// [`cast_input`] for a physical expression.
pub fn physical_cast_input(expr: &Arc<dyn PhysicalExpr>) -> Option<&Arc<dyn PhysicalExpr>> {
    if let Some(cast) = expr.downcast_ref::<CastExpr>() {
        return Some(cast.expr());
    }
    if let Some(cast) = expr.downcast_ref::<TryCastExpr>() {
        return Some(cast.expr());
    }
    ScalarFunctionExpr::try_downcast_func::<SparkCast>(expr.as_ref())?
        .args()
        .first()
}

/// Whether Spark's cast of a value of the type of `from`, which is not nested, to that of `to` differs
/// from Arrow's.
fn differs(from: &Field, to: &Field) -> bool {
    use DataType::*;
    if is_variant(from) || is_variant(to) {
        return !(is_variant(from) && is_variant(to) || from.data_type().is_null());
    }
    match (from.data_type(), to.data_type()) {
        (Utf8 | LargeUtf8 | Utf8View, to) => matches!(
            to,
            Boolean
                | Int8
                | Int16
                | Int32
                | Int64
                | Float32
                | Float64
                | Decimal128(..)
                | Decimal256(..)
                | Date32
                | Timestamp(TimeUnit::Microsecond, _)
                | Duration(TimeUnit::Microsecond)
                | Interval(IntervalUnit::YearMonth | IntervalUnit::MonthDayNano)
        ),
        (Boolean, to) => to.is_decimal() || counts(to),
        (Int8 | Int16 | Int32 | Int64, Binary) => true,
        (from, to) if from.is_numeric() => {
            counts(to)
                || from.is_decimal() && *to == Boolean
                || (matches!(from, Int8 | Int16 | Int32 | Int64 | Float32 | Float64)
                    || from.is_decimal())
                    && spark_numeric_cast::differs(from, to)
        }
        (Date32 | Date64, to) => to.is_numeric() || *to == Boolean,
        (Time64(TimeUnit::Microsecond), to) => to.is_integer() || to.is_decimal(),
        (from_type, to_type) if counts(from_type) => {
            to_type.is_numeric()
                || *to_type == Boolean
                || is_interval(from_type)
                    && from_type == to_type
                    && matches!((unit(from), unit(to)), (Ok(Some(from)), Ok(Some(to))) if from < to)
        }
        _ => false,
    }
}

fn is_variant(field: &Field) -> bool {
    is_marked_variant_storage_type(field.data_type())
}

/// Whether the values of a type count a unit that Spark casts to and from numbers.
fn counts(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Timestamp(_, Some(_))) || is_interval(data_type)
}

fn is_interval(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Duration(TimeUnit::Microsecond) | DataType::Interval(IntervalUnit::YearMonth)
    )
}

/// [`differs`] for more types in arrays, maps and structs. Outside them, the planner casts these with
/// functions of their own, which can use the statistics of a column: [`ConvertTz`] and
/// [`SparkToUtf8`].
///
/// [`SparkToUtf8`]: crate::scalar::spark_to_string::SparkToUtf8
fn differs_in_nested(from: &Field, to: &Field) -> bool {
    use DataType::*;
    match (from.data_type(), to.data_type()) {
        (Date32 | Date64 | Timestamp(_, None), Timestamp(TimeUnit::Microsecond, Some(_)))
        | (Timestamp(_, Some(_)), Timestamp(TimeUnit::Microsecond, None)) => true,
        (from, Utf8) => !from.is_null(),
        _ => false,
    }
}

fn is_calendar_interval(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Interval(IntervalUnit::MonthDayNano))
}

/// The types that are not nested in two types of the same shape, by position. A VARIANT is one of them,
/// whatever its values are and the other type is.
#[derive(Default)]
struct Leaves<'a> {
    types: Vec<(&'a Field, &'a Field)>,
    /// Whether a struct has fields of other names, which Spark's cast ignores.
    renamed: bool,
}

impl<'a> Leaves<'a> {
    /// Adds those of `from` and `to`. Returns whether the types have the same shape.
    fn add(&mut self, from: &'a Field, to: &'a Field) -> bool {
        use DataType::*;
        if is_variant(from) || is_variant(to) {
            self.types.push((from, to));
            return true;
        }
        match (from.data_type(), to.data_type()) {
            (Struct(from), Struct(to)) => {
                self.renamed |= from
                    .iter()
                    .zip(to)
                    .any(|(from, to)| from.name() != to.name());
                from.len() == to.len() && from.iter().zip(to).all(|(from, to)| self.add(from, to))
            }
            (FixedSizeList(_, from), FixedSizeList(_, to)) if from != to => false,
            (List(from), List(to))
            | (LargeList(from), LargeList(to))
            | (FixedSizeList(from, _), FixedSizeList(to, _)) => self.add(from, to),
            (Map(from, _), Map(to, _)) => match (from.data_type(), to.data_type()) {
                // The names of a map's entries are not those of fields.
                (Struct(from), Struct(to)) => {
                    from.len() == to.len()
                        && from.iter().zip(to).all(|(from, to)| self.add(from, to))
                }
                _ => false,
            },
            (from_type, to_type) => {
                self.types.push((from, to));
                !from_type.is_nested() && !to_type.is_nested()
            }
        }
    }
}

/// The DECIMALs of `precision` and `scale` whose cast to a floating-point type `to` is `value`, from
/// the first to before the second. Both are the first of a greater cast if there is none. `None` if
/// one of the two is not of the type.
fn decimals_of(value: f64, to: &DataType, precision: u8, scale: i8) -> Option<(i128, i128)> {
    let cast = |unscaled: i128| {
        let text = format!("{unscaled}e{}", -i32::from(scale));
        // The nearest value, as Spark's cast.
        match to {
            DataType::Float32 => text.parse::<f32>().ok().map(f64::from),
            _ => text.parse::<f64>().ok(),
        }
    };
    let end = 10_i128.checked_pow(u32::from(precision))?;
    // The first of the type for which `is` holds. It holds for all that follow.
    let first = |is: &dyn Fn(f64) -> bool| {
        let (mut low, mut high) = (1 - end, end);
        while low < high {
            // Their mean rounded down. Neither their sum nor their difference fits 128 bits.
            let middle = (low >> 1) + (high >> 1) + (low & high & 1);
            if is(cast(middle)?) {
                high = middle;
            } else {
                low = middle + 1;
            }
        }
        (low < end).then_some(low)
    };
    Some((first(&|cast| cast >= value)?, first(&|cast| cast > value)?))
}

impl ScalarUDFImpl for SparkCast {
    fn name(&self) -> &str {
        match (self.mode, self.reads_timestamps) {
            (SparkCastMode::Legacy, false) => "spark_cast",
            (SparkCastMode::Fail, false) => "spark_ansi_cast",
            (SparkCastMode::Null, false) => "spark_try_cast",
            (SparkCastMode::Legacy, true) => "spark_cast_timestamps",
            (SparkCastMode::Fail, true) => "spark_ansi_cast_timestamps",
            (SparkCastMode::Null, true) => "spark_try_cast_timestamps",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [_, to, _] | [_, to, _, _] => Ok(to.clone()),
            _ => exec_err!("{} takes three or four arguments", self.name()),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let ([value, to, _] | [value, to, _, _]) = args.arg_fields else {
            return exec_err!("{} takes three or four arguments", self.name());
        };
        // NaN and the infinities are a NULL DECIMAL in every mode.
        let from_float = matches!(value.data_type(), DataType::Float32 | DataType::Float64)
            && to.data_type().is_decimal();
        let nullable = value.is_nullable() || self.mode != SparkCastMode::Fail || from_float;
        Ok(Arc::new(Field::new(
            self.name(),
            to.data_type().clone(),
            nullable,
        )))
    }

    /// A comparison of a DECIMAL as a floating-point number with a constant is one of DECIMALs, which
    /// can use the statistics of a column.
    fn preimage(
        &self,
        args: &[Expr],
        constant: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        let [value, _, _] = args else {
            return Ok(PreimageResult::None);
        };
        let (number, to) = match constant {
            Expr::Literal(ScalarValue::Float64(Some(number)), _) => (*number, DataType::Float64),
            Expr::Literal(ScalarValue::Float32(Some(number)), _) => {
                (f64::from(*number), DataType::Float32)
            }
            _ => return Ok(PreimageResult::None),
        };
        let DataType::Decimal128(precision, scale) = value.get_type(info.schema())? else {
            return Ok(PreimageResult::None);
        };
        let Some((start, end)) = (!number.is_nan())
            .then(|| decimals_of(number, &to, precision, scale))
            .flatten()
        else {
            return Ok(PreimageResult::None);
        };
        let decimal = |unscaled| ScalarValue::Decimal128(Some(unscaled), precision, scale);
        Ok(PreimageResult::Range {
            expr: value.clone(),
            interval: Box::new(Interval::try_new(decimal(start), decimal(end))?),
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some(value) = args.args.first() else {
            return exec_err!("{} takes three or four arguments", self.name());
        };
        let special = special_constant(value, args.return_field.data_type(), &args.config_options)?;
        if let Some(special) = special {
            return Ok(special);
        }
        let is_scalar = matches!(value, ColumnarValue::Scalar(_));
        let input = value.to_array(if is_scalar { 1 } else { args.number_rows })?;
        let named = |position: usize, data_type: &DataType| {
            let name = match args.args.get(position) {
                Some(ColumnarValue::Scalar(name)) => name.try_as_str().flatten(),
                _ => None,
            };
            field_of_name(data_type, name.unwrap_or_default())
        };
        let to = &named(2, args.return_field.data_type())?;
        let from = &named(3, input.data_type())?;
        let timezone = args.config_options.execution.time_zone.as_ref();
        let timezone = timezone.map_or("UTC", ConfigTimeZone::as_str);
        let context = |mode| CastContext { mode, timezone };
        let output = match self.mode {
            // Nested values may hold some that no row shows, which must not fail.
            SparkCastMode::Fail if to.data_type().is_nested() => {
                let output = cast_array(&input, from, to, context(SparkCastMode::Null));
                // It fails for a map key, which cannot be NULL.
                if output.as_ref().map_or(true, |output| output.refused) {
                    require(&input, from, to, timezone)?;
                }
                output?.array
            }
            mode => cast_array(&input, from, to, context(mode))?.array,
        };
        Ok(if is_scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?)
        } else {
            ColumnarValue::Array(output)
        })
    }
}

/// Casts `array`, the values of the field `from`, to the type of `to`.
pub(super) fn cast_values(
    array: &ArrayRef,
    from: &Field,
    to: &Field,
    context: CastContext,
) -> Result<ArrayRef> {
    Ok(cast_array(array, from, to, context)?.array)
}

/// The result of a cast, and whether a value of it is NULL that was not.
struct Cast {
    array: ArrayRef,
    refused: bool,
}

/// Casts `array`, the values of the field `from`, to the type of `to`. The metadata of
/// both tells the units of an interval.
fn cast_array(array: &ArrayRef, from: &Field, to: &Field, context: CastContext) -> Result<Cast> {
    use DataType::*;
    if array.data_type() == to.data_type() && !differs(from, to) && !to.data_type().is_nested() {
        return Ok(Cast {
            array: Arc::clone(array),
            refused: false,
        });
    }
    let mut refused = false;
    let mut cast = |array: &ArrayRef, from: &Field, to: &Field| {
        let output = cast_array(array, from, to, context)?;
        refused |= output.refused;
        Ok::<_, DataFusionError>(output.array)
    };
    let array: ArrayRef = match (array.data_type(), to.data_type()) {
        _ if is_variant(from) != is_variant(to) => {
            let output = cast_leaf(array, from, to, context)?;
            refused = output.null_count() > array.null_count();
            output
        }
        (Struct(from), Struct(fields)) => {
            let array = array.as_struct();
            let columns = array.columns().iter().zip(from.iter().zip(fields));
            let columns = columns.map(|(column, (from, to))| cast(column, from, to));
            Arc::new(StructArray::try_new(
                fields.clone(),
                columns.collect::<Result<_>>()?,
                array.nulls().cloned(),
            )?)
        }
        (List(from), List(field)) => {
            let array = array.as_list::<i32>();
            let values = cast(array.values(), from, field)?;
            list(array, field, values)?
        }
        (LargeList(from), LargeList(field)) => {
            let array = array.as_list::<i64>();
            let values = cast(array.values(), from, field)?;
            list(array, field, values)?
        }
        (FixedSizeList(from, _), FixedSizeList(field, size)) => {
            let array = array.as_fixed_size_list();
            let values = cast(array.values(), from, field)?;
            let nulls = array.nulls().cloned();
            Arc::new(FixedSizeListArray::try_new(
                Arc::clone(field),
                *size,
                values,
                nulls,
            )?)
        }
        (Map(from, _), Map(field, sorted)) => {
            let array = array.as_map();
            let entries: ArrayRef = Arc::new(array.entries().clone());
            Arc::new(MapArray::try_new(
                Arc::clone(field),
                array.offsets().clone(),
                cast(&entries, from, field)?.as_struct().clone(),
                array.nulls().cloned(),
                *sorted,
            )?)
        }
        _ => {
            let output = cast_leaf(array, from, to, context)?;
            refused = output.null_count() > array.null_count();
            output
        }
    };
    Ok(Cast { array, refused })
}

fn list<O: OffsetSizeTrait>(
    array: &GenericListArray<O>,
    field: &FieldRef,
    values: ArrayRef,
) -> Result<ArrayRef> {
    Ok(Arc::new(GenericListArray::try_new(
        Arc::clone(field),
        array.offsets().clone(),
        values,
        array.nulls().cloned(),
    )?))
}

/// Casts values that are not nested, or to or from a VARIANT.
fn cast_leaf(array: &ArrayRef, from: &Field, to: &Field, context: CastContext) -> Result<ArrayRef> {
    use DataType::*;
    let to_type = to.data_type();
    let mode = context.mode;
    let fail = mode == SparkCastMode::Fail;
    if differs(from, to) && is_variant(to) {
        return Ok(cast_with_options(
            &variants(from, array)?,
            to_type,
            &CastOptions::default(),
        )?);
    }
    if differs(from, to) && is_variant(from) {
        let variants = VariantArray::try_new(array.as_ref())?;
        let cast = VariantCast {
            // Without ANSI mode too.
            strict: mode != SparkCastMode::Null,
            timezone: Arc::from(context.timezone),
        };
        return cast.cast(&variants.iter().collect::<Vec<_>>(), to);
    }
    match (array.data_type(), to_type) {
        (Utf8 | LargeUtf8 | Utf8View, Decimal128(precision, scale)) => {
            convert_strings::<Decimal128Type>(array, *precision, *scale, fail)
        }
        (Utf8 | LargeUtf8 | Utf8View, Decimal256(precision, scale)) => {
            convert_strings::<Decimal256Type>(array, *precision, *scale, fail)
        }
        (Utf8 | LargeUtf8 | Utf8View, Date32) => {
            let dates = string_array_iter(array.as_ref())?.map(|value| match value {
                Some(value) => SparkDate::string_to_date32(value, !fail),
                None => Ok(None),
            });
            Ok(Arc::new(dates.collect::<Result<Date32Array>>()?))
        }
        (Utf8 | LargeUtf8 | Utf8View, Timestamp(TimeUnit::Microsecond, timezone)) => {
            SparkTimestamp::try_new(timezone.clone(), fail, false)?.cast_strings(array)
        }
        (Utf8 | LargeUtf8 | Utf8View, to_type)
            if is_interval(to_type) || is_calendar_interval(to_type) =>
        {
            cast_strings_to_intervals(array, to, mode)
        }
        (Utf8 | LargeUtf8 | Utf8View, to_type) if differs(from, to) => {
            cast_strings(array, to_type, mode)
        }
        (Date32 | Date64, to_type) if differs(from, to) => Ok(new_null_array(to_type, array.len())),
        (from_type, to_type)
            if (counts(from_type) || matches!(from_type, Time64(_))) && differs(from, to) =>
        {
            let Some(from_unit) = unit(from)? else {
                return exec_err!("{from_type} does not count a unit");
            };
            if from_type == to_type {
                return truncate(array, unit(to)?.unwrap_or(1));
            }
            let output = to_number(array, from_unit, to_type)?;
            or_overflow(array, output, from, to, mode)
        }
        (_, to_type) if counts(to_type) && differs(from, to) => {
            let Some(to_unit) = unit(to)? else {
                return exec_err!("{to_type} does not count a unit");
            };
            let output = from_number(array, to_type, to_unit, mode == SparkCastMode::Legacy)?;
            or_overflow(array, output, from, to, mode)
        }
        (Boolean, to_type) if to_type.is_decimal() => {
            let numbers = cast_with_options(array, &Int32, &CastOptions::default())?;
            let output = cast_with_options(&numbers, to_type, &CastOptions::default())?;
            or_overflow(array, output, from, to, mode)
        }
        (from_type, Boolean) if from_type.is_decimal() => {
            let zero = ScalarValue::new_zero(from_type)?.to_scalar()?;
            Ok(Arc::new(neq(array, &zero)?))
        }
        // The bytes of an integer, the highest first.
        (Int8 | Int16 | Int32 | Int64, Binary) => {
            macro_rules! bytes {
                ($type:ty) => {
                    array
                        .as_primitive::<$type>()
                        .iter()
                        .map(|value| value.map(|value| value.to_be_bytes()))
                        .collect::<BinaryArray>()
                };
            }
            Ok(Arc::new(match array.data_type() {
                Int8 => bytes!(Int8Type),
                Int16 => bytes!(Int16Type),
                Int32 => bytes!(Int32Type),
                _ => bytes!(Int64Type),
            }))
        }
        (_, to_type) if differs(from, to) => {
            let (output, overflow) = spark_numeric_cast::cast(array, to_type, mode)?;
            match overflow {
                Some(row) if fail => Err(overflow_error(array, row, from, to)),
                _ => Ok(output),
            }
        }
        (
            Date32 | Date64 | Timestamp(_, None),
            Timestamp(TimeUnit::Microsecond, Some(timezone)),
        ) => {
            let local = cast_with_options(
                array,
                &Timestamp(TimeUnit::Microsecond, None),
                &CastOptions::default(),
            )?;
            ConvertTz::cast(!fail).cast_to_timestamp(&local, timezone)
        }
        (Timestamp(_, Some(timezone)), Timestamp(TimeUnit::Microsecond, None)) => {
            ConvertTz::cast(!fail).cast_to_local(array, timezone)
        }
        (Binary | LargeBinary | BinaryView, Utf8) => {
            make_valid_utf8_inner(std::slice::from_ref(array))
        }
        (_, Utf8) if differs_in_nested(from, to) => to_utf8(array, from),
        (_, to_type) => {
            let options = CastOptions {
                safe: !fail,
                ..Default::default()
            };
            Ok(cast_with_options(array, to_type, &options)?)
        }
    }
}

/// `output`, the cast of `array`, or Spark's error for the first value that does not fit. A cast of or
/// to an interval fails without ANSI mode too.
fn or_overflow(
    array: &ArrayRef,
    output: ArrayRef,
    from: &Field,
    to: &Field,
    mode: SparkCastMode,
) -> Result<ArrayRef> {
    let fails = match mode {
        SparkCastMode::Fail => true,
        SparkCastMode::Null => false,
        SparkCastMode::Legacy => is_interval(from.data_type()) || is_interval(to.data_type()),
    };
    if fails && output.null_count() > array.null_count() {
        let mut rows = 0..array.len();
        if let Some(row) = rows.find(|&row| array.is_valid(row) && output.is_null(row)) {
            return Err(overflow_error(array, row, from, to));
        }
    }
    Ok(output)
}

/// A field of the type with a name that [`spark_field_type_to_string`] gives.
pub(super) fn field_of_name(data_type: &DataType, name: &str) -> Result<Field> {
    let field = Field::new("value", data_type.clone(), true);
    Ok(match spark_interval_type(name) {
        Some(interval) if is_interval(data_type) => {
            let json = interval
                .to_json()
                .map_err(|error| exec_datafusion_err!("{error}"))?;
            field.with_metadata(std::collections::HashMap::from([(
                SPARK_INTERVAL_METADATA_KEY.to_string(),
                json,
            )]))
        }
        _ => field,
    })
}

/// Fails with Spark's error for the first value of `array` that does not convert to `to`. Only the
/// values of rows count: an array may hold others, as under a NULL list.
fn require(array: &ArrayRef, from: &Field, to: &Field, timezone: &str) -> Result<()> {
    use DataType::*;
    if array.data_type() == to.data_type() && !differs(from, to) && !to.data_type().is_nested() {
        return Ok(());
    }
    let strict = CastContext {
        mode: SparkCastMode::Fail,
        timezone,
    };
    if is_variant(from) != is_variant(to) {
        return cast_leaf(array, from, to, strict).map(|_| ());
    }
    let mut rows = (0..array.len()).filter(|&row| array.is_valid(row));
    match (array.data_type(), to.data_type()) {
        (Struct(from), Struct(to)) => rows.try_for_each(|row| {
            let mut columns = array.as_struct().columns().iter().zip(from.iter().zip(to));
            columns.try_for_each(|(column, (from, to))| {
                require(&column.slice(row, 1), from, to, timezone)
            })
        }),
        (List(from), List(field)) => {
            let array = array.as_list::<i32>();
            rows.try_for_each(|row| require(&array.value(row), from, field, timezone))
        }
        (LargeList(from), LargeList(field)) => {
            let array = array.as_list::<i64>();
            rows.try_for_each(|row| require(&array.value(row), from, field, timezone))
        }
        (FixedSizeList(from, _), FixedSizeList(field, _)) => {
            let array = array.as_fixed_size_list();
            rows.try_for_each(|row| require(&array.value(row), from, field, timezone))
        }
        (Map(from, _), Map(field, _)) => {
            let array = array.as_map();
            rows.try_for_each(|row| {
                let entries: ArrayRef = Arc::new(array.value(row));
                require(&entries, from, field, timezone)
            })
        }
        _ => cast_leaf(array, from, to, strict).map(|_| ()),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int32Array, StringArray};
    use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
    use datafusion::arrow::datatypes::{Int32Type, Int64Type, TimestampMicrosecondType};

    use super::*;

    fn list(value: DataType) -> DataType {
        DataType::List(Arc::new(Field::new("item", value, true)))
    }

    fn field(array: &ArrayRef) -> Field {
        of(array.data_type().clone())
    }

    fn utc(mode: SparkCastMode) -> CastContext<'static> {
        CastContext {
            mode,
            timezone: "UTC",
        }
    }

    fn of(data_type: DataType) -> Field {
        Field::new("value", data_type, true)
    }

    #[test]
    fn a_sliced_list_keeps_its_nulls() -> Result<()> {
        let values = StringArray::from(vec!["9", "1.5", "x", "7"]);
        let array: ArrayRef = Arc::new(GenericListArray::<i32>::try_new(
            Arc::new(Field::new("item", DataType::Utf8, true)),
            OffsetBuffer::from_lengths([1, 2, 0, 1]),
            Arc::new(values),
            Some(NullBuffer::from(vec![true, true, false, true])),
        )?);
        let output = cast_array(
            &array.slice(1, 3),
            &field(&array),
            &of(list(DataType::Int64)),
            utc(SparkCastMode::Legacy),
        )?
        .array;
        let output = output.as_list::<i32>();
        assert_eq!(output.len(), 3);
        assert!(output.is_null(1));
        let row = |row| {
            let value = output.value(row);
            value.as_primitive::<Int64Type>().iter().collect::<Vec<_>>()
        };
        assert_eq!(row(0), [Some(1), None]);
        assert_eq!(row(2), [Some(7)]);
        Ok(())
    }

    #[test]
    fn a_struct_keeps_the_fields_that_do_not_change() -> Result<()> {
        let named = |name, data_type| Arc::new(Field::new(name, data_type, true));
        let array: ArrayRef = Arc::new(StructArray::try_new(
            vec![named("a", DataType::Utf8), named("b", DataType::Int32)].into(),
            vec![
                Arc::new(StringArray::from(vec!["x", "3"])),
                Arc::new(Int32Array::from(vec![300, 4])),
            ],
            None,
        )?);
        let to = vec![named("a", DataType::Int64), named("b", DataType::Int32)];
        let output = cast_array(
            &array,
            &field(&array),
            &of(DataType::Struct(to.into())),
            utc(SparkCastMode::Legacy),
        )?
        .array;
        let output = output.as_struct();
        assert!(output.column(0).is_null(0));
        assert_eq!(output.column(0).as_primitive::<Int64Type>().value(1), 3);
        assert_eq!(output.column(1), array.as_struct().column(1));
        assert!(
            cast_array(
                &array,
                &field(&array),
                &of(list(DataType::Int64)),
                utc(SparkCastMode::Legacy)
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn ansi_mode_fails_only_for_the_values_of_rows() -> Result<()> {
        // The second row is NULL, but holds a string that does not convert.
        let lists = |rows: Vec<bool>| -> Result<ArrayRef> {
            Ok(Arc::new(GenericListArray::<i32>::try_new(
                Arc::new(Field::new("item", DataType::Utf8, true)),
                OffsetBuffer::from_lengths([1, 1, 1]),
                Arc::new(StringArray::from(vec!["9", "x", "7"])),
                Some(NullBuffer::from(rows)),
            )?))
        };
        let run = |array: &ArrayRef, to: DataType, mode| {
            let to = ScalarValue::try_from(&to)?;
            let field = Arc::new(Field::new("output", to.data_type(), true));
            SparkCast::new(mode, false)
                .invoke_with_args(ScalarFunctionArgs {
                    args: vec![
                        ColumnarValue::Array(Arc::clone(array)),
                        ColumnarValue::Scalar(to),
                    ],
                    arg_fields: vec![],
                    number_rows: array.len(),
                    return_field: field,
                    config_options: Arc::new(Default::default()),
                })?
                .to_array(array.len())
        };
        let hidden = lists(vec![true, false, true])?;
        let output = run(&hidden, list(DataType::Int32), SparkCastMode::Fail)?;
        let output = output.as_list::<i32>();
        assert_eq!(output.null_count(), 1);
        assert_eq!(output.value(2).as_primitive::<Int32Type>().value(0), 7);

        let seen = lists(vec![true, true, true])?;
        let error = run(&seen, list(DataType::Int32), SparkCastMode::Fail);
        let message = "The value 'x' of the type \"STRING\" cannot be cast to \"INT\"";
        assert!(error.is_err_and(|error| error.to_string().contains(message)));
        let output = run(&seen, list(DataType::Int32), SparkCastMode::Null)?;
        assert!(output.as_list::<i32>().value(1).is_null(0));
        Ok(())
    }

    #[test]
    fn every_function_has_a_name() {
        use SparkCastMode::*;
        for mode in [Fail, Null, Legacy] {
            for timestamps in [false, true] {
                let cast = SparkCast::new(mode, timestamps);
                assert_eq!(SparkCast::from_name(cast.name()), Some(cast));
            }
        }
        assert!(SparkCast::from_name("cast").is_none());
    }

    #[test]
    fn a_cast_is_planned_for_the_types_it_reads() -> Result<()> {
        let string = datafusion_expr::col("s");
        let name = |from: DataType, to: DataType| {
            let cast = SparkCast::cast(string.clone(), &from, &to, SparkCastMode::Fail)?;
            assert_eq!(cast_input(&cast), Some(&string));
            Ok::<_, DataFusionError>(match cast {
                Expr::ScalarFunction(call) => call.func.name().to_string(),
                _ => "arrow".to_string(),
            })
        };
        let timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
        let field = |name, data_type| {
            DataType::Struct(vec![Arc::new(Field::new(name, data_type, true))].into())
        };
        assert_eq!(name(DataType::Utf8, DataType::Int32)?, "spark_ansi_cast");
        assert_eq!(name(DataType::Utf8, DataType::Binary)?, "arrow");
        assert_eq!(name(DataType::Int32, DataType::Int64)?, "arrow");
        let timestamps = "spark_ansi_cast_timestamps";
        assert_eq!(name(DataType::Utf8, timestamp.clone())?, timestamps);
        let (from, to) = (list(DataType::Utf8), list(timestamp));
        assert_eq!(name(from, to)?, timestamps);
        // Fields correspond by position.
        let (from, to) = (field("a", DataType::Int32), field("b", DataType::Int64));
        assert_eq!(name(from, to)?, "spark_ansi_cast");
        let (from, to) = (field("a", DataType::Int32), field("a", DataType::Int64));
        assert_eq!(name(from, to)?, "arrow");
        assert_eq!(cast_input(&string), None);
        Ok(())
    }

    #[test]
    fn only_ansi_mode_keeps_an_input_from_being_null() -> Result<()> {
        use SparkCastMode::*;
        let nullable = |from: DataType, nullable, to, mode| {
            let field = |data_type, nullable| Arc::new(Field::new("value", data_type, nullable));
            let output = SparkCast::new(mode, false).return_field_from_args(ReturnFieldArgs {
                arg_fields: &[
                    field(from, nullable),
                    field(to, true),
                    field(DataType::Utf8, false),
                ],
                scalar_arguments: &[None, None, None],
            })?;
            Ok::<_, DataFusionError>(output.is_nullable())
        };
        for mode in [Fail, Null, Legacy] {
            for input in [false, true] {
                let output = nullable(DataType::Utf8, input, DataType::Int32, mode)?;
                assert_eq!(output, input || mode != Fail);
            }
        }
        // NaN is a NULL DECIMAL.
        let decimal = DataType::Decimal128(5, 2);
        assert!(nullable(DataType::Float64, false, decimal.clone(), Fail)?);
        assert!(!nullable(DataType::Int64, false, decimal, Fail)?);
        Ok(())
    }

    #[test]
    fn a_decimal_compares_with_a_double_as_a_decimal() {
        let decimals = |value| decimals_of(value, &DataType::Float64, 5, 2);
        assert_eq!(decimals(2.5), Some((250, 251)));
        assert_eq!(decimals(-2.51), Some((-251, -250)));
        assert_eq!(decimals(0.0), Some((0, 1)));
        // No DECIMAL(5,2) is 2.505.
        assert_eq!(decimals(2.505), Some((251, 251)));
        // None is greater.
        assert_eq!(decimals(999.99), None);
        assert_eq!(decimals(f64::INFINITY), None);
        assert_eq!(decimals(f64::NEG_INFINITY), Some((-99999, -99999)));
        // Several DECIMALs are the same FLOAT or DOUBLE.
        let many = decimals_of(16777216.0, &DataType::Float32, 10, 0);
        assert_eq!(many, Some((16777216, 16777218)));
        let (start, end) = decimals_of(1e20, &DataType::Float64, 38, 2).unwrap_or_default();
        assert!(start < 10_i128.pow(22) && 10_i128.pow(22) < end);
    }

    #[test]
    fn nested_dates_and_numbers_become_text_and_timestamps() -> Result<()> {
        let dates: ArrayRef = Arc::new(Date32Array::from(vec![Some(19905), None]));
        let zone = |name: &str| DataType::Timestamp(TimeUnit::Microsecond, Some(name.into()));
        let mode = utc(SparkCastMode::Fail);
        // Midnight in New York, in summer.
        let output = cast_leaf(&dates, &field(&dates), &of(zone("America/New_York")), mode)?;
        let output = output.as_primitive::<TimestampMicrosecondType>();
        assert_eq!(output.value(0), (19905 * 24 + 4) * 3_600_000_000);
        assert!(output.is_null(1));
        let output = cast_leaf(&dates, &field(&dates), &of(DataType::Utf8), mode)?;
        assert_eq!(output.as_string::<i32>().value(0), "2024-07-01");
        // Alone, such a value is cast by another function.
        assert!(!SparkCast::applies(&DataType::Date32, &DataType::Utf8));
        assert!(SparkCast::applies(
            &list(DataType::Date32),
            &list(DataType::Utf8)
        ));
        Ok(())
    }
}
