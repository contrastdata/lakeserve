//! Spark's types for comparing values of different types.
//!
//! `=`, `IN`, `IN (SELECT ..)`, `JOIN .. USING` and `nullif` all go through [`Comparison::coerce`]: it
//! finds the type in which Spark compares the values, by one rule for values that are not nested
//! ([`Comparison::common_type`]), and casts each value to it as `CAST` does. Values that need no other
//! type than native coercion gives them are left to it.
//!
//! Values that become those of one column or array go through [`unify`], by the rule of
//! [`CommonType`].
//! <https://github.com/apache/spark/blob/v4.1.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/AnsiTypeCoercion.scala>
//! <https://github.com/apache/spark/blob/v4.1.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/TypeCoercion.scala>

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, IntervalUnit, TimeUnit};
use datafusion_common::{DFSchema, Result, ScalarValue};
use datafusion_expr::expr::Cast;
use datafusion_expr::{Expr, ExprSchemable, cast};
use datafusion_expr_common::operator::Operator;
use lakeserve_common::spec::SPARK_INTERVAL_METADATA_KEY;
use lakeserve_common_datafusion::schema::with_nullable_values;
use lakeserve_common_datafusion::type_coercion::common_type::CommonType;
use lakeserve_common_datafusion::type_name::spark_sql_type;
use lakeserve_function::scalar::datetime::timestamp_cast::cast_timestamp_ntz_to_ltz;
use lakeserve_function::scalar::spark_cast::{SparkCast, SparkCastMode};

use crate::config::PlanConfig;
use crate::error::{PlanError, PlanResult};
use crate::resolver::expression::ordering::check_order;
use crate::resolver::expression::predicate::stringify_non_ansi_expression;

/// What compares the values. Without ANSI mode, Spark's type depends on it.
#[derive(Clone, Copy)]
pub(crate) enum ComparedBy {
    /// A comparison operator, or the key of a join with `USING`.
    Operator(Operator),
    /// `IN`, with a list or a subquery.
    List,
}

/// A value that is compared, and its type.
pub(crate) struct Compared {
    pub value: Expr,
    pub data_type: DataType,
}

impl Compared {
    pub fn new(value: Expr, schema: &DFSchema) -> Result<Self> {
        let data_type = value.get_type(schema)?;
        Ok(Self { value, data_type })
    }

    /// The type that decides how the value is compared. An integer constant that FLOAT holds exactly
    /// compares with FLOATs as one of them, which saves casting them all to DOUBLE.
    fn deciding_type(&self, among_floats: bool) -> DataType {
        const FLOAT_EXACT: i64 = 1 << 24;
        let exact = |value: i64| value.unsigned_abs() <= FLOAT_EXACT.unsigned_abs();
        let is_exact = match &self.value {
            Expr::Literal(ScalarValue::Int8(Some(_)) | ScalarValue::Int16(Some(_)), _) => true,
            Expr::Literal(ScalarValue::Int32(Some(value)), _) => exact(i64::from(*value)),
            Expr::Literal(ScalarValue::Int64(Some(value)), _) => exact(*value),
            _ => false,
        };
        if among_floats && is_exact {
            DataType::Float32
        } else {
            self.data_type.clone()
        }
    }
}

pub(crate) struct Comparison<'a> {
    by: ComparedBy,
    config: &'a PlanConfig,
}

impl<'a> Comparison<'a> {
    pub fn new(by: ComparedBy, config: &'a PlanConfig) -> Self {
        Self { by, config }
    }

    /// The name of what compares the values.
    fn name(&self) -> String {
        match self.by {
            ComparedBy::Operator(Operator::Eq | Operator::NotEq) => "=".to_string(),
            ComparedBy::Operator(Operator::IsDistinctFrom | Operator::IsNotDistinctFrom) => {
                "<=>".to_string()
            }
            ComparedBy::Operator(operator) => operator.to_string(),
            ComparedBy::List => "in".to_string(),
        }
    }

    /// Casts `values` to the types in which Spark compares them. Returns whether one changed.
    pub fn coerce(&self, values: &mut [Compared], schemas: &[&DFSchema]) -> PlanResult<bool> {
        for value in values.iter() {
            check_order(&self.name(), &value.data_type)?;
        }
        let among_floats = values
            .iter()
            .any(|value| value.data_type == DataType::Float32);
        let types = values
            .iter()
            .map(|value| value.deciding_type(among_floats))
            .collect::<Vec<_>>();
        self.check_dates(values)?;
        let common = self.common_types(&types.iter().collect::<Vec<_>>());
        let changed = common.is_some();
        // Values are only compared natively if the same parts of them can be NULL.
        let has_nullable_parts = values.iter().any(|v| has_nullable_parts(&v.data_type));
        let targets = match common {
            Some(targets) if has_nullable_parts => {
                targets.iter().map(with_nullable_values).collect()
            }
            Some(targets) => targets,
            None if has_nullable_parts => types.iter().map(with_nullable_values).collect(),
            None => return Ok(false),
        };
        let schemas = schemas.iter().cycle();
        for ((value, target), schema) in values.iter_mut().zip(targets).zip(schemas) {
            if value.data_type != target || has_nullable_parts {
                let expr = std::mem::take(&mut value.value);
                let field = |data_type: &DataType| Field::new("value", data_type.clone(), true);
                let (from, to) = (field(&value.data_type), field(&target));
                value.value = cast_implicitly(expr, &from, &to, schema, self.config)?;
                value.data_type = target;
            }
        }
        Ok(changed)
    }

    /// Refuses to compare a date with a number, which native coercion takes for one of days.
    fn check_dates(&self, values: &[Compared]) -> PlanResult<()> {
        let find = |is: fn(&DataType) -> bool| {
            let value = values.iter().find(|value| is(&value.data_type))?;
            Some(Field::new("value", value.data_type.clone(), true))
        };
        let is_date = |t: &DataType| matches!(t, DataType::Date32 | DataType::Date64);
        match (find(is_date), find(DataType::is_numeric)) {
            (Some(date), Some(number)) => Err(PlanError::analysis(format!(
                "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"{}\" due to data type mismatch: the values that it compares have incompatible types (\"{}\" and \"{}\").",
                self.name(),
                spark_sql_type(&date),
                spark_sql_type(&number)
            ))),
            _ => Ok(()),
        }
    }

    /// The type for each of `types` in which Spark compares values of these types. A nested type
    /// keeps its own form, and has the common types of what is in it. `None` if native coercion
    /// finds the types.
    pub fn common_types(&self, types: &[&DataType]) -> Option<Vec<DataType>> {
        let first = types.iter().find(|t| !t.is_null())?;
        match first {
            DataType::Struct(fields) => {
                let structs = types
                    .iter()
                    .map(|t| match t {
                        DataType::Struct(other) if self.same_names(fields, other) => Some(other),
                        DataType::Null => Some(fields),
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>()?;
                let mut columns = Vec::with_capacity(fields.len());
                let mut changed = false;
                for (index, name) in fields.iter().map(|field| field.name()).enumerate() {
                    let column = structs.iter().map(|fields| &fields[index]);
                    let types = column.clone().map(|field| field.data_type());
                    let targets = self.common_types(&types.collect::<Vec<_>>());
                    changed |= targets.is_some();
                    columns.push(match targets {
                        Some(targets) => column
                            .zip(targets)
                            .map(|(field, target)| {
                                Arc::new(with_type(field, target).with_name(name))
                            })
                            .collect::<Vec<_>>(),
                        None => column.cloned().collect(),
                    });
                }
                changed.then(|| {
                    (0..types.len())
                        .map(|row| {
                            let fields = columns.iter().map(|column| Arc::clone(&column[row]));
                            DataType::Struct(fields.collect())
                        })
                        .collect()
                })
            }
            DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..) => {
                let fields = types
                    .iter()
                    .map(|t| match (t, first) {
                        (DataType::Null, t) | (t, _) => match t {
                            DataType::List(field)
                            | DataType::LargeList(field)
                            | DataType::FixedSizeList(field, _) => Some(field),
                            _ => None,
                        },
                    })
                    .collect::<Option<Vec<_>>>()?;
                let elements = fields.iter().map(|field| field.data_type());
                let targets = self.common_types(&elements.collect::<Vec<_>>())?;
                let of = |(t, (field, target)): (&&DataType, (&FieldRef, DataType))| {
                    let field = Arc::new(with_type(field, target));
                    match if t.is_null() { first } else { t } {
                        DataType::LargeList(_) => DataType::LargeList(field),
                        DataType::FixedSizeList(_, size) => DataType::FixedSizeList(field, *size),
                        _ => DataType::List(field),
                    }
                };
                Some(
                    types
                        .iter()
                        .zip(fields.into_iter().zip(targets))
                        .map(of)
                        .collect(),
                )
            }
            _ => {
                let target = self.common_type(types)?;
                Some(vec![target; types.len()])
            }
        }
    }

    /// The type in which Spark compares values of `types`, none of them nested, if it differs from
    /// the one that native coercion finds.
    fn common_type(&self, types: &[&DataType]) -> Option<DataType> {
        let others = types
            .iter()
            .filter(|t| !t.is_string() && !t.is_null())
            .copied()
            .collect::<Vec<_>>();
        let all = |is: fn(&DataType) -> bool| others.iter().all(|t| is(t));
        let any = |is: fn(&DataType) -> bool| others.iter().any(|t| is(t));
        let is_float = |t: &DataType| matches!(t, DataType::Float32 | DataType::Float64);
        if !types.iter().any(|t| t.is_string()) {
            // Without ANSI mode, `true` equals 1.
            if !self.config.ansi_mode
                && matches!(self.by, ComparedBy::Operator(operator) if !is_ordering(operator))
                && any(|t| t == &DataType::Boolean)
            {
                return (others.iter().copied().find(|t| t.is_numeric())).cloned();
            }
            // FLOAT holds neither every integer nor every DECIMAL.
            let widens = any(DataType::is_decimal) && any(is_float)
                || self.config.ansi_mode
                    && any(|t| t == &DataType::Float32)
                    && any(DataType::is_integer);
            return (widens && all(DataType::is_numeric)).then_some(DataType::Float64);
        }
        if others.is_empty() {
            return None;
        }
        let is_time = |t: &DataType| {
            matches!(
                t,
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(..)
            )
        };
        if self.config.ansi_mode {
            // A string takes the widest type of the others' kind.
            return if all(DataType::is_integer) {
                Some(DataType::Int64)
            } else if all(DataType::is_numeric) {
                Some(DataType::Float64)
            } else if all(|t| t == &DataType::Boolean) {
                Some(DataType::Boolean)
            } else if all(|t| t == &DataType::Date32) {
                Some(DataType::Date32)
            } else if all(is_time) {
                Some(self.timestamp(&others))
            } else {
                None
            };
        }
        match self.by {
            ComparedBy::List => all(|t| {
                t.is_numeric()
                    || t.is_temporal() && t != &DataType::Interval(IntervalUnit::MonthDayNano)
            })
            .then_some(DataType::Utf8),
            ComparedBy::Operator(operator) => {
                let to_string = self.config.legacy_type_coercion_datetime_to_string
                    && is_ordering(operator)
                    && any(|t| {
                        matches!(
                            t,
                            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, Some(_))
                        )
                    });
                match others.first()? {
                    _ if to_string => Some(DataType::Utf8),
                    other if other.is_decimal() => Some(DataType::Float64),
                    DataType::Timestamp(..) => Some(self.timestamp(&others)),
                    other => SparkCast::applies(&DataType::Utf8, other).then(|| (*other).clone()),
                }
            }
        }
    }

    /// TIMESTAMP if one of `types` is, and else TIMESTAMP_NTZ.
    fn timestamp(&self, types: &[&DataType]) -> DataType {
        let zoned = types
            .iter()
            .any(|t| matches!(t, DataType::Timestamp(_, Some(_))));
        let timezone = zoned.then(|| self.config.session_timezone_label());
        DataType::Timestamp(TimeUnit::Microsecond, timezone)
    }

    fn same_names(&self, left: &Fields, right: &Fields) -> bool {
        left.len() == right.len()
            && left.iter().zip(right).all(|(left, right)| {
                if self.config.case_sensitive {
                    left.name() == right.name()
                } else {
                    left.name().eq_ignore_ascii_case(right.name())
                }
            })
    }
}

/// Whether a part of a nested type, such as a field of a struct, can be NULL.
fn has_nullable_parts(data_type: &DataType) -> bool {
    let nullable = |part: &Field| part.is_nullable() || has_nullable_parts(part.data_type());
    match data_type {
        DataType::List(part)
        | DataType::ListView(part)
        | DataType::LargeList(part)
        | DataType::LargeListView(part)
        | DataType::FixedSizeList(part, _)
        | DataType::Map(part, _) => nullable(part),
        DataType::Struct(parts) => parts.iter().any(|part| nullable(part)),
        _ => false,
    }
}

/// Casts `value` from the type `from` to the type `to` that it has in common with other values, as
/// `CAST` does. A cast of a TIMESTAMP depends on the session's time zone, whatever zone labels it.
pub(crate) fn cast_implicitly(
    value: Expr,
    from: &Field,
    to: &Field,
    schema: &DFSchema,
    config: &PlanConfig,
) -> Result<Expr> {
    let timezone = &config.session_timezone_label();
    match (from.data_type(), to.data_type()) {
        // The optimizer can find that `value` is never NULL and narrow its type, for instance from
        // `STRUCT<a INT>` to `STRUCT<a INT NOT NULL>`. This cast then restores the type that the
        // other values have. It costs nothing otherwise, as a cast to the same type is not run.
        (from, to) if from == to && has_nullable_parts(to) => Ok(cast(value, to.clone())),
        (from, to) if from == to => Ok(value),
        (
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None),
            DataType::Timestamp(TimeUnit::Microsecond, Some(timezone)),
        ) => Ok(cast_timestamp_ntz_to_ltz(value, timezone, false)),
        (DataType::Timestamp(..), DataType::Timestamp(..)) => {
            Ok(cast(value, to.data_type().clone()))
        }
        (from, to) if to.is_string() && text_differs(from) => {
            let text = stringify_non_ansi_expression(value, from, schema, timezone)?;
            SparkCast::cast(text, &DataType::Utf8, to, SparkCastMode::Fail)
        }
        (data_type, _) => {
            let local = in_zone(data_type, timezone);
            let value = if data_type.is_nested() && &local != data_type {
                cast(value, local.clone())
            } else {
                value
            };
            let from = from.clone().with_data_type(local);
            SparkCast::cast_field(value, &from, to, SparkCastMode::new(config.ansi_mode))
        }
    }
}

/// Values that become those of one column, or the results of one expression.
pub(crate) struct Unified {
    /// The values, cast to their common type.
    pub values: Vec<Expr>,
    /// The common type, whose metadata tells the units of an interval.
    pub field: Field,
}

/// Which of Spark's rules finds the common type of values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Widening {
    /// A string has a type in common with any other simple value.
    WithStrings,
    WithoutStrings,
    /// The values of one type must all be values of the other, and the mode makes no difference:
    /// how the functions of arrays find the type of two arrays, or of an array and a value.
    Tightest,
}

/// How Spark finds the common type of values by the rule `widening`.
pub(crate) fn common_type<'a>(
    widening: Widening,
    session_timezone: &'a Arc<str>,
    config: &PlanConfig,
) -> CommonType<'a> {
    CommonType {
        ansi_mode: config.ansi_mode && widening != Widening::Tightest,
        case_sensitive: config.case_sensitive,
        session_timezone,
        with_strings: widening == Widening::WithStrings,
        with_same_decimal: widening == Widening::Tightest,
    }
}

/// Casts the arguments `values` of `function` to their common type.
pub(crate) fn unify(
    function: &str,
    values: Vec<Expr>,
    widening: Widening,
    schema: &DFSchema,
    config: &PlanConfig,
) -> PlanResult<Unified> {
    let fields = values
        .iter()
        .map(|value| Ok(value.to_field(schema)?.1))
        .collect::<Result<Vec<_>>>()?;
    let field = common_type(widening, &config.session_timezone_label(), config)
        .of(fields.iter().map(AsRef::as_ref))
        .ok_or_else(|| {
            let types = fields.iter().map(|field| spark_sql_type(field));
            PlanError::analysis(format!(
                "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] the arguments of {function} must have the \
                 same type, but they have the types {}",
                types.collect::<Vec<_>>().join(", ")
            ))
        })?;
    let values = values
        .into_iter()
        .zip(&fields)
        .map(|(value, from)| cast_implicitly(value, from, &field, schema, config))
        .collect::<Result<_>>()?;
    Ok(Unified { values, field })
}

/// `value` with the units of intervals that `field`, its type, tells: a function does not keep those
/// of its arguments.
pub(crate) fn with_units_of(value: Expr, field: Field) -> Expr {
    if has_interval_units(&field) {
        Expr::Cast(Cast::new_from_field(Box::new(value), Arc::new(field)))
    } else {
        value
    }
}

/// `value`, that of a key of a map with these `entries`, with the units of intervals of the map's
/// values.
pub(crate) fn with_units_of_value(value: Expr, entries: &Field) -> Expr {
    match entries.data_type() {
        DataType::Struct(fields) if fields.len() == 2 => {
            with_units_of(value, fields[1].as_ref().clone().with_nullable(true))
        }
        _ => value,
    }
}

fn has_interval_units(field: &Field) -> bool {
    field.metadata().contains_key(SPARK_INTERVAL_METADATA_KEY)
        || match field.data_type() {
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _)
            | DataType::Map(field, _) => has_interval_units(field),
            DataType::Struct(fields) => fields.iter().any(|field| has_interval_units(field)),
            _ => false,
        }
}

/// Whether Spark writes a value of this type, which is not nested, otherwise than Arrow.
fn text_differs(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Float32 | DataType::Float64) || data_type.is_temporal()
}

/// `data_type` with `timezone` as the label of each TIMESTAMP in it.
pub(super) fn in_zone(data_type: &DataType, timezone: &Arc<str>) -> DataType {
    let field = |field: &FieldRef| Arc::new(with_type(field, in_zone(field.data_type(), timezone)));
    match data_type {
        DataType::Timestamp(unit, Some(_)) => {
            DataType::Timestamp(*unit, Some(Arc::clone(timezone)))
        }
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(field).collect()),
        DataType::List(element) => DataType::List(field(element)),
        DataType::LargeList(element) => DataType::LargeList(field(element)),
        DataType::FixedSizeList(element, size) => DataType::FixedSizeList(field(element), *size),
        DataType::Map(entries, sorted) => DataType::Map(field(entries), *sorted),
        other => other.clone(),
    }
}

fn with_type(field: &FieldRef, data_type: DataType) -> Field {
    field.as_ref().clone().with_data_type(data_type)
}

pub(crate) fn is_ordering(operator: Operator) -> bool {
    matches!(
        operator,
        Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
    )
}
