//! The types that Spark's functions take, and those that it casts other arguments to.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use arrow::datatypes::{DataType, Field, IntervalUnit, TimeUnit};
use lakeserve_common_datafusion::variant::is_variant_storage_field;
use lakeserve_function::scalar::math::spark_decimal_divide::spark_integral_decimal_type;

/// What Spark 4.1.1 answered for each of its functions, argument and type. A line has the name and
/// the [`Parameter`] of every argument, separated by tabs, with `-` for one that is not known or
/// that the function checks itself. A name with a number, such as `ceil/2`, is the function with
/// that many arguments.
const TYPES: &str = include_str!("../../data/function_argument_types.tsv");

static BY_NAME: LazyLock<HashMap<&'static str, Vec<Option<Parameter>>>> = LazyLock::new(|| {
    TYPES
        .lines()
        .filter_map(|line| {
            let (name, parameters) = line.split_once('\t')?;
            Some((name, parameters.split('\t').map(Parameter::parse).collect()))
        })
        .collect()
});

/// Which arguments Spark casts to the types of a parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Casts {
    None,
    /// Only strings, written `'INT`.
    Strings,
    /// All that it casts implicitly, written `~INT`.
    Implicit,
}

/// The types that a function takes for an argument, as its errors name them, such as
/// `~STRING|BINARY`.
#[derive(Debug)]
pub(crate) struct Parameter {
    casts: Casts,
    types: Vec<&'static str>,
}

/// What becomes of an argument.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Argument {
    Taken,
    CastTo(DataType),
    Refused,
}

/// The parameter at `index` of the built-in function of the lowercase `name` with `count`
/// arguments, if its types are known.
pub(crate) fn function_parameter(
    name: &str,
    index: usize,
    count: usize,
) -> Option<&'static Parameter> {
    let parameters = BY_NAME
        .get(format!("{name}/{count}").as_str())
        .or_else(|| BY_NAME.get(name))?;
    parameters.get(index)?.as_ref()
}

impl Parameter {
    fn parse(text: &'static str) -> Option<Self> {
        if text == "-" {
            return None;
        }
        let (casts, types) = if let Some(types) = text.strip_prefix('~') {
            (Casts::Implicit, types)
        } else if let Some(types) = text.strip_prefix('\'') {
            (Casts::Strings, types)
        } else {
            (Casts::None, text)
        };
        let types = types.split('|').collect();
        Some(Self { casts, types })
    }

    /// What becomes of an argument of the type `from`.
    pub(crate) fn argument(&self, from: &Field, session_timezone: &Arc<str>) -> Argument {
        if is_variant_storage_field(from) {
            return if self.types.contains(&"VARIANT") {
                Argument::Taken
            } else if self.casts == Casts::Implicit && self.types.contains(&"STRING") {
                Argument::CastTo(DataType::Utf8)
            } else {
                Argument::Refused
            };
        }
        let from = match from.data_type() {
            DataType::Dictionary(_, value) => value.as_ref(),
            from => from,
        };
        if from.is_null() {
            // Spark gives a NULL the type of the parameter.
            return match self
                .types
                .first()
                .map(|name| default_type(name, session_timezone))
            {
                Some(Some(to)) => Argument::CastTo(to),
                _ => Argument::Taken,
            };
        }
        // The functions themselves know whether they take a TIME, which the table does not say.
        let is_time = matches!(from, DataType::Time32(_) | DataType::Time64(_));
        if is_time || self.types.iter().any(|name| has_type(name, from)) {
            return Argument::Taken;
        }
        let may_cast = match self.casts {
            Casts::None => false,
            Casts::Strings => from.is_string(),
            Casts::Implicit => true,
        };
        if !may_cast {
            return Argument::Refused;
        }
        // Spark adds up the seconds since 1970.
        if self.adds_up() && has_type("TIMESTAMP", from) {
            return Argument::CastTo(DataType::Float64);
        }
        // An integer stays one if the function takes both integers and other numbers.
        if from.is_integer() && self.types.contains(&"BIGINT") && !self.types.contains(&"INT") {
            return Argument::CastTo(DataType::Int64);
        }
        for name in &self.types {
            if *name == "BINARY" && from.is_string() {
                // The functions read the bytes of a string without a cast.
                return Argument::Taken;
            }
            if casts_implicitly(from, name) {
                let to = match *name {
                    "DECIMAL" => decimal_type(from),
                    name => default_type(name, session_timezone),
                };
                if let Some(to) = to {
                    return Argument::CastTo(to);
                }
            }
        }
        Argument::Refused
    }

    /// Whether the function takes an argument of the type `from`, which may be cast.
    pub(crate) fn takes(&self, from: &Field) -> bool {
        self.argument(from, &Arc::from("UTC")) != Argument::Refused
    }

    pub(crate) fn takes_array(&self) -> bool {
        self.types.iter().any(|name| name.starts_with("ARRAY"))
    }

    /// Whether the function is a sum or an average.
    fn adds_up(&self) -> bool {
        self.types.contains(&"ANSI INTERVAL")
    }

    /// The types as Spark's errors list them.
    pub(crate) fn required_type(&self) -> String {
        let types = self.types.iter().map(|name| format!("\"{name}\""));
        let types = types.collect::<Vec<_>>().join(" or ");
        // The functions that add up values write theirs without parentheses.
        if self.types.len() == 1 || self.adds_up() {
            types
        } else {
            format!("({types})")
        }
    }
}

const TIMESTAMPS: &str = "(TIMESTAMP OR TIMESTAMP WITHOUT TIME ZONE)";

/// Whether `data_type` is one that errors call `name`.
fn has_type(name: &str, data_type: &DataType) -> bool {
    use DataType::*;
    match name {
        "STRING" => data_type.is_string(),
        "BINARY" => matches!(
            data_type,
            Binary | LargeBinary | BinaryView | FixedSizeBinary(_)
        ),
        "BOOLEAN" => matches!(data_type, Boolean),
        "TINYINT" => matches!(data_type, Int8),
        "SMALLINT" => matches!(data_type, Int16 | UInt8),
        "INT" => matches!(data_type, Int32 | UInt16),
        "BIGINT" => matches!(data_type, Int64 | UInt32),
        "FLOAT" => matches!(data_type, Float32 | Float16),
        "DOUBLE" => matches!(data_type, Float64),
        "DECIMAL" => data_type.is_decimal(),
        "NUMERIC" => data_type.is_numeric(),
        "INTEGRAL" => data_type.is_integer(),
        "DATE" => matches!(data_type, Date32 | Date64),
        "TIMESTAMP" => matches!(data_type, Timestamp(_, Some(_))),
        "TIMESTAMP_NTZ" => matches!(data_type, Timestamp(_, None)),
        TIMESTAMPS => matches!(data_type, Timestamp(_, _)),
        "INTERVAL DAY TO SECOND" => {
            matches!(data_type, Duration(_) | Interval(IntervalUnit::DayTime))
        }
        "INTERVAL YEAR TO MONTH" => matches!(data_type, Interval(IntervalUnit::YearMonth)),
        "ANSI INTERVAL" => {
            has_type("INTERVAL DAY TO SECOND", data_type)
                || has_type("INTERVAL YEAR TO MONTH", data_type)
        }
        "INTERVAL" => matches!(data_type, Interval(IntervalUnit::MonthDayNano)),
        "VOID" => data_type.is_null(),
        _ if name.starts_with("ARRAY") => is_array(data_type),
        _ if name.starts_with("MAP") => matches!(data_type, Map(_, _)),
        _ if name.starts_with("STRUCT") => matches!(data_type, Struct(_)),
        _ => false,
    }
}

fn is_array(data_type: &DataType) -> bool {
    use DataType::*;
    matches!(
        data_type,
        List(_) | LargeList(_) | FixedSizeList(_, _) | ListView(_) | LargeListView(_)
    )
}

/// Whether Spark casts values of the type `from` implicitly to one that errors call `name`.
fn casts_implicitly(from: &DataType, name: &str) -> bool {
    match name {
        "STRING" => !(is_array(from) || matches!(from, DataType::Map(_, _) | DataType::Struct(_))),
        "TINYINT" | "SMALLINT" | "INT" | "BIGINT" | "FLOAT" | "DOUBLE" | "DECIMAL" => {
            from.is_numeric() || from.is_string()
        }
        "NUMERIC" | "BOOLEAN" | "BINARY" => from.is_string(),
        "DATE" | "TIMESTAMP" | "TIMESTAMP_NTZ" | TIMESTAMPS => {
            from.is_string() || has_type("DATE", from) || has_type(TIMESTAMPS, from)
        }
        _ => false,
    }
}

/// The DECIMAL that Spark casts numbers of the type `from` to.
fn decimal_type(from: &DataType) -> Option<DataType> {
    let (precision, scale) = match from {
        DataType::Float16 | DataType::Float32 => (14, 7),
        DataType::Float64 => (30, 15),
        from => spark_integral_decimal_type(from).unwrap_or((38, 18)),
    };
    Some(DataType::Decimal128(precision, scale))
}

/// The type that Spark casts to where a function takes what errors call `name`.
fn default_type(name: &str, session_timezone: &Arc<str>) -> Option<DataType> {
    Some(match name {
        "STRING" => DataType::Utf8,
        "BINARY" => DataType::Binary,
        "BOOLEAN" => DataType::Boolean,
        "TINYINT" => DataType::Int8,
        "SMALLINT" => DataType::Int16,
        "INT" | "INTEGRAL" => DataType::Int32,
        "BIGINT" => DataType::Int64,
        "FLOAT" => DataType::Float32,
        "DOUBLE" | "NUMERIC" => DataType::Float64,
        "DECIMAL" => DataType::Decimal128(38, 18),
        "DATE" => DataType::Date32,
        "TIMESTAMP" | TIMESTAMPS => {
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(session_timezone)))
        }
        "TIMESTAMP_NTZ" => DataType::Timestamp(TimeUnit::Microsecond, None),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argument(name: &str, index: usize, count: usize, from: DataType) -> Argument {
        let utc = Arc::from("UTC");
        function_parameter(name, index, count).map_or(Argument::Taken, |parameter| {
            parameter.argument(&Field::new("value", from, true), &utc)
        })
    }

    #[test]
    fn every_line_has_known_types() {
        assert_eq!(BY_NAME.len(), TYPES.lines().count());
        let utc = Arc::from("UTC");
        for (function, parameters) in BY_NAME.iter() {
            assert!(!parameters.is_empty(), "{function}");
            for name in parameters.iter().flatten().flat_map(|x| &x.types) {
                let is_known = default_type(name, &utc).is_some()
                    || ["ANSI INTERVAL", "VARIANT", "VOID"].contains(name)
                    || ["ARRAY", "INTERVAL", "MAP", "STRUCT"]
                        .iter()
                        .any(|family| name.starts_with(family));
                assert!(is_known, "{function}: {name}");
            }
        }
    }

    #[test]
    fn arguments_get_the_types_of_functions() {
        use Argument::*;
        let list = DataType::new_list(DataType::Int32, true);
        for (name, index, count, from, expected) in [
            ("upper", 0, 1, DataType::Utf8View, Taken),
            ("upper", 0, 1, DataType::Int32, CastTo(DataType::Utf8)),
            ("upper", 0, 1, DataType::Null, CastTo(DataType::Utf8)),
            ("upper", 0, 1, list.clone(), Refused),
            ("parse_json", 0, 1, DataType::Int32, Refused),
            ("sqrt", 0, 1, DataType::Int8, CastTo(DataType::Float64)),
            ("sqrt", 0, 1, DataType::Boolean, Refused),
            ("ceil", 0, 1, DataType::Int32, CastTo(DataType::Int64)),
            ("ceil", 0, 1, DataType::Utf8, CastTo(DataType::Float64)),
            (
                "ceil",
                0,
                2,
                DataType::Utf8,
                CastTo(DataType::Decimal128(38, 18)),
            ),
            (
                "floor",
                0,
                2,
                DataType::Float64,
                CastTo(DataType::Decimal128(30, 15)),
            ),
            ("date_add", 1, 2, DataType::Utf8, CastTo(DataType::Int32)),
            ("date_add", 1, 2, DataType::Int64, Refused),
            ("decode", 0, 3, DataType::Int32, Taken),
            (
                "sum",
                0,
                1,
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                CastTo(DataType::Float64),
            ),
            ("md5", 0, 1, DataType::Utf8, Taken),
            ("size", 0, 1, list, Taken),
            ("not_a_function_of_spark", 0, 1, DataType::Int8, Taken),
        ] {
            let actual = argument(name, index, count, from.clone());
            assert_eq!(actual, expected, "{name} {index} {from}");
        }
    }

    #[test]
    fn errors_name_the_types_of_spark() {
        for (name, expected) in [
            ("upper", "\"STRING\""),
            ("size", "(\"ARRAY\" or \"MAP\")"),
            ("sum", "\"NUMERIC\" or \"ANSI INTERVAL\""),
        ] {
            let required = function_parameter(name, 0, 1).map(Parameter::required_type);
            assert_eq!(required.as_deref(), Some(expected));
        }
    }
}
