//! Infers the type of JSON as Spark's `JsonInferSchema`.
//! <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/json/JsonInferSchema.scala>

use datafusion_common::{DataFusionError, Result, plan_datafusion_err};

use crate::scalar::json::json_reader::{Malformed, Scanner, Token, is_blank, malformed};
use crate::scalar::text_format::{
    MAX_DECIMAL_PRECISION, ReadMode, TextFormats, TextOptions, decimal_digits,
};
use crate::schema_inference::{InferredType, TypeMerger};

/// The options that say which type a value has.
pub(super) struct InferOptions {
    primitives_as_string: bool,
    prefers_decimal: bool,
    infer_timestamp: bool,
    formats: TextFormats,
    drop_field_if_all_null: bool,
}

/// Why a value has no type.
pub(super) enum InferError {
    Malformed,
    NegativeScale(i64),
}

impl From<Malformed> for InferError {
    fn from(_: Malformed) -> Self {
        Self::Malformed
    }
}

impl InferError {
    fn negative_scale(scale: i64) -> DataFusionError {
        plan_datafusion_err!(
            "[NEGATIVE_SCALE_DISALLOWED] Negative scale is not allowed: '{scale}'. Set the config \
             \"spark.sql.legacy.allowNegativeScaleOfDecimal\" to \"true\" to allow it. SQLSTATE: 0A000"
        )
    }

    /// The error of a function whose argument is `json`.
    pub(super) fn of_function(self, json: &Scanner, function: &str) -> DataFusionError {
        match self {
            Self::Malformed => json.error(function),
            Self::NegativeScale(scale) => Self::negative_scale(scale),
        }
    }
}

impl InferOptions {
    pub(super) fn try_new(options: &TextOptions, session_timezone: &str) -> Result<Self> {
        Ok(Self {
            primitives_as_string: options.flag("primitivesAsString", false)?,
            prefers_decimal: options.flag("prefersDecimal", false)?,
            infer_timestamp: options.flag("inferTimestamp", false)?,
            formats: TextFormats::try_new(options, session_timezone)?,
            drop_field_if_all_null: options.flag("dropFieldIfAllNull", false)?,
        })
    }

    /// The type of the value that starts with `token`, which is read to its end.
    pub(super) fn infer<'a>(
        &self,
        json: &mut Scanner<'a>,
        token: Token<'a>,
    ) -> std::result::Result<InferredType, InferError> {
        let mut first = true;
        Ok(match token {
            Token::Null => InferredType::Null,
            Token::Object => {
                let mut fields = vec![];
                while let Some(name) = json.key(first)? {
                    first = false;
                    let value = json.value()?;
                    fields.push((name.with(str::to_string), self.infer(json, value)?));
                }
                // Spark sorts the fields by name and keeps those with the same name.
                fields.sort_by(|(a, _), (b, _)| a.cmp(b));
                InferredType::Struct(fields)
            }
            Token::Array => {
                let mut element = InferredType::Null;
                while let Some(value) = json.element(first)? {
                    first = false;
                    element = merge_types(element, self.infer(json, value)?);
                }
                InferredType::Array(Box::new(element))
            }
            Token::String(text) => text.with(|text| self.infer_string(text)),
            _ if self.primitives_as_string => InferredType::String,
            Token::Boolean(_) => InferredType::Boolean,
            Token::NonFinite(_) => InferredType::Double,
            Token::Integer(text) => infer_integer(text),
            Token::Float(text) => match decimal_digits(text) {
                Some((_, scale)) if self.prefers_decimal && scale < 0 => {
                    return Err(InferError::NegativeScale(scale));
                }
                Some((precision, scale))
                    if self.prefers_decimal && precision.max(scale) <= MAX_DECIMAL_PRECISION =>
                {
                    InferredType::Decimal(precision.max(scale) as u8, scale as u8)
                }
                _ => InferredType::Double,
            },
        })
    }

    /// An empty string tells no type, as writers of JSON use it for a missing value.
    fn infer_string(&self, text: &str) -> InferredType {
        if text.is_empty() {
            return InferredType::Null;
        }
        if self.prefers_decimal
            // As Java reads a decimal of the locale en-US.
            && let Some((precision, scale)) = decimal_digits(&text.replace(',', ""))
            && (0..=precision).contains(&scale)
            && precision <= MAX_DECIMAL_PRECISION
        {
            return InferredType::Decimal(precision as u8, scale as u8);
        }
        match self.infer_timestamp && self.formats.is_timestamp(text) {
            true => InferredType::Timestamp,
            false => InferredType::String,
        }
    }

    /// Writes the type as a Spark DDL string, or returns `None` for a type that Spark drops: a
    /// struct without fields and an array of them, and with an option one that only has NULLs.
    pub(super) fn ddl(&self, t: &InferredType) -> Option<String> {
        Some(match t {
            InferredType::Null if self.drop_field_if_all_null => return None,
            InferredType::Null | InferredType::String => "STRING".to_string(),
            InferredType::Boolean => "BOOLEAN".to_string(),
            InferredType::Long => "BIGINT".to_string(),
            InferredType::Float => "FLOAT".to_string(),
            InferredType::Decimal(p, s) => format!("DECIMAL({p},{s})"),
            InferredType::Double => "DOUBLE".to_string(),
            InferredType::Binary => "BINARY".to_string(),
            InferredType::Date => "DATE".to_string(),
            InferredType::Timestamp => "TIMESTAMP".to_string(),
            InferredType::TimestampNtz => "TIMESTAMP_NTZ".to_string(),
            InferredType::Array(element) => format!("ARRAY<{}>", self.ddl(element)?),
            InferredType::Struct(fields) => {
                let fields = fields.iter().filter(|(name, _)| !name.is_empty());
                let fields: Vec<_> = fields
                    .filter_map(|(name, t)| {
                        Some(format!("{}: {}", quote_if_needed(name), self.ddl(t)?))
                    })
                    .collect();
                if fields.is_empty() {
                    return None;
                }
                format!("STRUCT<{}>", fields.join(", "))
            }
            InferredType::Variant => "VARIANT".to_string(),
        })
    }
}

/// The type of the rows of files, text by text.
pub(super) struct RowInference {
    /// Always a struct.
    row: InferredType,
}

impl RowInference {
    pub(super) fn new() -> Self {
        Self {
            row: InferredType::Struct(vec![]),
        }
    }

    pub(super) fn add(
        &mut self,
        json: &mut Scanner,
        text: &str,
        options: &InferOptions,
        mode: &ReadMode,
    ) -> Result<()> {
        if is_blank(text) {
            return Ok(());
        }
        let inferred = json.value().map_err(InferError::from);
        let mut inferred = match inferred.and_then(|token| options.infer(json, token)) {
            Ok(inferred) => inferred,
            Err(InferError::Malformed) => InferredType::String,
            Err(InferError::NegativeScale(scale)) => return Err(InferError::negative_scale(scale)),
        };
        while let InferredType::Array(element) = inferred {
            inferred = *element;
        }
        let rows = match inferred {
            InferredType::Null => return Ok(()),
            rows @ InferredType::Struct(_) => rows,
            _ if mode.fail_fast => return Err(malformed(text)),
            _ if mode.drop => return Ok(()),
            // Not a row, so its text is read into a column for such.
            _ => InferredType::Struct(vec![(mode.corrupt_record.clone(), InferredType::String)]),
        };
        self.merge(Self { row: rows });
        Ok(())
    }

    /// Takes in the types of other rows.
    pub(super) fn merge(&mut self, other: Self) {
        let row = std::mem::replace(&mut self.row, InferredType::Null);
        self.row = merge_types(row, other.row);
    }

    /// The type as a DDL string, or `None` if there are no fields.
    pub(super) fn ddl(&self, options: &InferOptions) -> Option<String> {
        options.ddl(&self.row)
    }
}

fn infer_integer(text: &str) -> InferredType {
    if text.parse::<i64>().is_ok() {
        return InferredType::Long;
    }
    match decimal_digits(text) {
        Some((precision, 0)) if precision <= MAX_DECIMAL_PRECISION => {
            InferredType::Decimal(precision as u8, 0)
        }
        _ => InferredType::Double,
    }
}

/// Returns the most specific type that both types can be promoted to,
/// mirroring Spark's `JsonInferSchema.compatibleType`.
pub(super) fn merge_types(left: InferredType, right: InferredType) -> InferredType {
    left.merge_with(right, &JsonTypeMerger)
}

struct JsonTypeMerger;

impl TypeMerger for JsonTypeMerger {
    fn merge_atomic(&self, left: InferredType, right: InferredType) -> InferredType {
        use InferredType::*;
        match (left, right) {
            (Long, Double) | (Double, Long) => Double,
            // A long is at most `DECIMAL(20, 0)` when promoted to a decimal.
            (Long, Decimal(p, s)) | (Decimal(p, s), Long) => merge_decimals(p.max(20), s, 20, 0),
            (Double, Decimal(_, _)) | (Decimal(_, _), Double) => Double,
            (Decimal(p1, s1), Decimal(p2, s2)) => merge_decimals(p1, s1, p2, s2),
            _ => String,
        }
    }
}

/// Merges two decimal types by keeping enough integer digits and scale to
/// hold both, falling back to `DOUBLE` when the maximum precision is
/// exceeded, mirroring Spark's `JsonInferSchema.compatibleType`.
fn merge_decimals(p1: u8, s1: u8, p2: u8, s2: u8) -> InferredType {
    let integer_digits = (p1 - s1).max(p2 - s2);
    let scale = s1.max(s2);
    if i64::from(integer_digits + scale) > MAX_DECIMAL_PRECISION {
        InferredType::Double
    } else {
        InferredType::Decimal(integer_digits + scale, scale)
    }
}

/// Quotes a field name with backticks unless it is a valid identifier,
/// mirroring Spark's `quoteIfNeeded`.
fn quote_if_needed(name: &str) -> String {
    let mut chars = name.chars();
    let valid = match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {
            chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        }
        _ => false,
    };
    if valid {
        name.to_string()
    } else {
        format!("`{}`", name.replace('`', "``"))
    }
}
