use crate::scalar::text_format::MAX_DECIMAL_PRECISION;

/// A recursively inferred schema before it is rendered as a Spark type string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InferredType {
    Null,
    Boolean,
    Long,
    Float,
    Decimal(u8, u8),
    Double,
    String,
    Binary,
    Date,
    Timestamp,
    TimestampNtz,
    Array(Box<InferredType>),
    Struct(Vec<(String, InferredType)>),
    Variant,
}

/// Defines how format-specific incompatible scalar types are merged.
pub(crate) trait TypeMerger {
    fn merge_atomic(&self, left: InferredType, right: InferredType) -> InferredType;
}

impl InferredType {
    /// Recursively merges two inferred types while delegating format-specific
    /// scalar coercion and incompatible-type handling to the merger.
    pub(crate) fn merge_with(self, other: InferredType, merger: &impl TypeMerger) -> InferredType {
        match (self, other) {
            (InferredType::Null, other) | (other, InferredType::Null) => other,
            (left, right) if left == right => left,
            (InferredType::Array(left), InferredType::Array(right)) => {
                InferredType::Array(Box::new(left.merge_with(*right, merger)))
            }
            (InferredType::Struct(left), InferredType::Struct(right)) => {
                InferredType::Struct(merge_fields(left, right, merger))
            }
            (left, right) => merger.merge_atomic(left, right),
        }
    }

    /// Writes the type as a Spark DDL string, or returns `None` for a type that Spark drops: a
    /// struct without fields and an array of them, and with `drop_nulls` one that only has NULLs.
    pub(crate) fn ddl(&self, drop_nulls: bool) -> Option<String> {
        Some(match self {
            InferredType::Null if drop_nulls => return None,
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
            InferredType::Array(element) => format!("ARRAY<{}>", element.ddl(drop_nulls)?),
            InferredType::Struct(fields) => {
                let fields = fields.iter().filter(|(name, _)| !name.is_empty());
                let fields: Vec<_> = fields
                    .filter_map(|(name, t)| {
                        Some(format!("{}: {}", quote_if_needed(name), t.ddl(drop_nulls)?))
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

    pub(crate) fn estimated_size(&self) -> usize {
        match self {
            InferredType::Array(element) => {
                std::mem::size_of::<InferredType>() + element.estimated_size()
            }
            InferredType::Struct(fields) => fields
                .iter()
                .map(|(name, ty)| {
                    name.len() + ty.estimated_size() + std::mem::size_of::<(String, InferredType)>()
                })
                .sum(),
            _ => 0,
        }
    }
}

fn merge_fields(
    left: Vec<(String, InferredType)>,
    right: Vec<(String, InferredType)>,
    merger: &impl TypeMerger,
) -> Vec<(String, InferredType)> {
    let mut fields = left;
    fields.extend(right);
    fields.sort_by(|(left, _), (right, _)| left.cmp(right));

    let mut merged: Vec<(String, InferredType)> = Vec::new();
    for (name, ty) in fields {
        match merged.last_mut() {
            Some((last_name, last_type)) if *last_name == name => {
                let previous = std::mem::replace(last_type, InferredType::Null);
                *last_type = previous.merge_with(ty, merger);
            }
            _ => merged.push((name, ty)),
        }
    }
    merged
}

/// Merges two decimal types by keeping enough integer digits and scale to
/// hold both, falling back to `DOUBLE` when the maximum precision is
/// exceeded, as Spark does for JSON and XML.
pub(crate) fn merge_decimals(p1: u8, s1: u8, p2: u8, s2: u8) -> InferredType {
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
