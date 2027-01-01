//! Infers the type of XML as Spark's `XmlInferSchema`.
//! <https://github.com/apache/spark/blob/v4.1.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/xml/XmlInferSchema.scala>

use datafusion_common::{Result, exec_err};
use quick_xml::events::BytesStart;

use crate::scalar::text_format::{
    MAX_DECIMAL_PRECISION, ReadMode, TextFormats, TextOptions, decimal_digits, is_java_blank,
    java_double,
};
use crate::scalar::xml::xml_reader::{Document, Read, Stop, Token, XmlFormat, is_blank};
use crate::schema_inference::{InferredType, merge_decimals};

/// The options that say which type a value has.
pub(super) struct InferOptions {
    infer: bool,
    trim: bool,
    prefers_decimal: bool,
    formats: TextFormats,
}

impl InferOptions {
    pub(super) fn try_new(options: &TextOptions, session_timezone: &str) -> Result<Self> {
        Ok(Self {
            infer: options.flag("inferSchema", true)?,
            trim: options.flag("ignoreSurroundingSpaces", true)?,
            prefers_decimal: options.flag("prefersDecimal", false)?,
            formats: formats(options, session_timezone)?,
        })
    }

    fn infer(&self, text: &str) -> InferredType {
        if !self.infer {
            return InferredType::String;
        }
        let text = match self.trim {
            true => text.trim_matches(is_java_blank),
            false => text,
        };
        if text.is_empty() {
            return InferredType::Null;
        }
        // The other texts that Java reads as a number are not meant as one.
        let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
        let starts = unsigned.starts_with(|c: char| c.is_ascii_digit() || c == '.');
        if starts && !unsigned.ends_with(['d', 'D', 'f', 'F']) {
            if unsigned.bytes().all(|byte| byte.is_ascii_digit()) && unsigned.parse::<i64>().is_ok()
            {
                return InferredType::Long;
            }
            if self.prefers_decimal
                && let Some((precision, scale)) = decimal_digits(&text.replace(',', ""))
                && (0..=MAX_DECIMAL_PRECISION).contains(&scale)
                && precision <= MAX_DECIMAL_PRECISION
            {
                return InferredType::Decimal(precision.max(scale) as u8, scale as u8);
            }
            if java_double(unsigned).is_some() {
                return InferredType::Double;
            }
        }
        if text.eq_ignore_ascii_case("true") || text.eq_ignore_ascii_case("false") {
            return InferredType::Boolean;
        }
        if self.formats.date(text).is_some() {
            return InferredType::Date;
        }
        match self.formats.is_timestamp(text) {
            true => InferredType::Timestamp,
            false => InferredType::String,
        }
    }
}

/// How values are written. Dates are read strictly, as most texts that start with one are
/// timestamps, unless `preferDate` is off.
pub(super) fn formats(options: &TextOptions, session_timezone: &str) -> Result<TextFormats> {
    let formats = TextFormats::try_new(options, session_timezone)?;
    Ok(match options.flag("preferDate", true)? {
        true => formats.or_date_format("yyyy-MM-dd"),
        false => formats,
    })
}

/// Reads the types of the elements of a document.
pub(super) struct Inference<'f> {
    pub(super) format: &'f XmlFormat,
    pub(super) options: &'f InferOptions,
}

/// The fields of an element, of which those with the same name are values of one array.
#[derive(Default)]
struct Fields(Vec<(String, InferredType)>);

impl Fields {
    fn add(&mut self, name: &str, t: InferredType, value_tag: &str) {
        match field_named(&mut self.0, name) {
            Some(field) => {
                let merged = merge(std::mem::replace(field, InferredType::Null), t, value_tag);
                *field = match merged {
                    array @ InferredType::Array(_) => array,
                    value => InferredType::Array(Box::new(value)),
                };
            }
            None => self.0.push((name.to_string(), t)),
        }
    }

    fn finish(mut self) -> InferredType {
        self.0.sort_by(|(a, _), (b, _)| a.cmp(b));
        InferredType::Struct(self.0)
    }
}

/// As Spark does without `spark.sql.caseSensitive`.
fn is_same_name(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b) || (!a.is_ascii() && a.to_lowercase() == b.to_lowercase())
}

fn field_named<'a>(
    fields: &'a mut [(String, InferredType)],
    name: &str,
) -> Option<&'a mut InferredType> {
    let mut fields = fields.iter_mut();
    fields.find_map(|(field, t)| is_same_name(field, name).then_some(t))
}

impl Inference<'_> {
    /// The type of a row, which is the element that `tag` starts.
    pub(super) fn infer_row(
        &self,
        document: &mut Document,
        tag: &BytesStart<'_>,
    ) -> Read<InferredType> {
        let mut fields = Fields::default();
        self.add_attributes(&mut fields, tag)?;
        self.infer_fields(document, fields)
    }

    fn add_attributes(&self, fields: &mut Fields, tag: &BytesStart<'_>) -> Read<()> {
        let prefix = &self.format.attribute_prefix;
        self.format.attributes(tag, |name, value| {
            let t = match self.format.is_null(value) {
                true => InferredType::Null,
                false => self.options.infer(value),
            };
            fields.0.push((format!("{prefix}{name}"), t));
            Ok(())
        })
    }

    /// Reads to the end of an element whose attributes are in `fields`.
    fn infer_fields(&self, document: &mut Document, mut fields: Fields) -> Read<InferredType> {
        let value_tag = &self.format.value_tag;
        loop {
            match document.next()? {
                Token::Start(tag) => {
                    let name = self.format.name(tag.name())?;
                    fields.add(name, self.infer_element(document, &tag)?, value_tag);
                }
                Token::Text(text) if is_blank(&text) => {}
                Token::Text(text) => {
                    fields.add(value_tag, self.options.infer(&text), value_tag);
                }
                Token::End => return Ok(fields.finish()),
            }
        }
    }

    /// The type of an element in a row: that of its text if it has nothing else.
    fn infer_element(&self, document: &mut Document, tag: &BytesStart<'_>) -> Read<InferredType> {
        let mut attributes = Fields::default();
        self.add_attributes(&mut attributes, tag)?;
        let attributes = attributes.0;
        let value_tag = &self.format.value_tag;
        let InferredType::Struct(mut fields) = self.infer_fields(document, Fields::default())?
        else {
            return Ok(InferredType::Null);
        };
        if attributes.is_empty() {
            return Ok(match fields.as_mut_slice() {
                [] => InferredType::Null,
                [(name, value)]
                    if is_same_name(name, value_tag)
                        && !matches!(value, InferredType::Struct(_) | InferredType::Array(_)) =>
                {
                    std::mem::replace(value, InferredType::Null)
                }
                _ => InferredType::Struct(fields),
            });
        }
        // A text that is blank tells no type, so that there is no field for it.
        fields.retain(|(name, t)| !(is_same_name(name, value_tag) && *t == InferredType::Null));
        fields.extend(attributes);
        Ok(Fields(fields).finish())
    }
}

/// The most specific type that both types can be read as, as Spark's `compatibleType`.
pub(super) fn merge(left: InferredType, right: InferredType, value_tag: &str) -> InferredType {
    use InferredType::*;
    match (left, right) {
        (Null, other) | (other, Null) => other,
        (left, right) if left == right => left,
        (Long, Double) | (Double, Long) | (Double, Decimal(_, _)) | (Decimal(_, _), Double) => {
            Double
        }
        // A long is at most `DECIMAL(20, 0)` when promoted to a decimal.
        (Long, Decimal(p, s)) | (Decimal(p, s), Long) => merge_decimals(p, s, 20, 0),
        (Decimal(p1, s1), Decimal(p2, s2)) => merge_decimals(p1, s1, p2, s2),
        (Date, Timestamp) | (Timestamp, Date) => Timestamp,
        (Struct(mut fields), Struct(others)) => {
            for (name, other) in others {
                match field_named(&mut fields, &name) {
                    Some(field) => {
                        *field = merge(std::mem::replace(field, Null), other, value_tag);
                    }
                    None => fields.push((name, other)),
                }
            }
            fields.sort_by(|(a, _), (b, _)| a.cmp(b));
            Struct(fields)
        }
        (Array(left), Array(right)) => Array(Box::new(merge(*left, *right, value_tag))),
        (Array(element), other) => Array(Box::new(merge(*element, other, value_tag))),
        (other, Array(element)) => Array(Box::new(merge(other, *element, value_tag))),
        // An element with attributes has its text in a field.
        (Struct(mut fields), other) | (other, Struct(mut fields)) => {
            match fields.iter_mut().find(|(name, _)| name == value_tag) {
                Some((_, value)) => {
                    *value = merge(std::mem::replace(value, Null), other, value_tag);
                    Struct(fields)
                }
                None => String,
            }
        }
        _ => String,
    }
}

/// The type of a row that is not XML: its text is read into a column for such.
pub(super) fn malformed_row(mode: &ReadMode, document: &str) -> Result<Option<InferredType>> {
    if mode.fail_fast {
        return exec_err!(
            "[MALFORMED_RECORD_IN_PARSING] Malformed records are detected in schema inference: {document}. Parse Mode: FAILFAST."
        );
    }
    Ok((!mode.drop)
        .then(|| InferredType::Struct(vec![(mode.corrupt_record.clone(), InferredType::String)])))
}

/// Calls `add` with the type of each row of a document: of each element `row_tag`, or without one
/// of the root element.
pub(super) fn infer_rows(
    inference: &Inference,
    document: &str,
    row_tag: Option<&str>,
    mut add: impl FnMut(InferredType),
    mode: &ReadMode,
) -> Result<()> {
    let mut xml = Document::new(document);
    let mut next = || match row_tag {
        Some(row_tag) => match xml.next_row(row_tag, inference.format)? {
            Some(tag) => inference.infer_row(&mut xml, &tag).map(Some),
            None => Ok(None),
        },
        None => loop {
            match xml.next()? {
                Token::Start(tag) => {
                    inference.format.name(tag.name())?;
                    return inference.infer_row(&mut xml, &tag).map(Some);
                }
                Token::Text(text) if is_blank(&text) => {}
                Token::Text(_) | Token::End => return Err(Stop::Malformed),
            }
        },
    };
    loop {
        match next() {
            Ok(Some(row)) => add(row),
            Ok(None) => return Ok(()),
            Err(_) => {
                if let Some(row) = malformed_row(mode, document)? {
                    add(row);
                }
                return Ok(());
            }
        }
        if row_tag.is_none() {
            return Ok(());
        }
    }
}
