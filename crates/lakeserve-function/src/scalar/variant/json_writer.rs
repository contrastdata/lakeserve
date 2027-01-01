use std::hash::BuildHasher;
use std::sync::Arc;

use arrow::array::{ArrayRef, BinaryArray, NullBufferBuilder, StructArray};
use arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields};
use datafusion_common::{Result, exec_datafusion_err};
use hashbrown::{DefaultHashBuilder, HashTable};
use jiter::{Jiter, Peek};
use lakeserve_common_datafusion::variant::{VARIANT_VALUE_FIELD_NAME, variant_metadata_field};

/// Deeper values are malformed.
pub(super) const MAX_DEPTH: usize = 127;

/// Rows with more names than this find them by hash.
const FEW_NAMES: usize = 16;

/// The longest string whose length is in the header byte of its value.
const SHORT_STRING: usize = 63;

/// The header bytes of the primitive variant values.
mod header {
    pub const NULL: u8 = 0;
    pub const TRUE: u8 = 1 << 2;
    pub const FALSE: u8 = 2 << 2;
    pub const INT8: u8 = 3 << 2;
    pub const INT16: u8 = 4 << 2;
    pub const INT32: u8 = 5 << 2;
    pub const INT64: u8 = 6 << 2;
    pub const DOUBLE: u8 = 7 << 2;
    pub const DECIMAL4: u8 = 8 << 2;
    pub const DECIMAL8: u8 = 9 << 2;
    pub const DECIMAL16: u8 = 10 << 2;
    pub const STRING: u8 = 16 << 2;
    pub const SHORT_STRING: u8 = 1;
    pub const OBJECT: u8 = 2;
    pub const ARRAY: u8 = 3;
}

/// The fields of the variants that [`VariantWriter`] writes.
pub(super) fn variant_fields() -> Fields {
    Fields::from(vec![
        Field::new(VARIANT_VALUE_FIELD_NAME, DataType::Binary, false),
        variant_metadata_field(DataType::Binary, false),
    ])
}

/// Writes JSON texts as a column of variants, in the bytes that the builders of `parquet-variant`
/// give, without their maps and strings for each object and name.
#[derive(Default)]
pub(crate) struct VariantWriter {
    values: Column,
    metadata: Column,
    valid: Vec<bool>,
    names: Names,
    /// The name and the start of each item of the arrays and objects being written. Array items
    /// have no name.
    items: Vec<(u32, usize)>,
    /// The header of the array or object being finished.
    header: Vec<u8>,
}

impl VariantWriter {
    pub fn len(&self) -> usize {
        self.valid.len()
    }

    /// Drops the values after the first `len`.
    pub fn truncate(&mut self, len: usize) {
        self.values.truncate(len);
        self.metadata.truncate(len);
        self.valid.truncate(len);
    }

    pub fn append_null(&mut self) {
        self.values.end_row();
        self.metadata.end_row();
        self.valid.push(false);
    }

    /// Appends the first JSON value of a text, or returns `None` and appends nothing if it is
    /// malformed. Spark's `parse_json` and `try_parse_json` accept any text after the value that
    /// does not run into it.
    pub fn append_json(&mut self, text: &str) -> Option<()> {
        self.names.clear();
        self.items.clear();
        if self.first_value(text).is_none() {
            self.values.undo_row();
            return None;
        }
        self.names.write(&mut self.metadata.bytes);
        self.values.end_row();
        self.metadata.end_row();
        self.valid.push(true);
        Some(())
    }

    pub fn finish(self) -> Result<StructArray> {
        let mut nulls = NullBufferBuilder::new(self.valid.len());
        nulls.append_slice(&self.valid);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(self.values.finish()?),
            Arc::new(self.metadata.finish()?),
        ];
        Ok(StructArray::try_new(
            variant_fields(),
            columns,
            nulls.finish(),
        )?)
    }

    fn first_value(&mut self, text: &str) -> Option<()> {
        let mut json = Jiter::new(text.as_bytes());
        let peek = json.peek().ok()?;
        if !matches!(peek, Peek::String | Peek::Array | Peek::Object) {
            const BLANKS: [char; 4] = [' ', '\t', '\r', '\n'];
            let token = text.trim_start_matches(BLANKS);
            let ends = if matches!(peek, Peek::Null | Peek::True | Peek::False) {
                let name = if peek == Peek::False { "false" } else { "true" };
                let rest = token.get(name.len()..)?;
                !rest.starts_with(|c: char| c.is_alphanumeric() || matches!(c, '_' | '$'))
            } else {
                valid_json_number(token.split(BLANKS).next()?)
            };
            if !ends {
                return None;
            }
        }
        self.value(&mut json, peek, 0)
    }

    /// Writes the JSON value that starts with `peek` as Spark's `parse_json` reads it, or returns
    /// `None` if it is malformed, which a repeated key in an object is too.
    fn value(&mut self, json: &mut Jiter, peek: Peek, depth: usize) -> Option<()> {
        match peek {
            Peek::Null => {
                json.known_null().ok()?;
                self.values.bytes.push(header::NULL);
            }
            Peek::True | Peek::False => {
                let value = json.known_bool(peek).ok()?;
                self.values
                    .bytes
                    .push(if value { header::TRUE } else { header::FALSE });
            }
            Peek::String => self.string(json.known_str().ok()?)?,
            Peek::Array | Peek::Object if depth == MAX_DEPTH => return None,
            Peek::Array => {
                let (start, first) = (self.values.bytes.len(), self.items.len());
                let mut next = json.known_array().ok()?;
                while let Some(peek) = next {
                    self.items.push((0, self.values.bytes.len() - start));
                    self.value(json, peek, depth + 1)?;
                    next = json.array_step().ok()?;
                }
                self.finish_array(start, first);
            }
            Peek::Object => {
                let (start, first) = (self.values.bytes.len(), self.items.len());
                let mut next = json.known_object().ok()?.map(|key| self.names.id(key));
                while let Some(name) = next {
                    self.items.push((name, self.values.bytes.len() - start));
                    let peek = json.peek().ok()?;
                    self.value(json, peek, depth + 1)?;
                    next = json.next_key().ok()?.map(|key| self.names.id(key));
                }
                self.finish_object(start, first)?;
            }
            _ if peek.is_num() => {
                let literal = std::str::from_utf8(json.known_number_bytes(peek).ok()?).ok()?;
                if !valid_json_number(literal) {
                    return None;
                }
                self.number(literal)?;
            }
            _ => return None,
        }
        Some(())
    }

    fn string(&mut self, value: &str) -> Option<()> {
        let bytes = &mut self.values.bytes;
        match u8::try_from(value.len()) {
            Ok(len) if value.len() <= SHORT_STRING => bytes.push((len << 2) | header::SHORT_STRING),
            _ => {
                bytes.push(header::STRING);
                bytes.extend_from_slice(&u32::try_from(value.len()).ok()?.to_le_bytes());
            }
        }
        bytes.extend_from_slice(value.as_bytes());
        Some(())
    }

    /// Writes a JSON number as Spark does: as the narrowest integer for an integer that fits a
    /// long, a decimal for a literal without exponent of at most 38 digits, and a double otherwise.
    fn number(&mut self, literal: &str) -> Option<()> {
        let exponent = literal.contains(['e', 'E']);
        if !exponent
            && !literal.contains('.')
            && let Ok(value) = literal.parse::<i64>()
        {
            if let Ok(value) = i8::try_from(value) {
                self.primitive(header::INT8, value.to_le_bytes());
            } else if let Ok(value) = i16::try_from(value) {
                self.primitive(header::INT16, value.to_le_bytes());
            } else if let Ok(value) = i32::try_from(value) {
                self.primitive(header::INT32, value.to_le_bytes());
            } else {
                self.primitive(header::INT64, value.to_le_bytes());
            }
        } else if !exponent && let Some((value, precision, scale)) = decimal(literal) {
            // The scale follows the header.
            let digits = precision.max(scale);
            if let Ok(value) = i32::try_from(value)
                && digits <= 9
            {
                self.primitive(header::DECIMAL4, [scale]);
                self.values.bytes.extend_from_slice(&value.to_le_bytes());
            } else if let Ok(value) = i64::try_from(value)
                && digits <= 18
            {
                self.primitive(header::DECIMAL8, [scale]);
                self.values.bytes.extend_from_slice(&value.to_le_bytes());
            } else {
                self.primitive(header::DECIMAL16, [scale]);
                self.values.bytes.extend_from_slice(&value.to_le_bytes());
            }
        } else {
            let value = literal.parse::<f64>().ok()?;
            self.primitive(header::DOUBLE, value.to_le_bytes());
        }
        Some(())
    }

    fn primitive<const N: usize>(&mut self, header: u8, value: [u8; N]) {
        self.values.bytes.push(header);
        self.values.bytes.extend_from_slice(&value);
    }

    fn finish_array(&mut self, start: usize, first: usize) {
        let data = self.values.bytes.len() - start;
        let offset_size = int_size(data);
        let large = self.start_header(first, header::ARRAY | size_bits(offset_size) << 2);
        self.header[0] |= large << 4;
        self.finish_container(start, first, offset_size, data);
    }

    /// Returns `None` if a name is repeated.
    fn finish_object(&mut self, start: usize, first: usize) -> Option<()> {
        let data = self.values.bytes.len() - start;
        let offset_size = int_size(data);
        let names = &self.names;
        let items = &mut self.items[first..];
        // The fields of an object are in the order of their names.
        items.sort_unstable_by(|(a, _), (b, _)| names.get(*a).cmp(names.get(*b)));
        if items.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return None;
        }
        let last_name = items.iter().map(|(name, _)| *name).max().unwrap_or(0);
        let id_size = int_size(last_name as usize);
        let large = self.start_header(
            first,
            header::OBJECT | size_bits(offset_size) << 2 | size_bits(id_size) << 4,
        );
        self.header[0] |= large << 6;
        for (name, _) in &self.items[first..] {
            put(&mut self.header, *name as usize, id_size);
        }
        self.finish_container(start, first, offset_size, data);
        Some(())
    }

    /// Starts a header with its first byte and the number of items, and returns 1 if that takes
    /// four bytes.
    fn start_header(&mut self, first: usize, byte: u8) -> u8 {
        let items = self.items.len() - first;
        let large = items > usize::from(u8::MAX);
        self.header.clear();
        self.header.push(byte);
        put(&mut self.header, items, if large { 4 } else { 1 });
        u8::from(large)
    }

    /// Adds the offsets of the items to the header and moves it before them.
    fn finish_container(&mut self, start: usize, first: usize, offset_size: usize, data: usize) {
        for (_, offset) in self.items.drain(first..) {
            put(&mut self.header, offset, offset_size);
        }
        put(&mut self.header, data, offset_size);
        let bytes = &mut self.values.bytes;
        let end = bytes.len();
        bytes.resize(end + self.header.len(), 0);
        bytes.copy_within(start..end, start + self.header.len());
        bytes[start..start + self.header.len()].copy_from_slice(&self.header);
    }
}

/// The bytes of a binary column and the end of each row.
#[derive(Default)]
struct Column {
    bytes: Vec<u8>,
    ends: Vec<usize>,
}

impl Column {
    fn end_row(&mut self) {
        self.ends.push(self.bytes.len());
    }

    fn undo_row(&mut self) {
        self.bytes.truncate(self.ends.last().copied().unwrap_or(0));
    }

    fn truncate(&mut self, len: usize) {
        self.ends.truncate(len);
        self.undo_row();
    }

    fn finish(mut self) -> Result<BinaryArray> {
        let offsets = std::iter::once(&0)
            .chain(&self.ends)
            .map(|end| i32::try_from(*end))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| {
                exec_datafusion_err!("The variants of a batch take more than 2 GiB of memory")
            })?;
        self.bytes.shrink_to_fit();
        Ok(BinaryArray::try_new(
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            Buffer::from_vec(self.bytes),
            None,
        )?)
    }
}

/// The different names of the objects of a row in the order in which they appear.
#[derive(Default)]
struct Names {
    text: Vec<u8>,
    ends: Vec<usize>,
    /// The names by their hash if there are more than a few.
    table: HashTable<u32>,
    hasher: DefaultHashBuilder,
}

impl Names {
    fn clear(&mut self) {
        self.text.clear();
        self.ends.clear();
        if !self.table.is_empty() {
            self.table.clear();
        }
    }

    fn get(&self, id: u32) -> &[u8] {
        name_at(&self.text, &self.ends, id as usize)
    }

    fn id(&mut self, name: &str) -> u32 {
        let name = name.as_bytes();
        let Self {
            text,
            ends,
            table,
            hasher,
        } = self;
        let new = ends.len() as u32;
        if ends.len() < FEW_NAMES {
            let mut start = 0;
            for (id, end) in ends.iter().enumerate() {
                if text[start..*end] == *name {
                    return id as u32;
                }
                start = *end;
            }
        } else {
            let hash = |name: &[u8]| hasher.hash_one(name);
            let rehash = |id: &u32| hash(name_at(text, ends, *id as usize));
            if table.is_empty() {
                for id in 0..new {
                    table.insert_unique(rehash(&id), id, rehash);
                }
            }
            let found = table.find(hash(name), |id| name_at(text, ends, *id as usize) == name);
            if let Some(id) = found {
                return *id;
            }
            table.insert_unique(hash(name), new, rehash);
        }
        text.extend_from_slice(name);
        ends.push(text.len());
        new
    }

    /// Writes the metadata of a variant, which holds the names.
    fn write(&self, bytes: &mut Vec<u8>) {
        let count = self.ends.len();
        let offset_size = int_size(self.text.len().max(count));
        let sorted =
            count > 0 && (1..count).all(|id| self.get(id as u32 - 1) < self.get(id as u32));
        bytes.push(1 | u8::from(sorted) << 4 | size_bits(offset_size) << 6);
        put(bytes, count, offset_size);
        put(bytes, 0, offset_size);
        for end in &self.ends {
            put(bytes, *end, offset_size);
        }
        bytes.extend_from_slice(&self.text);
    }
}

fn name_at<'a>(text: &'a [u8], ends: &[usize], id: usize) -> &'a [u8] {
    let start = if id == 0 { 0 } else { ends[id - 1] };
    &text[start..ends[id]]
}

/// The bytes that a length or an offset of up to `max` takes.
fn int_size(max: usize) -> usize {
    match max {
        0..=0xFF => 1,
        0x100..=0xFFFF => 2,
        0x1_0000..=0xFF_FFFF => 3,
        _ => 4,
    }
}

/// How a header holds the size of its lengths or offsets.
fn size_bits(size: usize) -> u8 {
    (size - 1) as u8
}

fn put(bytes: &mut Vec<u8>, value: usize, size: usize) {
    if size == 1 {
        bytes.push(value as u8);
    } else {
        bytes.extend_from_slice(&value.to_le_bytes()[..size]);
    }
}

/// The unscaled value, precision and scale of a literal of digits with an optional sign and point,
/// if its precision and scale are at most 38.
fn decimal(literal: &str) -> Option<(i128, u8, u8)> {
    let (negative, digits) = match literal.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, literal),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let digits = || whole.bytes().chain(fraction.bytes());
    let zeros = digits().take_while(|digit| *digit == b'0').count();
    let (precision, scale) = ((digits().count() - zeros).max(1), fraction.len());
    if precision > 38 || scale > 38 {
        return None;
    }
    let value = digits().fold(0_i128, |value, digit| {
        value * 10 + i128::from(digit.wrapping_sub(b'0'))
    });
    Some((
        if negative { -value } else { value },
        u8::try_from(precision).ok()?,
        u8::try_from(scale).ok()?,
    ))
}

fn valid_json_number(literal: &str) -> bool {
    let mut bytes = literal.as_bytes().iter().copied().peekable();
    if bytes.peek() == Some(&b'-') {
        bytes.next();
    }
    match bytes.next() {
        Some(b'0') => {}
        Some(b'1'..=b'9') => {
            while bytes.peek().is_some_and(u8::is_ascii_digit) {
                bytes.next();
            }
        }
        _ => return false,
    }
    if bytes.peek() == Some(&b'.') {
        bytes.next();
        if !bytes.next().is_some_and(|byte| byte.is_ascii_digit()) {
            return false;
        }
        while bytes.peek().is_some_and(u8::is_ascii_digit) {
            bytes.next();
        }
    }
    if matches!(bytes.peek(), Some(b'e' | b'E')) {
        bytes.next();
        if matches!(bytes.peek(), Some(b'+' | b'-')) {
            bytes.next();
        }
        if !bytes.next().is_some_and(|byte| byte.is_ascii_digit()) {
            return false;
        }
        while bytes.peek().is_some_and(u8::is_ascii_digit) {
            bytes.next();
        }
    }
    bytes.next().is_none()
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, AsArray};
    use parquet_variant::{ObjectFieldBuilder, Variant, VariantBuilder, VariantBuilderExt};
    use rand::rngs::StdRng;
    use rand::seq::SliceRandom;
    use rand::{RngExt, SeedableRng};

    use super::*;

    /// Adds the same random value to a JSON text and to a builder.
    fn random(
        rng: &mut StdRng,
        depth: usize,
        text: &mut String,
        builder: &mut impl VariantBuilderExt,
    ) -> Result<()> {
        // Now and then more items than one byte counts.
        let items = match rng.random_range(0..40) {
            0 => rng.random_range(250..320),
            _ => rng.random_range(0..6),
        };
        match rng.random_range(if depth == 0 { 3..5 } else { 0..5 }) {
            3 if depth < 4 => {
                let mut list = builder.try_new_list()?;
                for item in 0..items {
                    text.push(if item == 0 { '[' } else { ',' });
                    random(rng, depth + 1, text, &mut list)?;
                }
                text.push_str(if items == 0 { "[]" } else { "]" });
                list.finish();
            }
            4 if depth < 4 => {
                let mut names = (0..320).collect::<Vec<_>>();
                names.shuffle(rng);
                let mut object = builder.try_new_object()?;
                for (item, name) in names[..items].iter().enumerate() {
                    let name = format!("{}{name}", "é".repeat(name % 3));
                    text.push_str(if item == 0 { "{" } else { ", " });
                    text.push_str(&format!("\"{name}\": "));
                    let mut field = ObjectFieldBuilder::new(&name, &mut object);
                    random(rng, depth + 1, text, &mut field)?;
                }
                text.push_str(if items == 0 { "{}" } else { "}" });
                object.finish();
            }
            0 => {
                let value = [
                    "",
                    "x\\n",
                    &"y".repeat(63),
                    &"z".repeat(64),
                    &"w".repeat(300),
                ][rng.random_range(0..5)]
                .to_string();
                text.push_str(&format!("\"{value}\""));
                builder.append_value(value.replace("\\n", "\n").as_str());
            }
            1 => {
                let value = rng.random::<i64>() >> rng.random_range(0..64);
                text.push_str(&value.to_string());
                builder.append_value(if let Ok(value) = i8::try_from(value) {
                    Variant::from(value)
                } else if let Ok(value) = i16::try_from(value) {
                    Variant::from(value)
                } else if let Ok(value) = i32::try_from(value) {
                    Variant::from(value)
                } else {
                    Variant::from(value)
                });
            }
            _ => {
                let (json, value) = [
                    ("null", Variant::Null),
                    ("true", Variant::from(true)),
                    ("false", Variant::from(false)),
                    ("-2.5e3", Variant::from(-2500.0)),
                ][rng.random_range(0..4)]
                .clone();
                text.push_str(json);
                builder.append_value(value);
            }
        }
        Ok(())
    }

    #[test]
    fn writes_the_bytes_of_the_variant_builder() -> Result<()> {
        let mut rng = StdRng::seed_from_u64(247);
        let mut writer = VariantWriter::default();
        let mut expected = Vec::new();
        for row in 0..400 {
            let mut text = String::new();
            let mut builder = VariantBuilder::new();
            random(&mut rng, 0, &mut text, &mut builder)?;
            // A row that is cut off leaves nothing behind.
            if row % 7 == 0 {
                assert!(writer.append_json(&text[..text.len() - 1]).is_none());
                writer.append_null();
                expected.push(None);
            }
            assert!(writer.append_json(&text).is_some(), "{text}");
            expected.push(Some(builder.finish()));
        }
        let variants = writer.finish()?;
        let values = variants.column(0).as_binary::<i32>();
        let metadata = variants.column(1).as_binary::<i32>();
        assert_eq!(variants.len(), expected.len());
        for (row, expected) in expected.iter().enumerate() {
            let Some((expected_metadata, expected_value)) = expected else {
                assert!(variants.is_null(row));
                continue;
            };
            assert_eq!(metadata.value(row), expected_metadata);
            assert_eq!(values.value(row), expected_value);
            Variant::try_new(metadata.value(row), values.value(row))?;
        }
        Ok(())
    }

    #[test]
    fn refuses_repeated_names_among_many() {
        let object = |last: usize| {
            let fields = (0..40).chain([last]).map(|name| format!("\"{name}\":1"));
            format!("[{{{}}}]", fields.collect::<Vec<_>>().join(","))
        };
        let mut writer = VariantWriter::default();
        assert!(writer.append_json(&object(40)).is_some());
        assert!(writer.append_json(&object(39)).is_none());
        assert!(writer.append_json(&object(0)).is_none());
        // The same name in two objects is no repetition.
        assert!(writer.append_json(r#"[{"a":1},{"a":{"a":2}}]"#).is_some());
    }
}
