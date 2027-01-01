//! Reads XML documents into columns in one pass, as Spark does: reading stops at the first value
//! that is not of the type of its field, and what was read before it is kept.
//! <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/xml/StaxXmlParser.scala>

use std::borrow::Cow;
use std::collections::HashMap;

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, Fields};
use datafusion_common::{Result, exec_err};
use quick_xml::escape::resolve_predefined_entity;
use quick_xml::events::{BytesStart, Event};
use quick_xml::name::QName;
use quick_xml::{Reader, XmlVersion};

use crate::scalar::text_columns::{Column, Struct};
use crate::scalar::text_format::{
    ReadMode, TextFormats, TextOptions, is_java_blank, java_number, parse_decimal,
};

/// The options that say how fields are written as elements and attributes.
pub(super) struct XmlFormat {
    pub(super) attribute_prefix: String,
    pub(super) value_tag: String,
    null_value: Option<String>,
    trim: bool,
    ignore_namespace: bool,
    exclude_attributes: bool,
}

impl XmlFormat {
    pub(super) fn try_new(options: &TextOptions) -> Result<Self> {
        let option = |key| options.get(key).map(str::to_string);
        let format = Self {
            attribute_prefix: option("attributePrefix").unwrap_or_else(|| "_".to_string()),
            value_tag: option("valueTag").unwrap_or_else(|| "_VALUE".to_string()),
            null_value: option("nullValue"),
            trim: options.flag("ignoreSurroundingSpaces", true)?,
            ignore_namespace: options.flag("ignoreNamespace", false)?,
            exclude_attributes: options.flag("excludeAttribute", false)?,
        };
        if format.value_tag.is_empty() {
            return exec_err!("`valueTag` must not be empty");
        }
        if format.value_tag == format.attribute_prefix {
            return exec_err!("`valueTag` and `attributePrefix` must not be equal");
        }
        Ok(format)
    }

    /// Whether a text means NULL.
    pub(super) fn is_null(&self, text: &str) -> bool {
        self.null_value.as_deref() == Some(self.trimmed(text))
    }

    fn trimmed<'t>(&self, text: &'t str) -> &'t str {
        match self.trim {
            true => text.trim_matches(is_java_blank),
            false => text,
        }
    }

    /// The name of an element or attribute.
    pub(super) fn name<'n>(&self, name: QName<'n>) -> Read<&'n str> {
        let name = match self.ignore_namespace {
            true => name.local_name().into_inner(),
            false => name.into_inner(),
        };
        let starts_name = |byte: &u8| {
            byte.is_ascii_alphabetic() || matches!(byte, b'_' | b':') || !byte.is_ascii()
        };
        match name.first().is_some_and(starts_name) {
            true => std::str::from_utf8(name).map_err(|_| Stop::Malformed),
            false => Err(Stop::Malformed),
        }
    }

    /// Calls `f` with the name and value of each attribute of a tag.
    pub(super) fn attributes(
        &self,
        tag: &BytesStart<'_>,
        mut f: impl FnMut(&str, &str) -> Read<()>,
    ) -> Read<()> {
        if tag.attributes_raw().is_empty() {
            return Ok(());
        }
        for attribute in tag.attributes() {
            let attribute = attribute.map_err(|_| Stop::Malformed)?;
            let name = self.name(attribute.key)?;
            let value = attribute
                .normalized_value(XmlVersion::Implicit1_0)
                .map_err(|_| Stop::Malformed)?;
            if attribute.value.contains(&b'<') || !is_allowed(&value) {
                return Err(Stop::Malformed);
            }
            if !self.exclude_attributes {
                f(name, &value)?;
            }
        }
        Ok(())
    }
}

/// Why a document is not read to its end.
pub(super) enum Stop {
    Malformed,
    /// A value is not of the type of its field.
    BadValue,
}

pub(super) type Read<T> = std::result::Result<T, Stop>;

pub(super) enum Token<'a> {
    Start(BytesStart<'a>),
    /// Text between two tags, comments or instructions.
    Text(Cow<'a, str>),
    End,
}

#[derive(Clone)]
pub(super) struct Document<'a> {
    reader: Reader<&'a [u8]>,
    /// The event after a text.
    peeked: Option<Event<'a>>,
    /// How many elements are open.
    depth: usize,
    /// Whether the root element was read.
    rooted: bool,
}

pub(super) struct Xml<'a, 'f> {
    pub(super) document: Document<'a>,
    pub(super) format: &'f XmlFormat,
    pub(super) formats: &'f TextFormats,
}

pub(super) fn is_blank(text: &str) -> bool {
    text.trim_matches(is_java_blank).is_empty()
}

/// Whether XML allows the characters of a text.
fn is_allowed(text: &str) -> bool {
    let control = |byte: &u8| *byte < b' ' && !matches!(byte, b'\t' | b'\n' | b'\r');
    !text.as_bytes().iter().any(control)
}

impl<'a> Document<'a> {
    pub(super) fn new(text: &'a str) -> Self {
        let mut reader = Reader::from_str(text.strip_prefix('\u{feff}').unwrap_or(text));
        let config = reader.config_mut();
        config.expand_empty_elements = true;
        config.check_comments = true;
        Self {
            reader,
            peeked: None,
            depth: 0,
            rooted: false,
        }
    }

    fn event(&mut self) -> Read<Event<'a>> {
        if let Some(event) = self.peeked.take() {
            return Ok(event);
        }
        let event = self.reader.read_event().map_err(|_| Stop::Malformed)?;
        match event {
            Event::Start(_) => self.depth += 1,
            Event::End(_) => self.depth -= 1,
            _ => {}
        }
        Ok(event)
    }

    /// Goes to the next element `row_tag`, at any depth, and returns its tag, or `None` at the end
    /// of the document.
    pub(super) fn next_row(
        &mut self,
        row_tag: &str,
        format: &XmlFormat,
    ) -> Read<Option<BytesStart<'a>>> {
        loop {
            let event = self.event()?;
            if let Some(text) = text(&event)? {
                if self.depth == 0 && !is_blank(&text) {
                    return Err(Stop::Malformed);
                }
                continue;
            }
            match event {
                Event::Start(tag) => {
                    if self.depth == 1 && std::mem::replace(&mut self.rooted, true) {
                        return Err(Stop::Malformed);
                    }
                    if format.name(tag.name())? == row_tag {
                        return Ok(Some(tag));
                    }
                    format.attributes(&tag, |_, _| Ok(()))?;
                }
                Event::Eof if self.depth == 0 => return Ok(None),
                Event::Eof => return Err(Stop::Malformed),
                _ => {}
            }
        }
    }

    /// Goes to the end of the element that was opened as the `depth`th.
    fn leave(&mut self, depth: usize) -> Read<()> {
        while self.depth >= depth {
            if let Event::Eof = self.event()? {
                return Err(Stop::Malformed);
            }
        }
        Ok(())
    }

    pub(super) fn next(&mut self) -> Read<Token<'a>> {
        loop {
            let event = self.event()?;
            if let Some(mut text) = text(&event)? {
                loop {
                    let event = self.event()?;
                    match self::text(&event)? {
                        Some(more) => text.to_mut().push_str(&more),
                        None => {
                            self.peeked = Some(event);
                            return Ok(Token::Text(text));
                        }
                    }
                }
            }
            match event {
                Event::Start(tag) => return Ok(Token::Start(tag)),
                Event::End(_) => return Ok(Token::End),
                Event::Eof => return Err(Stop::Malformed),
                // The declarations, comments and instructions.
                _ => {}
            }
        }
    }
}

/// The text of an event, if it has one.
fn text<'a>(event: &Event<'a>) -> Read<Option<Cow<'a, str>>> {
    let text = match event {
        Event::Text(text) => match text.xml10_content() {
            Ok(text) if !text.contains("]]>") => text,
            _ => return Err(Stop::Malformed),
        },
        Event::CData(text) => text.xml10_content().map_err(|_| Stop::Malformed)?,
        Event::GeneralRef(entity) => match entity.resolve_char_ref() {
            Ok(Some(c)) => return Ok(Some(c.to_string().into())),
            Ok(None) => {
                let name = entity.decode().map_err(|_| Stop::Malformed)?;
                resolve_predefined_entity(&name)
                    .ok_or(Stop::Malformed)?
                    .into()
            }
            Err(_) => return Err(Stop::Malformed),
        },
        _ => return Ok(None),
    };
    match is_allowed(&text) {
        true => Ok(Some(text)),
        false => Err(Stop::Malformed),
    }
}

/// The field with a name, ignoring case as Spark does. The elements mostly have the order of the
/// fields, so the search starts at `next`.
fn find(fields: &Fields, prefix: &str, name: &str, next: usize) -> Option<usize> {
    let is_name = |index: &usize| {
        let field = fields[*index].name().as_bytes();
        field.len() == prefix.len() + name.len()
            && field[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
            && field[prefix.len()..].eq_ignore_ascii_case(name.as_bytes())
    };
    let next = next.min(fields.len());
    (next..fields.len()).chain(0..next).find(is_name)
}

impl<'a> Xml<'a, '_> {
    fn attributes(&self, tag: &BytesStart<'_>, f: impl FnMut(&str, &str) -> Read<()>) -> Read<()> {
        self.format.attributes(tag, f)
    }

    /// Reads to the end of an element, whose text and tags are written to `out`.
    fn copy(&mut self, mut out: Option<&mut Vec<u8>>) -> Read<()> {
        let mut open = vec![];
        loop {
            match self.document.next()? {
                Token::Start(tag) => {
                    self.format.name(tag.name())?;
                    let mut attributes = vec![];
                    self.attributes(&tag, |name, value| {
                        if out.is_some() {
                            attributes.extend(format!(" {name}=\"{value}\"").as_bytes());
                        }
                        Ok(())
                    })?;
                    if let Some(out) = &mut out {
                        let name = tag.name().into_inner();
                        out.push(b'<');
                        out.extend_from_slice(name);
                        out.append(&mut attributes);
                        out.push(b'>');
                        open.push(name.to_vec());
                    } else {
                        open.push(vec![]);
                    }
                }
                Token::Text(text) => {
                    if let Some(out) = &mut out {
                        out.extend_from_slice(text.as_bytes());
                    }
                }
                Token::End => {
                    let Some(name) = open.pop() else {
                        return Ok(());
                    };
                    if let Some(out) = &mut out {
                        out.extend_from_slice(b"</");
                        out.extend_from_slice(&name);
                        out.push(b'>');
                    }
                }
            }
        }
    }
}

impl Struct {
    /// Reads the attributes of a tag and what is in the element.
    fn read_xml(&mut self, xml: &mut Xml, tag: &BytesStart<'_>) -> Read<()> {
        let result = self.read_fields(xml, tag);
        let row = self.valid.len();
        for column in &mut self.columns {
            column.end_row(row);
        }
        self.valid.append(true);
        result
    }

    fn read_fields(&mut self, xml: &mut Xml, tag: &BytesStart<'_>) -> Read<()> {
        let row = self.valid.len();
        let (format, formats) = (xml.format, xml.formats);
        let mut next = 0;
        xml.attributes(tag, |name, value| {
            if let Some(field) = find(&self.fields, &format.attribute_prefix, name, next)
                && Some(field) != self.corrupt
            {
                next = field + 1;
                // An attribute has one value.
                if let Column::List { .. } = self.columns[field] {
                    return Err(Stop::BadValue);
                }
                self.columns[field].set_text(row, value, format, formats)?;
            }
            Ok(())
        })?;
        loop {
            match xml.document.next()? {
                Token::Start(tag) => {
                    let name = format.name(tag.name())?;
                    match find(&self.fields, "", name, next) {
                        Some(field) if Some(field) != self.corrupt => {
                            next = field + 1;
                            self.columns[field].set_element(row, xml, &tag)?;
                        }
                        _ => {
                            xml.attributes(&tag, |_, _| Ok(()))?;
                            xml.copy(None)?;
                        }
                    }
                }
                Token::Text(text) => {
                    if !is_blank(&text)
                        && let Some(field) = find(&self.fields, "", &format.value_tag, next)
                        && Some(field) != self.corrupt
                    {
                        self.columns[field].set_text(row, &text, format, formats)?;
                    }
                }
                Token::End => return Ok(()),
            }
        }
    }
}

impl Column {
    /// The column for the values of a field, and whether its row has one that the next replaces.
    fn slot(&mut self, row: usize) -> (&mut Self, bool) {
        match self {
            Self::List { values, .. } => (&mut **values, false),
            column => {
                let again = column.len() > row;
                (column, again)
            }
        }
    }

    /// Sets the value of a row, or adds an element to it if it is a list. A bad value changes
    /// nothing.
    fn set_text(
        &mut self,
        row: usize,
        text: &str,
        format: &XmlFormat,
        formats: &TextFormats,
    ) -> Read<()> {
        let (column, again) = self.slot(row);
        column.push_xml(text, format, formats)?;
        if again {
            column.truncate(row);
            column.push_xml(text, format, formats)?;
        }
        Ok(())
    }

    /// As [`Self::set_text`], with the value of the element of `tag`.
    fn set_element(&mut self, row: usize, xml: &mut Xml, tag: &BytesStart<'_>) -> Read<()> {
        let (column, again) = self.slot(row);
        let len = column.len();
        let start = again.then(|| xml.document.clone());
        if let Err(stop) = column.read_xml(xml, tag) {
            column.truncate(len);
            return Err(stop);
        }
        if let Some(start) = start {
            column.truncate(row);
            xml.document = start;
            column.read_xml(xml, tag)?;
        }
        Ok(())
    }

    /// Ends the row of a struct, in which not every field has a value.
    fn end_row(&mut self, row: usize) {
        if let Self::List {
            values,
            offsets,
            valid,
            ..
        } = self
            && values.len() > offsets[row] as usize
        {
            offsets.push(values.len() as i32);
            valid.append(true);
        } else if self.len() == row {
            self.append_null();
        }
    }

    /// Reads the element of `tag` and appends its value.
    fn read_xml(&mut self, xml: &mut Xml, tag: &BytesStart<'_>) -> Read<()> {
        match self {
            Self::Struct(column) => return column.read_xml(xml, tag),
            Self::Map { .. } => return self.read_xml_map(xml, tag),
            _ => xml.attributes(tag, |_, _| Ok(()))?,
        }
        if let Self::String(column) = self {
            let start = column.data.len();
            let read = xml.copy(Some(&mut column.data));
            if read.is_err() {
                column.data.truncate(start);
                return read;
            }
            let empty = column.data.len() == start;
            if xml.format.trim {
                let blank = |byte: &u8| *byte > b' ';
                let text = &column.data[start..];
                let end = text.iter().rposition(blank).map_or(0, |last| last + 1);
                let skipped = text[..end].iter().position(blank).unwrap_or(0);
                column.data.truncate(start + end);
                column.data.drain(start..start + skipped);
            }
            let null = xml.format.null_value.as_ref();
            let is_null = null.is_some_and(|null| null.as_bytes() == &column.data[start..]);
            if is_null || (empty && null.is_some_and(|null| null.is_empty())) {
                column.data.truncate(start);
                column.end(false);
            } else {
                column.end(true);
            }
            return Ok(());
        }
        loop {
            match xml.document.next()? {
                Token::Text(text) if is_blank(&text) => {}
                Token::Text(text) => {
                    self.push_xml(&text, xml.format, xml.formats)?;
                    return match xml.document.next()? {
                        Token::End => Ok(()),
                        _ => Err(Stop::BadValue),
                    };
                }
                Token::Start(_) => return Err(Stop::BadValue),
                Token::End => {
                    self.append_null();
                    return Ok(());
                }
            }
        }
    }

    /// Reads the attributes and the elements in the element of `tag` as the entries of a map.
    fn read_xml_map(&mut self, xml: &mut Xml, tag: &BytesStart<'_>) -> Read<()> {
        let start = xml.document.clone();
        match self.read_entries(xml, tag, None)? {
            true => Ok(()),
            false => {
                // The last value of a repeated key counts.
                let row = self.len();
                self.truncate(row);
                let end = std::mem::replace(&mut xml.document, start);
                let mut last = HashMap::new();
                let mut count = 0_usize;
                let mut add = |name: String| {
                    last.insert(name, count);
                    count += 1;
                };
                let prefix = &xml.format.attribute_prefix;
                xml.attributes(tag, |name, _| {
                    add(format!("{prefix}{name}"));
                    Ok(())
                })?;
                let start = xml.document.clone();
                while let Some(tag) = xml.next_entry()? {
                    add(xml.format.name(tag.name())?.to_string());
                    xml.copy(None)?;
                }
                xml.document = start;
                self.read_entries(xml, tag, Some(&last))?;
                xml.document = end;
                Ok(())
            }
        }
    }

    /// Appends a map with the entries that are the `last` of their key. Returns `false`, before the
    /// map ends, if `last` is needed because a key is repeated.
    fn read_entries(
        &mut self,
        xml: &mut Xml,
        tag: &BytesStart<'_>,
        last: Option<&HashMap<String, usize>>,
    ) -> Read<bool> {
        let Self::Map {
            keys,
            values,
            offsets,
            valid,
            ..
        } = self
        else {
            return Err(Stop::BadValue);
        };
        let start = values.len();
        let mut entry = 0_usize;
        let mut unique = true;
        let mut add_key = |prefix: &str, name: &str| {
            let ordinal = entry;
            entry += 1;
            let text = [prefix.as_bytes(), name.as_bytes()].concat();
            match last {
                Some(last) => {
                    let key = std::str::from_utf8(&text).unwrap_or_default();
                    if last.get(key) != Some(&ordinal) {
                        return false;
                    }
                }
                // Comparing each key with each is only worth it for a small map.
                None => {
                    unique &= ordinal < 16
                        && !(start..start + ordinal).any(|key| keys.value(key) == text);
                }
            }
            keys.data.extend_from_slice(&text);
            keys.end(true);
            true
        };
        let (format, formats) = (xml.format, xml.formats);
        let result = xml.attributes(tag, |name, value| {
            match add_key(&format.attribute_prefix, name) {
                true => values.push_xml(value, format, formats),
                false => Ok(()),
            }
        });
        let mut empty = true;
        let result = result.and_then(|()| {
            while let Some(tag) = xml.next_entry()? {
                empty = false;
                match add_key("", format.name(tag.name())?) {
                    true => values.read_xml(xml, &tag)?,
                    false => xml.copy(None)?,
                }
            }
            Ok(())
        });
        if empty || result.is_err() {
            keys.truncate(start);
            values.truncate(start);
        }
        result?;
        if empty {
            offsets.push(start as i32);
            valid.append(false);
            return Ok(true);
        }
        if unique {
            offsets.push(values.len() as i32);
            valid.append(true);
        }
        Ok(unique)
    }

    /// Appends the value that `text` writes.
    fn push_xml(&mut self, text: &str, format: &XmlFormat, formats: &TextFormats) -> Read<()> {
        let text = format.trimmed(text);
        if format.is_null(text) {
            self.append_null();
            return Ok(());
        }
        let pushed = match self {
            Self::String(column) => {
                column.data.extend_from_slice(text.as_bytes());
                column.end(true);
                true
            }
            Self::Int8(column) => column.push(text.parse().ok()),
            Self::Int16(column) => column.push(text.parse().ok()),
            Self::Int32(column) => column.push(text.parse().ok()),
            Self::Int64(column) => column.push(text.parse().ok()),
            Self::Float32(column) => {
                let value = java_number::<f32>(text);
                column.push(value.or_else(|| number_prefix(text).map(|value| value as f32)))
            }
            Self::Float64(column) => column.push(java_number(text).or_else(|| number_prefix(text))),
            Self::Decimal(column, precision, scale) => column.push(match text.contains(',') {
                true => parse_decimal(&text.replace(',', ""), *precision, *scale),
                false => parse_decimal(text, *precision, *scale),
            }),
            Self::Boolean(values, valid) => {
                let value = match text {
                    "1" => true,
                    "0" => false,
                    _ if text.eq_ignore_ascii_case("true") => true,
                    _ if text.eq_ignore_ascii_case("false") => false,
                    _ => return Err(Stop::BadValue),
                };
                values.append(value);
                valid.append(true);
                true
            }
            Self::Date(column) => column.push(formats.date(text)),
            Self::Timestamp(column) => column.push(formats.timestamp(text)),
            Self::TimestampNtz(column) => column.push(formats.timestamp_ntz(text)),
            Self::Interval(..) | Self::Other(..) => self.push_plain(text),
            Self::Binary(_)
            | Self::List { .. }
            | Self::Map { .. }
            | Self::Struct(_)
            | Self::Variant(..) => false,
        };
        match pushed {
            true => Ok(()),
            false => Err(Stop::BadValue),
        }
    }
}

impl<'a> Xml<'a, '_> {
    /// The tag of the next entry of a map, or `None` at the end of its element.
    fn next_entry(&mut self) -> Read<Option<BytesStart<'a>>> {
        loop {
            match self.document.next()? {
                Token::Start(tag) => return Ok(Some(tag)),
                Token::End => return Ok(None),
                Token::Text(text) if is_blank(&text) => {}
                Token::Text(_) => return Err(Stop::BadValue),
            }
        }
    }
}

/// The number at the start of a text, as Java's `NumberFormat` reads it for the locale en-US.
fn number_prefix(text: &str) -> Option<f64> {
    let (sign, digits) = match text.strip_prefix('-') {
        Some(digits) => ("-", digits),
        None => ("", text.strip_prefix('+').unwrap_or(text)),
    };
    let mut number = sign.to_string();
    let (mut any, mut point) = (false, false);
    let mut chars = digits.chars().peekable();
    while let Some(c) = chars.peek() {
        match c {
            '0'..='9' => {
                any = true;
                number.push(*c);
            }
            '.' if !point => {
                point = true;
                number.push('.');
            }
            ',' if !point => {}
            _ => break,
        }
        chars.next();
    }
    if !any {
        return None;
    }
    if chars.next_if_eq(&'E').is_some() {
        let negative = chars.next_if_eq(&'-').is_some();
        let exponent: String = chars.take_while(char::is_ascii_digit).collect();
        if !exponent.is_empty() {
            number.push_str(if negative { "e-" } else { "e" });
            number.push_str(&exponent);
        }
    }
    number.parse().ok()
}

/// Reads each document as a struct of `data_type`, whose fields are in its root element.
pub(super) fn read_xml<'a>(
    documents: impl ExactSizeIterator<Item = Option<&'a str>>,
    data_type: &DataType,
    format: &XmlFormat,
    formats: &TextFormats,
    mode: &ReadMode,
) -> Result<ArrayRef> {
    let mut rows = Rows::try_new(data_type, documents.len(), format, formats, mode)?;
    for document in documents {
        match document {
            Some(document) => rows.read_root(document)?,
            None => rows.root.append(false),
        }
    }
    rows.finish()
}

/// Reads elements into the rows of a struct.
pub(super) struct Rows<'f> {
    root: Struct,
    format: &'f XmlFormat,
    formats: &'f TextFormats,
    mode: &'f ReadMode,
}

impl<'f> Rows<'f> {
    pub(super) fn try_new(
        data_type: &DataType,
        capacity: usize,
        format: &'f XmlFormat,
        formats: &'f TextFormats,
        mode: &'f ReadMode,
    ) -> Result<Self> {
        let Column::Struct(mut root) = Column::try_new(data_type, capacity)? else {
            return exec_err!("rows of XML are structs, not {data_type}");
        };
        root.set_corrupt_record(&mode.corrupt_record)?;
        Ok(Self {
            root,
            format,
            formats,
            mode,
        })
    }

    pub(super) fn finish(self) -> Result<ArrayRef> {
        Column::Struct(self.root).finish()
    }

    fn open<'a>(&self, document: &'a str) -> Xml<'a, 'f> {
        Xml {
            document: Document::new(document),
            format: self.format,
            formats: self.formats,
        }
    }

    /// Reads the root element of a document as a row.
    pub(super) fn read_root(&mut self, document: &str) -> Result<()> {
        let mut xml = self.open(document);
        let row = self.root.valid.len();
        let result = match xml.next_entry() {
            Ok(Some(tag)) => {
                (self.format.name(tag.name())).and_then(|_| self.root.read_xml(&mut xml, &tag))
            }
            _ => Err(Stop::Malformed),
        };
        match result {
            Ok(()) => Ok(()),
            Err(stop) => self.fail(row, stop, document),
        }
    }

    /// Reads the elements `row_tag` of a document as rows. As in Spark, a document that is not well
    /// formed ends with a row for what could not be read.
    pub(super) fn read_rows(&mut self, document: &str, row_tag: &str) -> Result<()> {
        let mut xml = self.open(document);
        loop {
            let row = self.root.valid.len();
            let (mut stop, depth) = match xml.document.next_row(row_tag, self.format) {
                Ok(None) => return Ok(()),
                Ok(Some(tag)) => {
                    let depth = xml.document.depth;
                    match self.root.read_xml(&mut xml, &tag) {
                        Ok(()) => continue,
                        Err(stop) => (stop, depth),
                    }
                }
                Err(stop) => (stop, 0),
            };
            // The rows after one with a value of another type can be read.
            if let Stop::BadValue = stop
                && let Err(malformed) = xml.document.leave(depth)
            {
                stop = malformed;
            }
            let ends = matches!(stop, Stop::Malformed);
            self.fail(row, stop, document)?;
            if ends {
                return Ok(());
            }
        }
    }

    /// Ends the row that could not be read as the mode has it.
    fn fail(&mut self, row: usize, stop: Stop, document: &str) -> Result<()> {
        if self.mode.fail_fast {
            return exec_err!(
                "[MALFORMED_RECORD_IN_PARSING] Malformed records are detected in record parsing: {document}. Parse Mode: FAILFAST."
            );
        }
        if self.mode.drop || matches!(stop, Stop::Malformed) {
            self.root.truncate(row);
        }
        if self.mode.drop {
            return Ok(());
        }
        if let Stop::Malformed = stop {
            self.root.append(true);
        }
        self.root.write_corrupt_record(row, document);
        Ok(())
    }
}
