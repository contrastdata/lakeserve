//! Reads the lines of CSV files with the options of Spark's reader.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::compute::concat;
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion_common::cast::as_string_array;
use datafusion_common::{Result, exec_err, internal_err, not_impl_err};

use crate::scalar::csv::csv_reader::{CsvFormat, Lines, Record, Values, is_skipped, read_records};
use crate::scalar::csv::infer::{CsvType, InferOptions};
use crate::scalar::csv::options::{CsvFunction, validate_options};
use crate::scalar::text_columns::{Column, rows_to_batch};
use crate::scalar::text_format::{
    ReadMode, SchemaReader, TextFormats, TextOptions, has_variant, parse_ddl_schema,
};

/// The options that a read of CSV files sets. It is what workers receive.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CsvFileReader {
    options: TextOptions,
    session_timezone: Arc<str>,
}

impl CsvFileReader {
    /// Checks the options, whose names are those of Spark.
    pub fn try_new(options: Vec<(String, String)>, session_timezone: Arc<str>) -> Result<Self> {
        let options = TextOptions::new(options);
        validate_options(&options, CsvFunction::Read)?;
        options.check_text_of_files("CSV")?;
        let reader = Self {
            options,
            session_timezone,
        };
        reader.format()?;
        reader.formats()?;
        reader.multi_line()?;
        for flag in [
            "header",
            "enforceSchema",
            "columnPruning",
            "allowTruncatedRows",
        ] {
            reader.options.flag(flag, false)?;
        }
        InferOptions::try_new(&reader.options, &reader.session_timezone)?;
        Ok(reader)
    }

    pub fn options(&self) -> &[(String, String)] {
        self.options.entries()
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    /// Whether a quoted value can have line ends, so that a file is read from its start.
    pub fn multi_line(&self) -> Result<bool> {
        self.options.flag("multiLine", false)
    }

    /// What ends a line, or `None` for any of Java's line ends.
    pub fn line_separator(&self) -> Option<u8> {
        self.options.line_separator()
    }

    /// Whether the first record of a file has the names of the columns.
    pub fn has_header(&self) -> Result<bool> {
        self.options.flag("header", false)
    }

    /// Whether the columns get the types of their values, rather than STRING.
    pub fn infers_types(&self) -> Result<bool> {
        self.options.flag("inferSchema", false)
    }

    /// The first of `lines` that is a record.
    pub fn first_record<'a>(&self, lines: &'a StringArray) -> Result<Option<&'a str>> {
        let (format, multi_line) = (self.format()?, self.multi_line()?);
        let mut lines = lines.iter().flatten();
        Ok(lines.find(|line| !is_skipped(line, multi_line, &format)))
    }

    /// Checks the names in the header `line` against those of `schema`, unless the schema holds
    /// whatever the header says.
    pub fn check_header(&self, line: &str, schema: &Schema) -> Result<()> {
        if self.options.flag("enforceSchema", true)? {
            return Ok(());
        }
        let lines = StringArray::from_iter_values([line]);
        let mut lines = Lines::new(&lines, false);
        if let NextRecord::Values(header, _) = next_record(&self.format()?, &mut lines, false, true)
        {
            let mode = ReadMode::of_files(&self.options);
            let names = schema.fields().iter().map(|field| field.name().clone());
            let names: Vec<_> = names.filter(|n| n != &mode.corrupt_record).collect();
            check_header(&header, &names)?;
        }
        Ok(())
    }

    fn format(&self) -> Result<CsvFormat> {
        let mut format = CsvFormat::try_new(&self.options)?;
        format.doubled_quotes = true;
        Ok(format)
    }

    fn formats(&self) -> Result<TextFormats> {
        TextFormats::try_new(&self.options, &self.session_timezone)
    }

    /// Reads a file with the columns of `file_schema`, of which only those of `projection` are
    /// returned.
    pub fn rows(
        &self,
        file_schema: &SchemaRef,
        projection: &[usize],
        from_start: bool,
    ) -> Result<CsvRows> {
        let mode = ReadMode::of_files(&self.options);
        let schema = Arc::new(file_schema.project(projection)?);
        for field in schema.fields() {
            if has_variant(field.data_type()) {
                return not_impl_err!("the VARIANT column `{}` of CSV files", field.name());
            }
            if field.data_type().is_nested() {
                return exec_err!(
                    "[UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE] The CSV datasource doesn't support the column `{}` of the type {}.",
                    field.name(),
                    field.data_type()
                );
            }
        }
        // The column for malformed records is none of the file.
        let fields = file_schema.fields().iter().enumerate();
        let in_file: Vec<_> = fields
            .filter(|(_, field)| field.name() != &mode.corrupt_record)
            .collect();
        let mut fields: Vec<_> = in_file
            .iter()
            .map(|(index, _)| projection.iter().position(|column| column == index))
            .collect();
        // Spark does not look at the values that a query does not need.
        let strict = !self.options.flag("allowTruncatedRows", true)?;
        let has_all = strict
            || !self.options.flag("columnPruning", true)?
            || fields.iter().all(Option::is_some)
            || schema.column_with_name(&mode.corrupt_record).is_some();
        if !has_all {
            let needed = fields.iter().rposition(Option::is_some);
            fields.truncate(needed.map_or(0, |last| last + 1));
        }
        let header = match from_start && self.has_header()? {
            false => None,
            true if self.options.flag("enforceSchema", true)? => Some(None),
            true => Some(Some(
                in_file.iter().map(|(_, f)| f.name().clone()).collect(),
            )),
        };
        Ok(CsvRows {
            format: self.format()?,
            formats: self.formats()?,
            record: Record {
                fields,
                has_all,
                strict,
            },
            mode,
            schema,
            header,
            records: Records::new(self.multi_line()?, from_start),
        })
    }

    /// An empty schema, to which the lines of files are added.
    pub fn infer(&self) -> Result<CsvFileSchema> {
        Ok(CsvFileSchema {
            format: self.format()?,
            options: InferOptions::try_new(&self.options, &self.session_timezone)?,
            session_timezone: Arc::clone(&self.session_timezone),
            has_header: self.has_header()?,
            multi_line: self.multi_line()?,
            header: None,
            names: vec![],
            types: vec![],
        })
    }
}

/// The lines of a file as they come, batch by batch.
struct Records {
    multi_line: bool,
    /// Whether a byte order mark can come.
    at_start: bool,
    /// The lines of a record that has not ended.
    pending: Option<ArrayRef>,
}

impl Records {
    fn new(multi_line: bool, at_start: bool) -> Self {
        Self {
            multi_line,
            at_start,
            pending: None,
        }
    }

    /// Calls `read` with the next lines. It returns whether it has read all of them, which it has
    /// to with the last ones.
    fn read(
        &mut self,
        lines: &StringArray,
        mut read: impl FnMut(&mut Lines) -> Result<bool>,
    ) -> Result<()> {
        let unmarked = match std::mem::replace(&mut self.at_start, false) && !lines.is_empty() {
            true => lines.value(0).strip_prefix('\u{feff}').map(|first| {
                let rest = lines.iter().skip(1);
                StringArray::from_iter([Some(first)].into_iter().chain(rest))
            }),
            false => None,
        };
        let lines = unmarked.as_ref().unwrap_or(lines);
        let joined = self.pending.take();
        let joined = joined.map(|pending| concat(&[pending.as_ref(), lines]));
        let joined = joined.transpose()?;
        let lines = match &joined {
            Some(joined) => as_string_array(joined)?,
            None => lines,
        };
        let mut next = Lines::new(lines, self.multi_line);
        if !read(&mut next)? {
            self.pending = Some(Array::slice(lines, next.next, lines.len() - next.next));
        }
        Ok(())
    }

    fn is_pending(&self) -> bool {
        self.pending.is_some()
    }
}

/// The values of the next record, unless there is none or it does not end in `lines`.
enum NextRecord {
    /// The values, and the text of them all.
    Values(Vec<Option<String>>, String),
    None,
    Open,
}

fn next_record(format: &CsvFormat, lines: &mut Lines, multi_line: bool, last: bool) -> NextRecord {
    loop {
        let start = lines.next;
        let Some(line) = lines.first() else {
            return NextRecord::None;
        };
        if is_skipped(line, multi_line, format) {
            continue;
        }
        let mut values = Values::new(format, Some(line), lines);
        let (mut unquoted, mut texts) = (String::new(), vec![]);
        while let Some(text) = values.next(&mut unquoted) {
            texts.push((!format.is_null(text)).then(|| text.to_string()));
        }
        if values.open && !last {
            lines.next = start;
            return NextRecord::Open;
        }
        return NextRecord::Values(texts, lines.since(start));
    }
}

/// Reads the rows of one file, or of a part of it.
pub struct CsvRows {
    format: CsvFormat,
    formats: TextFormats,
    mode: ReadMode,
    record: Record,
    /// The columns that are read.
    schema: SchemaRef,
    /// The header that is still to come, and the names it must have.
    header: Option<Option<Vec<String>>>,
    records: Records,
}

impl CsvRows {
    /// Reads the next lines of the file.
    pub fn read(&mut self, lines: &StringArray) -> Result<RecordBatch> {
        self.read_lines(lines, false)
    }

    /// The rows that are left after the last line.
    pub fn finish(&mut self) -> Result<Option<RecordBatch>> {
        match self.records.is_pending() {
            true => Ok(Some(self.read_lines(&StringArray::new_null(0), true)?)),
            false => Ok(None),
        }
    }

    fn read_lines(&mut self, lines: &StringArray, last: bool) -> Result<RecordBatch> {
        let fields = DataType::Struct(self.schema.fields().clone());
        let Column::Struct(mut root) = Column::try_new(&fields, lines.len())? else {
            return internal_err!("the rows of files are structs");
        };
        root.set_corrupt_record(&self.mode.corrupt_record)?;
        let (format, header) = (&self.format, &mut self.header);
        let multi_line = self.records.multi_line;
        self.records.read(lines, |lines| {
            if let Some(names) = header {
                match next_record(format, lines, multi_line, last) {
                    NextRecord::Values(header, _) => {
                        if let Some(names) = names {
                            check_header(&header, names)?;
                        }
                    }
                    NextRecord::None => return Ok(true),
                    NextRecord::Open => return Ok(false),
                }
            }
            *header = None;
            let (record, formats, mode) = (&self.record, &self.formats, &self.mode);
            read_records(&mut root, lines, last, record, format, formats, mode)
        })?;
        rows_to_batch(&Column::Struct(root).finish()?, &self.schema)
    }
}

/// Checks the names in a file against those of its columns, as `enforceSchema` being `false` asks.
fn check_header(header: &[Option<String>], names: &[String]) -> Result<()> {
    let header: Vec<_> = header
        .iter()
        .map(|name| name.as_deref().unwrap_or(""))
        .collect();
    if header.len() != names.len() {
        return exec_err!(
            "Number of column in CSV header is not equal to number of fields in the schema:\n Header length: {}, schema size: {}",
            header.len(),
            names.len()
        );
    }
    let different = names.iter().zip(&header);
    let mut different =
        different.filter(|(name, found)| name.to_lowercase() != found.to_lowercase());
    match different.next() {
        Some((name, found)) => exec_err!(
            "CSV header does not conform to the schema.\n Header: {}\n Schema: {}\nExpected: {name} but found: {found}",
            header.join(", "),
            names.join(", ")
        ),
        None => Ok(()),
    }
}

/// The schema that CSV files have together: the names in the first header, and the types of the
/// values of all files by their position.
pub struct CsvFileSchema {
    format: CsvFormat,
    options: InferOptions,
    session_timezone: Arc<str>,
    has_header: bool,
    multi_line: bool,
    /// The text of the first header.
    header: Option<String>,
    names: Vec<String>,
    types: Vec<CsvType>,
}

/// Reads the types of one file, or of a part of it.
pub struct CsvFileTypes {
    schema: Arc<CsvFileSchema>,
    records: Records,
    /// Whether the next record is a header of whatever names.
    skips_header: bool,
    types: Vec<CsvType>,
    /// How many records are still to be read.
    limit: usize,
}

impl CsvFileSchema {
    /// Reads the names from the first lines of a file, and returns whether there are any.
    pub fn read_names(&mut self, lines: &StringArray) -> Result<bool> {
        let mut first = NextRecord::None;
        let mut records = Records::new(self.multi_line, true);
        records.read(lines, |lines| {
            first = next_record(&self.format, lines, self.multi_line, true);
            Ok(true)
        })?;
        let NextRecord::Values(values, text) = first else {
            return Ok(false);
        };
        self.names = column_names(&values, self.has_header);
        self.types = vec![CsvType::Null; self.names.len()];
        self.header = self.has_header.then_some(text);
        Ok(true)
    }

    /// Starts to read the types of a file, of which at most `limit` records are read.
    pub fn types_of(self: &Arc<Self>, from_start: bool, limit: usize) -> CsvFileTypes {
        CsvFileTypes {
            schema: Arc::clone(self),
            records: Records::new(self.multi_line, from_start),
            skips_header: self.has_header && self.multi_line && from_start,
            types: self.types.clone(),
            limit,
        }
    }

    /// The fields, whose types are those of `types` together, or STRING without any.
    pub fn finish(&self, types: &[CsvFileTypes]) -> Result<Fields> {
        let mut merged = self.types.clone();
        for file in types {
            for (merged, other) in merged.iter_mut().zip(&file.types) {
                *merged = merged.merge(*other);
            }
        }
        let fields = self.names.iter().zip(merged).map(|(name, t)| {
            let t = parse_ddl_schema(&t.ddl(), &self.session_timezone, SchemaReader::Csv)?;
            Ok(Field::new(name, t, true))
        });
        fields.collect()
    }
}

impl CsvFileTypes {
    /// Whether enough records are read.
    pub fn is_done(&self) -> bool {
        self.limit == 0
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    pub fn read(&mut self, lines: &StringArray) -> Result<()> {
        self.read_lines(lines, false)
    }

    pub fn finish(&mut self) -> Result<()> {
        match self.records.is_pending() {
            true => self.read_lines(&StringArray::new_null(0), true),
            false => Ok(()),
        }
    }

    fn read_lines(&mut self, lines: &StringArray, last: bool) -> Result<()> {
        let Self {
            schema,
            records,
            skips_header,
            types,
            limit,
        } = self;
        let (format, options) = (&schema.format, &schema.options);
        let mut unquoted = String::new();
        let mut before = types.clone();
        records.read(lines, |lines| {
            while *limit > 0 {
                let start = lines.next;
                let Some(line) = lines.first() else {
                    return Ok(true);
                };
                if is_skipped(line, schema.multi_line, format) {
                    continue;
                }
                if schema.multi_line {
                    before.clone_from(types);
                }
                // As in Spark, every line that is the same as the first header is one.
                if !schema.multi_line && schema.header.as_deref() == Some(line) {
                    continue;
                }
                let mut values = Values::new(format, Some(line), lines);
                let mut columns = types.iter_mut();
                while let Some(text) = values.next(&mut unquoted) {
                    match columns.next() {
                        Some(t) => *t = options.add(*t, text, format),
                        None if schema.multi_line => {}
                        None => break,
                    }
                }
                if values.open && !last {
                    types.clone_from(&before);
                    lines.next = start;
                    return Ok(false);
                }
                match std::mem::replace(skips_header, false) {
                    true => types.clone_from(&before),
                    false => *limit -= 1,
                }
            }
            Ok(true)
        })
    }
}

/// The names of the columns for the values of the first record, as in Spark's
/// `CSVUtils.makeSafeHeader`.
fn column_names(first: &[Option<String>], has_header: bool) -> Vec<String> {
    let lower: Vec<_> = first
        .iter()
        .map(|name| name.as_ref().map(|name| name.to_lowercase()))
        .collect();
    let names = first.iter().enumerate();
    names
        .map(|(index, name)| match name {
            Some(name) if has_header && !name.is_empty() => {
                let same = lower.iter().filter(|other| **other == lower[index]);
                match same.count() {
                    1 => name.clone(),
                    _ => format!("{name}{index}"),
                }
            }
            _ => format!("_c{index}"),
        })
        .collect()
}
