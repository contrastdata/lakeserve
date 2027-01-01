//! The formats whose files are read and written line by line with Spark's options.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch, StringArray, StructArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, SchemaRef};
use datafusion_common::{Result, exec_err, plan_err};
use lakeserve_common_datafusion::type_name::spark_field_type_to_string;

use crate::scalar::csv::{CsvFileReader, CsvFunction, CsvRows, CsvWriter, SparkToCsvOptions};
use crate::scalar::json::{JsonFileReader, JsonRows, ToJsonOptions, json_writer};
use crate::scalar::text_format::TextOptions;
use crate::scalar::xml::{XmlFileReader, XmlRows};

/// How files of a format are read: the options that a read sets, by their names in Spark.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TextFileReader {
    Csv(CsvFileReader),
    Json(JsonFileReader),
    Xml(XmlFileReader),
}

/// Learns the types of the columns of files from their texts.
pub trait TextTypes: Send + 'static {
    /// How many rows are still to be read.
    fn limit(&self) -> usize;

    fn read(&mut self, texts: &StringArray) -> Result<()>;

    /// Tells that there are no more texts.
    fn finish(&mut self) -> Result<()>;
}

/// Reads the rows of one file, or of a part of it.
pub enum TextFileRows {
    Csv(Box<CsvRows>),
    Json(JsonRows),
    Xml(XmlRows),
}

impl TextFileReader {
    /// Reads files of the format that [`Self::format`] names.
    pub fn try_new(
        format: &str,
        options: Vec<(String, String)>,
        session_timezone: Arc<str>,
    ) -> Result<Self> {
        Ok(match format {
            "csv" => Self::Csv(CsvFileReader::try_new(options, session_timezone)?),
            "json" => Self::Json(JsonFileReader::try_new(options, session_timezone)?),
            "xml" => Self::Xml(XmlFileReader::try_new(options, session_timezone)?),
            _ => return exec_err!("files of the format {format} are not read as text"),
        })
    }

    pub fn format(&self) -> &'static str {
        match self {
            Self::Csv(_) => "csv",
            Self::Json(_) => "json",
            Self::Xml(_) => "xml",
        }
    }

    pub fn options(&self) -> &[(String, String)] {
        match self {
            Self::Csv(reader) => reader.options(),
            Self::Json(reader) => reader.options(),
            Self::Xml(reader) => reader.options(),
        }
    }

    pub fn session_timezone(&self) -> &str {
        match self {
            Self::Csv(reader) => reader.session_timezone(),
            Self::Json(reader) => reader.session_timezone(),
            Self::Xml(reader) => reader.session_timezone(),
        }
    }

    /// Whether a file is one text, rather than one in each line.
    pub fn whole_text(&self) -> Result<bool> {
        match self {
            Self::Csv(_) => Ok(false),
            Self::Json(reader) => reader.multi_line(),
            Self::Xml(reader) => reader.multi_line(),
        }
    }

    /// Whether a part of a file can be read without what is before it.
    pub fn can_split(&self) -> Result<bool> {
        let multi_line = match self {
            Self::Csv(reader) => reader.multi_line()?,
            Self::Json(reader) => reader.multi_line()?,
            Self::Xml(reader) => reader.multi_line()?,
        };
        let is_byte = |separator: &str| separator.len() == 1;
        Ok(!multi_line && self.line_separator().is_none_or(is_byte))
    }

    /// What ends a line, or `None` for any of Java's line ends.
    pub fn line_separator(&self) -> Option<&str> {
        match self {
            Self::Csv(reader) => reader.line_separator(),
            Self::Json(reader) => reader.line_separator(),
            Self::Xml(_) => None,
        }
    }

    /// Reads a file with the columns of `file_schema`, of which only those of `projection` are
    /// returned.
    pub fn rows(
        &self,
        file_schema: &SchemaRef,
        projection: &[usize],
        from_start: bool,
    ) -> Result<TextFileRows> {
        Ok(match self {
            Self::Csv(reader) => TextFileRows::Csv(Box::new(reader.rows(
                file_schema,
                projection,
                from_start,
            )?)),
            Self::Json(reader) => {
                let schema = Arc::new(file_schema.project(projection)?);
                TextFileRows::Json(reader.rows(schema)?)
            }
            Self::Xml(reader) => {
                let schema = Arc::new(file_schema.project(projection)?);
                TextFileRows::Xml(reader.rows(schema)?)
            }
        })
    }
}

impl TextFileRows {
    /// Reads the next texts of the file. A text has no row, one or many.
    pub fn read(&mut self, texts: &StringArray) -> Result<RecordBatch> {
        match self {
            Self::Csv(rows) => rows.read(texts),
            Self::Json(rows) => rows.read(texts),
            Self::Xml(rows) => rows.read(texts),
        }
    }

    /// The rows that are left after the last text.
    pub fn finish(&mut self) -> Result<Option<RecordBatch>> {
        match self {
            Self::Csv(rows) => rows.finish(),
            Self::Json(_) | Self::Xml(_) => Ok(None),
        }
    }
}

/// How files of a format are written: the options of a write, by their names in Spark.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TextFileWriter {
    format: WrittenFormat,
    options: TextOptions,
    session_timezone: Arc<str>,
    line_separator: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum WrittenFormat {
    /// The values of the only column.
    Text,
    Csv {
        options: SparkToCsvOptions,
        header: bool,
    },
    Json(ToJsonOptions),
}

impl TextFileWriter {
    /// Writes files of the format that [`Self::format`] names.
    pub fn try_new(
        format: &str,
        options: Vec<(String, String)>,
        session_timezone: Arc<str>,
    ) -> Result<Self> {
        let options = TextOptions::new(options);
        let format = match format {
            "text" => WrittenFormat::Text,
            "csv" => WrittenFormat::Csv {
                options: SparkToCsvOptions::try_new(&options, CsvFunction::To)?,
                header: options.flag("header", false)?,
            },
            "json" => {
                let to_json = ToJsonOptions::try_new(&options)?;
                WrittenFormat::Json(to_json.or_timezone(&session_timezone))
            }
            _ => return exec_err!("files of the format {format} are not written as text"),
        };
        options.check_encoding_of_files()?;
        let line_separator = options.get("lineSep").unwrap_or("\n").to_string();
        if line_separator.is_empty() {
            return exec_err!("requirement failed: 'lineSep' cannot be an empty string.");
        }
        Ok(Self {
            format,
            options,
            session_timezone,
            line_separator,
        })
    }

    pub fn format(&self) -> &'static str {
        match self.format {
            WrittenFormat::Text => "text",
            WrittenFormat::Csv { .. } => "csv",
            WrittenFormat::Json(_) => "json",
        }
    }

    pub fn options(&self) -> &[(String, String)] {
        self.options.entries()
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    /// Checks that the columns can be written.
    pub fn check_columns(&self, fields: &[FieldRef]) -> Result<()> {
        match self.format {
            WrittenFormat::Text => match fields {
                [field] if field.data_type().is_string() => Ok(()),
                [_] => plan_err!("the column of a text file is a string"),
                _ => plan_err!(
                    "Text data source supports only a single column, and you have {} columns.",
                    fields.len()
                ),
            },
            WrittenFormat::Csv { .. } => match fields.iter().find(|f| f.data_type().is_nested()) {
                Some(field) => plan_err!(
                    "[UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE] The CSV datasource doesn't support the column `{}` of the type \"{}\".",
                    field.name(),
                    spark_field_type_to_string(field)?.to_uppercase()
                ),
                None => Ok(()),
            },
            WrittenFormat::Json(_) => Ok(()),
        }
    }

    /// The text of rows, which begins with the header if they are the first of a file. `fields`
    /// are those of the columns, with the types that Spark has for them.
    pub fn write(&self, rows: &RecordBatch, fields: &Fields, start: bool) -> Result<String> {
        let mut text = String::new();
        match &self.format {
            WrittenFormat::Text => {
                let values = cast(rows.column(0), &DataType::Utf8View)?;
                for value in values.as_string_view() {
                    text.push_str(value.unwrap_or_default());
                    text.push_str(&self.line_separator);
                }
            }
            WrittenFormat::Csv { options, header } => {
                if *header && start {
                    options.push_row(fields.iter().map(|field| field.name().as_str()), &mut text);
                    text.push_str(&self.line_separator);
                }
                let rows = StructArray::try_new(fields.clone(), rows.columns().to_vec(), None)?;
                let mut writer = CsvWriter::try_new(&rows, options, &self.session_timezone)?;
                for row in 0..rows.len() {
                    let before = text.len();
                    writer.write(row, &mut text)?;
                    // As in Spark, a row without any text has no line.
                    if text.len() > before {
                        text.push_str(&self.line_separator);
                    }
                }
            }
            WrittenFormat::Json(options) => {
                let rows = StructArray::try_new(fields.clone(), rows.columns().to_vec(), None)?;
                let field = Field::new("", rows.data_type().clone(), false);
                let length = rows.len();
                let rows: ArrayRef = Arc::new(rows);
                let writer = json_writer(&rows, &field, options, 0)?;
                for row in 0..length {
                    writer.write(row, &mut text)?;
                    text.push_str(&self.line_separator);
                }
            }
        }
        Ok(text)
    }
}
