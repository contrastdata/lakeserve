//! The formats whose files are read line by line with the options of Spark's readers.

use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion_common::{Result, exec_err};

use crate::scalar::csv::{CsvFileReader, CsvRows};
use crate::scalar::json::{JsonFileReader, JsonRows};

/// How files of a format are read: the options that a read sets, by their names in Spark.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TextFileReader {
    Csv(CsvFileReader),
    Json(JsonFileReader),
}

/// Reads the rows of one file, or of a part of it.
pub enum TextFileRows {
    Csv(Box<CsvRows>),
    Json(JsonRows),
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
            _ => return exec_err!("files of the format {format} are not read as text"),
        })
    }

    pub fn format(&self) -> &'static str {
        match self {
            Self::Csv(_) => "csv",
            Self::Json(_) => "json",
        }
    }

    pub fn options(&self) -> &[(String, String)] {
        match self {
            Self::Csv(reader) => reader.options(),
            Self::Json(reader) => reader.options(),
        }
    }

    pub fn session_timezone(&self) -> &str {
        match self {
            Self::Csv(reader) => reader.session_timezone(),
            Self::Json(reader) => reader.session_timezone(),
        }
    }

    /// Whether a file is one text, rather than one in each line.
    pub fn whole_text(&self) -> Result<bool> {
        match self {
            Self::Csv(_) => Ok(false),
            Self::Json(reader) => reader.multi_line(),
        }
    }

    /// Whether a part of a file can be read without what is before it.
    pub fn can_split(&self) -> Result<bool> {
        Ok(!match self {
            Self::Csv(reader) => reader.multi_line()?,
            Self::Json(reader) => reader.multi_line()?,
        })
    }

    /// What ends a line, or `None` for any of Java's line ends.
    pub fn line_separator(&self) -> Option<u8> {
        match self {
            Self::Csv(reader) => reader.line_separator(),
            Self::Json(reader) => reader.line_separator(),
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
        })
    }
}

impl TextFileRows {
    /// Reads the next texts of the file. A text has no row, one or many.
    pub fn read(&mut self, texts: &StringArray) -> Result<RecordBatch> {
        match self {
            Self::Csv(rows) => rows.read(texts),
            Self::Json(rows) => rows.read(texts),
        }
    }

    /// The rows that are left after the last text.
    pub fn finish(&mut self) -> Result<Option<RecordBatch>> {
        match self {
            Self::Csv(rows) => rows.finish(),
            Self::Json(_) => Ok(None),
        }
    }
}
