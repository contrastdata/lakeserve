//! Reads the texts of XML files, whole documents or one in each line, with the options of Spark's
//! reader.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Fields, SchemaRef};
use datafusion_common::{Result, internal_err, not_impl_err, plan_err};

use crate::scalar::text_columns::rows_to_batch;
use crate::scalar::text_files::TextTypes;
use crate::scalar::text_format::{
    ReadMode, SchemaReader, TextFormats, TextOptions, has_variant, parse_ddl_schema,
};
use crate::scalar::xml::from_xml::check_schema;
use crate::scalar::xml::infer::{InferOptions, Inference, formats, infer_rows, merge};
use crate::scalar::xml::xml_reader::{Rows, XmlFormat};
use crate::schema_inference::InferredType;

/// The options that a read of XML files sets. It is what workers receive.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct XmlFileReader {
    options: TextOptions,
    session_timezone: Arc<str>,
}

impl XmlFileReader {
    /// Checks the options, whose names are those of Spark.
    pub fn try_new(options: Vec<(String, String)>, session_timezone: Arc<str>) -> Result<Self> {
        let options = TextOptions::new(options);
        options.check_encoding_of_files()?;
        let reader = Self {
            options,
            session_timezone,
        };
        reader.row_tag()?;
        reader.multi_line()?;
        reader.format()?;
        reader.formats()?;
        InferOptions::try_new(&reader.options, &reader.session_timezone)?;
        Ok(reader)
    }

    pub fn options(&self) -> &[(String, String)] {
        self.options.entries()
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    /// Whether a file is one document, rather than one in each line.
    pub fn multi_line(&self) -> Result<bool> {
        self.options.flag("multiLine", true)
    }

    /// The name of the elements that are rows. A document in a line is one row, whatever its name.
    fn row_tag(&self) -> Result<Option<String>> {
        let Some(row_tag) = self.options.get("rowTag").map(str::trim) else {
            return plan_err!(
                "[XML_ROW_TAG_MISSING] `rowTag` option is required for reading/writing files in XML format. SQLSTATE: 42KDF"
            );
        };
        if row_tag.is_empty() {
            return plan_err!("requirement failed: 'rowTag' option should not be an empty string.");
        }
        if row_tag.starts_with('<') || row_tag.ends_with('>') {
            return plan_err!("requirement failed: 'rowTag' should not include angle brackets");
        }
        Ok(self.multi_line()?.then(|| row_tag.to_string()))
    }

    fn format(&self) -> Result<XmlFormat> {
        XmlFormat::try_new(&self.options)
    }

    fn formats(&self) -> Result<TextFormats> {
        formats(&self.options, &self.session_timezone)
    }

    /// Reads the texts of a file into the rows of a schema.
    pub fn rows(&self, schema: SchemaRef) -> Result<XmlRows> {
        for field in schema.fields() {
            if has_variant(field.data_type()) {
                return not_impl_err!("the VARIANT column `{}` of XML files", field.name());
            }
            check_schema(field.data_type())?;
        }
        Ok(XmlRows {
            row_tag: self.row_tag()?,
            format: self.format()?,
            formats: self.formats()?,
            mode: ReadMode::of_files(&self.options),
            schema,
        })
    }

    /// Reads the schema of files from their texts.
    pub fn infer(&self) -> Result<XmlFileSchema> {
        Ok(XmlFileSchema {
            row_tag: self.row_tag()?,
            format: self.format()?,
            options: InferOptions::try_new(&self.options, &self.session_timezone)?,
            mode: ReadMode::of_files(&self.options),
            session_timezone: Arc::clone(&self.session_timezone),
        })
    }
}

/// Reads the rows of one file, or of a part of it.
pub struct XmlRows {
    row_tag: Option<String>,
    format: XmlFormat,
    formats: TextFormats,
    mode: ReadMode,
    /// The columns that are read.
    schema: SchemaRef,
}

impl XmlRows {
    /// Reads texts into rows. A text has no row, one or many.
    pub fn read(&self, texts: &StringArray) -> Result<RecordBatch> {
        let data_type = DataType::Struct(self.schema.fields().clone());
        let mut rows = Rows::try_new(
            &data_type,
            texts.len(),
            &self.format,
            &self.formats,
            &self.mode,
        )?;
        for text in texts.iter().map(Option::unwrap_or_default) {
            match &self.row_tag {
                Some(row_tag) => rows.read_rows(text, row_tag)?,
                None => rows.read_root(text)?,
            }
        }
        let rows: ArrayRef = rows.finish()?;
        rows_to_batch(&rows, &self.schema)
    }
}

/// How the schema of XML files follows from their texts.
pub struct XmlFileSchema {
    row_tag: Option<String>,
    format: XmlFormat,
    options: InferOptions,
    mode: ReadMode,
    session_timezone: Arc<str>,
}

/// The types of the rows of a file, or of a part of it.
pub struct XmlFileTypes {
    schema: Arc<XmlFileSchema>,
    /// Always a struct.
    row: InferredType,
    /// How many texts are still to be read.
    limit: usize,
}

impl XmlFileSchema {
    /// Starts to read the types of a file, of which at most `limit` texts are read.
    pub fn types_of(self: &Arc<Self>, limit: usize) -> XmlFileTypes {
        XmlFileTypes {
            schema: Arc::clone(self),
            row: InferredType::Struct(vec![]),
            limit,
        }
    }

    /// The fields that all rows have together.
    pub fn finish(&self, types: Vec<XmlFileTypes>) -> Result<Fields> {
        let rows = types.into_iter().map(|types| types.row);
        let row = rows.fold(InferredType::Struct(vec![]), |row, other| {
            merge(row, other, &self.format.value_tag)
        });
        let Some(ddl) = row.ddl(false) else {
            return Ok(Fields::empty());
        };
        match parse_ddl_schema(&ddl, &self.session_timezone, SchemaReader::Xml)? {
            DataType::Struct(fields) => Ok(fields),
            other => internal_err!("the rows of XML files are of the type {other}"),
        }
    }
}

impl TextTypes for XmlFileTypes {
    fn limit(&self) -> usize {
        self.limit
    }

    fn read(&mut self, texts: &StringArray) -> Result<()> {
        let schema = self.schema.as_ref();
        let inference = Inference {
            format: &schema.format,
            options: &schema.options,
        };
        let value_tag = &schema.format.value_tag;
        let row = &mut self.row;
        for text in texts.iter().flatten().take(self.limit) {
            let add = |other| {
                let so_far = std::mem::replace(row, InferredType::Null);
                *row = merge(so_far, other, value_tag);
            };
            infer_rows(
                &inference,
                text,
                schema.row_tag.as_deref(),
                add,
                &schema.mode,
            )?;
        }
        self.limit = self.limit.saturating_sub(texts.len());
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        Ok(())
    }
}
