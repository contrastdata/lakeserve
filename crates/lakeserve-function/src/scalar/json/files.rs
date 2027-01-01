//! Reads the texts of JSON files, lines or whole documents, with all options of Spark's reader.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Fields, SchemaRef};
use datafusion_common::{Result, internal_err, not_impl_err};

use crate::scalar::json::infer::{InferOptions, RowInference};
use crate::scalar::json::json_reader::{Scanner, Syntax, read_rows};
use crate::scalar::text_columns::rows_to_batch;
use crate::scalar::text_files::TextTypes;
use crate::scalar::text_format::{
    ReadMode, SchemaReader, TextFormats, TextOptions, has_variant, parse_ddl_schema,
};

/// The options that a read of JSON files sets. It is what workers receive.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct JsonFileReader {
    options: TextOptions,
    session_timezone: Arc<str>,
}

impl JsonFileReader {
    /// Checks the options, whose names are those of Spark.
    pub fn try_new(options: Vec<(String, String)>, session_timezone: Arc<str>) -> Result<Self> {
        let options = TextOptions::new(options);
        options.check_encoding_of_files()?;
        let reader = Self {
            options,
            session_timezone,
        };
        reader.syntax()?;
        reader.formats()?;
        reader.multi_line()?;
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
        self.options.flag("multiLine", false)
    }

    /// What ends a line, or `None` for any of Java's line ends.
    pub fn line_separator(&self) -> Option<&str> {
        self.options.line_separator()
    }

    fn syntax(&self) -> Result<Syntax> {
        let mut syntax = Syntax::try_new(&self.options)?;
        syntax.exact = true;
        Ok(syntax)
    }

    fn formats(&self) -> Result<TextFormats> {
        TextFormats::try_new(&self.options, &self.session_timezone)
    }

    /// Reads the texts of a file into the rows of a schema.
    pub fn rows(&self, schema: SchemaRef) -> Result<JsonRows> {
        if let Some(field) = schema.fields().iter().find(|f| has_variant(f.data_type())) {
            return not_impl_err!("the VARIANT column `{}` of JSON files", field.name());
        }
        Ok(JsonRows {
            syntax: self.syntax()?,
            formats: self.formats()?,
            mode: ReadMode::of_files(&self.options),
            schema,
        })
    }

    /// Reads the schema of files from their texts.
    pub fn infer(&self) -> Result<JsonFileSchema> {
        Ok(JsonFileSchema {
            syntax: self.syntax()?,
            options: InferOptions::try_new(&self.options, &self.session_timezone)?,
            mode: ReadMode::of_files(&self.options),
            session_timezone: Arc::clone(&self.session_timezone),
        })
    }
}

/// Reads the rows of one file, or of a part of it.
pub struct JsonRows {
    syntax: Syntax,
    formats: TextFormats,
    mode: ReadMode,
    /// The columns that are read.
    schema: SchemaRef,
}

impl JsonRows {
    /// Reads texts into rows. A text has no row, one or many.
    pub fn read(&self, texts: &StringArray) -> Result<RecordBatch> {
        let rows: ArrayRef = read_rows(
            texts.iter().map(Option::unwrap_or_default),
            self.schema.fields(),
            self.syntax,
            &self.formats,
            &self.mode,
        )?;
        rows_to_batch(&rows, &self.schema)
    }
}

/// How the schema of JSON files follows from their texts.
pub struct JsonFileSchema {
    syntax: Syntax,
    options: InferOptions,
    mode: ReadMode,
    session_timezone: Arc<str>,
}

/// The types of the rows of a file, or of a part of it.
pub struct JsonFileTypes {
    schema: Arc<JsonFileSchema>,
    rows: RowInference,
    /// How many texts are still to be read.
    limit: usize,
}

impl JsonFileSchema {
    /// Starts to read the types of a file, of which at most `limit` texts are read.
    pub fn types_of(self: &Arc<Self>, limit: usize) -> JsonFileTypes {
        JsonFileTypes {
            schema: Arc::clone(self),
            rows: RowInference::new(),
            limit,
        }
    }

    /// The fields that all rows have together.
    pub fn finish(&self, types: Vec<JsonFileTypes>) -> Result<Fields> {
        let mut rows = RowInference::new();
        for types in types {
            rows.merge(types.rows);
        }
        let Some(ddl) = rows.ddl(&self.options) else {
            return Ok(Fields::empty());
        };
        match parse_ddl_schema(&ddl, &self.session_timezone, SchemaReader::Json)? {
            DataType::Struct(fields) => Ok(fields),
            other => internal_err!("the rows of JSON files are of the type {other}"),
        }
    }
}

impl TextTypes for JsonFileTypes {
    fn limit(&self) -> usize {
        self.limit
    }

    fn read(&mut self, texts: &StringArray) -> Result<()> {
        let JsonFileSchema {
            syntax,
            options,
            mode,
            ..
        } = self.schema.as_ref();
        for text in texts.iter().flatten().take(self.limit) {
            let mut json = Scanner::new(text, *syntax);
            self.rows.add(&mut json, text, options, mode)?;
        }
        self.limit = self.limit.saturating_sub(texts.len());
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Schema;

    use super::*;

    const BAD: [&str; 9] = [
        r#"{"a": 1, "b": "x"}"#,
        r#"{"a": "q", "b": "y"}"#,
        r#"{"a": 3, "b": "#,
        "",
        r#"[{"a": 4, "b": "z"}, {"a": 5}]"#,
        r#""str""#,
        "null",
        "[]",
        r#"{"a": 6, "b": {"c":  1.50}} trailing"#,
    ];

    fn reader(options: &[(&str, &str)]) -> Result<JsonFileReader> {
        let options = options.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        JsonFileReader::try_new(options.collect(), Arc::from("UTC"))
    }

    fn inferred(options: &[(&str, &str)], texts: &[&str]) -> Result<String> {
        let schema = Arc::new(reader(options)?.infer()?);
        // Each text on its own, as if each were in another part of the files.
        let mut rows = RowInference::new();
        for text in texts {
            let mut types = schema.types_of(1);
            types.read(&StringArray::from_iter_values([text]))?;
            rows.merge(types.rows);
        }
        Ok(rows.ddl(&schema.options).unwrap_or_default())
    }

    fn rows(options: &[(&str, &str)], schema: &str, texts: &[&str]) -> Result<Vec<String>> {
        let DataType::Struct(fields) = parse_ddl_schema(schema, "UTC", SchemaReader::Json)? else {
            return internal_err!("{schema}");
        };
        let texts = StringArray::from_iter_values(texts);
        let batch = reader(options)?
            .rows(Arc::new(Schema::new(fields)))?
            .read(&texts)?;
        let columns = batch.columns().iter();
        let columns: Vec<_> = columns
            .map(|column| {
                let options = datafusion::arrow::util::display::FormatOptions::default();
                let options = options.with_null("NULL");
                let column = column.as_ref();
                datafusion::arrow::util::display::ArrayFormatter::try_new(column, &options)
                    .map(|values| (0..column.len()).map(move |row| values.value(row).to_string()))
                    .map(Iterator::collect::<Vec<_>>)
            })
            .collect::<std::result::Result<_, _>>()?;
        let row = |row: usize| columns.iter().map(move |column| column[row].as_str());
        let rows = (0..batch.num_rows()).map(|at| row(at).collect::<Vec<_>>().join("|"));
        Ok(rows.collect())
    }

    /// The rows of Spark 4.1.1.
    #[test]
    fn malformed_lines_are_read_by_the_mode() -> Result<()> {
        let schema = "a INT, b STRING";
        let all = ["1|x", "NULL|y", "NULL|NULL", "4|z", "5|NULL"];
        let all = [&all[..], &["NULL|NULL", "NULL|NULL", r#"6|{"c":  1.50}"#]].concat();
        assert_eq!(rows(&[], schema, &BAD)?, all);
        assert_eq!(rows(&[("mode", "whatever")], schema, &BAD)?, all);
        assert_eq!(
            rows(&[("mode", "dropmalformed")], schema, &BAD)?,
            ["1|x", "4|z", "5|NULL", r#"6|{"c":  1.50}"#]
        );
        let failed = rows(&[("mode", "FAILFAST")], schema, &BAD);
        assert!(failed.is_err_and(|e| e.to_string().contains("MALFORMED_RECORD_IN_PARSING")));
        assert_eq!(
            rows(
                &[("columnNameOfCorruptRecord", "cr")],
                "a INT, cr STRING",
                &BAD
            )?,
            [
                "1|NULL",
                r#"NULL|{"a": "q", "b": "y"}"#,
                r#"NULL|{"a": 3, "b": "#,
                "4|NULL",
                "5|NULL",
                r#"NULL|"str""#,
                "NULL|null",
                "6|NULL",
            ]
        );
        Ok(())
    }

    /// The rows of Spark 4.1.1.
    #[test]
    fn a_line_with_an_array_has_a_row_for_each_element() -> Result<()> {
        let texts = [
            r#"[1, {"a": 1}]"#,
            r#"[{"a": 1}, {"a": "q"}, {"a": 3}]"#,
            r#"[{"a": 1}, {"a": "#,
            r#"[[{"a": 7}]]"#,
            "{}",
            r#"{"a": 1, "a": 2}"#,
        ];
        let schema = "a INT, _corrupt_record STRING";
        let bad = |row: &str, text: usize| format!("{row}|{}", texts[text]);
        assert_eq!(
            rows(&[], schema, &texts)?,
            [
                bad("NULL", 0),
                bad("1", 1),
                bad("NULL", 1),
                bad("3", 1),
                bad("NULL", 2),
                bad("NULL", 3),
                "NULL|NULL".to_string(),
                "2|NULL".to_string(),
            ]
        );
        assert_eq!(
            rows(&[("mode", "DROPMALFORMED")], "a INT", &texts)?,
            ["NULL", "2"]
        );
        // The rows are counted without their fields.
        let texts = StringArray::from_iter_values(texts);
        let batch = reader(&[])?.rows(Arc::new(Schema::empty()))?.read(&texts)?;
        assert_eq!(batch.num_rows(), 8);
        Ok(())
    }

    /// The schemas of Spark 4.1.1.
    #[test]
    fn the_schema_is_that_of_all_rows() -> Result<()> {
        assert_eq!(
            inferred(&[], &BAD)?,
            "STRUCT<_corrupt_record: STRING, a: STRING, b: STRING>"
        );
        assert_eq!(
            inferred(&[("columnNameOfCorruptRecord", "cr")], &BAD)?,
            "STRUCT<a: STRING, b: STRING, cr: STRING>"
        );
        assert_eq!(
            inferred(&[("mode", "DROPMALFORMED")], &BAD)?,
            "STRUCT<a: STRING, b: STRING>"
        );
        assert!(inferred(&[("mode", "FAILFAST")], &BAD).is_err());
        assert_eq!(inferred(&[], &["", "null", "[]"])?, "");
        let all = concat!(
            r#"{"a": "1.5", "b": "1,234", "c": 1e3, "d": 12345678901234567890, "e": {}, "#,
            r#""f": [], "g": null, "h": [null], "i": [{}], "j": {"k": null}}"#
        );
        assert_eq!(
            inferred(&[], &[all])?,
            "STRUCT<a: STRING, b: STRING, c: DOUBLE, d: DECIMAL(20,0), f: ARRAY<STRING>, \
             g: STRING, h: ARRAY<STRING>, j: STRUCT<k: STRING>>"
        );
        assert_eq!(
            inferred(&[("dropFieldIfAllNull", "true")], &[all])?,
            "STRUCT<a: STRING, b: STRING, c: DOUBLE, d: DECIMAL(20,0)>"
        );
        assert!(inferred(&[("prefersDecimal", "true")], &[all]).is_err());
        assert_eq!(
            inferred(
                &[("prefersDecimal", "true"), ("primitivesAsString", "true")],
                &[all]
            )?,
            "STRUCT<a: DECIMAL(2,1), b: DECIMAL(4,0), c: STRING, d: STRING, f: ARRAY<STRING>, \
             g: STRING, h: ARRAY<STRING>, j: STRUCT<k: STRING>>"
        );
        Ok(())
    }

    /// The rows of Spark 4.1.1.
    #[test]
    fn options_allow_what_is_not_json() -> Result<()> {
        let texts = [
            "{'a': 1, b: 'x'}",
            "/* c */ {\"a\": 007, \"b\": \"q\\w\"} // end",
            "{\"a\": NaN, \"b\": \"t\tt\"}",
        ];
        let schema = "a DOUBLE, b STRING";
        assert_eq!(rows(&[], schema, &texts)?, ["NULL|NULL"; 3]);
        let options = [
            ("allowUnquotedFieldNames", "true"),
            ("allowComments", "true"),
            ("allowNumericLeadingZeros", "true"),
            ("allowBackslashEscapingAnyCharacter", "true"),
            ("allowUnquotedControlChars", "true"),
        ];
        assert_eq!(
            rows(&options, schema, &texts)?,
            ["1.0|x", "7.0|qw", "NaN|t\tt"]
        );
        let options = [&options[..], &[("allowSingleQuotes", "false")]].concat();
        let options = [&options[..], &[("allowNonNumericNumbers", "false")]].concat();
        assert_eq!(
            rows(&options, schema, &texts)?,
            ["NULL|NULL", "7.0|qw", "NULL|NULL"]
        );
        // A number is a string as it is written.
        assert_eq!(
            rows(
                &[("allowNumericLeadingZeros", "true")],
                "a INT, b STRING, c STRING",
                &[r#"{"a": -007, "b": -007, "c": 1.10}"#]
            )?,
            ["-7|-007|1.10"]
        );
        assert!(reader(&[("allowComments", "maybe")]).is_err());
        assert!(reader(&[("encoding", "UTF-16")]).is_err());
        assert!(reader(&[("lineSep", "||")])?.line_separator() == Some("||"));
        Ok(())
    }
}
