//! What planning derives of the schema of a scan's files, derived once for those that share it.

use std::sync::{Arc, OnceLock};

use datafusion::parquet::arrow::ARROW_SCHEMA_META_KEY;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::parquet::schema::types::SchemaDescPtr;

/// What planning derives of a file's schema, kept for the first file it plans. The files of a
/// table mostly have one schema, and deriving anything of the schema of many columns again for
/// each of many files takes longer than planning their parts.
pub(super) struct FirstSchema<T>(OnceLock<(FileSchema, Option<Arc<T>>)>);

impl<T> Default for FirstSchema<T> {
    fn default() -> Self {
        Self(OnceLock::new())
    }
}

impl<T> FirstSchema<T> {
    /// What `derive` gives for the file with metadata `footer`: that of the first file if this
    /// one has its schema.
    pub(super) fn get(
        &self,
        footer: &ParquetMetaData,
        derive: impl Fn() -> Option<T>,
    ) -> Option<Arc<T>> {
        let (schema, derived) = self
            .0
            .get_or_init(|| (FileSchema::of(footer), derive().map(Arc::new)));
        if schema.is_of(footer) {
            derived.clone()
        } else {
            derive().map(Arc::new)
        }
    }
}

/// What the Arrow schema of a file derives from.
struct FileSchema {
    parquet: SchemaDescPtr,
    /// The Arrow schema that the file's writer embedded in it.
    embedded: Option<String>,
}

impl FileSchema {
    fn of(footer: &ParquetMetaData) -> Self {
        Self {
            parquet: footer.file_metadata().schema_descr_ptr(),
            embedded: embedded(footer).map(str::to_string),
        }
    }

    fn is_of(&self, footer: &ParquetMetaData) -> bool {
        let parquet = footer.file_metadata().schema_descr_ptr();
        (Arc::ptr_eq(&self.parquet, &parquet)
            || self.parquet.root_schema() == parquet.root_schema())
            && self.embedded.as_deref() == embedded(footer)
    }
}

fn embedded(footer: &ParquetMetaData) -> Option<&str> {
    footer
        .file_metadata()
        .key_value_metadata()?
        .iter()
        .find(|entry| entry.key == ARROW_SCHEMA_META_KEY)?
        .value
        .as_deref()
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::cell::Cell;

    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::Schema;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::arrow::arrow_writer::ArrowWriterOptions;

    use super::*;

    fn footer(column: &str, values: ArrayRef, embed: bool) -> Arc<ParquetMetaData> {
        let batch = RecordBatch::try_from_iter([(column, values)]).unwrap();
        let options = ArrowWriterOptions::new().with_skip_arrow_metadata(!embed);
        let mut writer =
            ArrowWriter::try_new_with_options(vec![], batch.schema(), options).unwrap();
        writer.write(&batch).unwrap();
        Arc::new(writer.finish().unwrap())
    }

    #[test]
    fn files_of_the_first_schema_share_what_is_derived_of_it() {
        let numbers = || Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef;
        let first = FirstSchema::<String>::default();
        let derivations = Cell::new(0);
        let get = |footer: &ParquetMetaData| {
            first
                .get(footer, || {
                    derivations.set(derivations.get() + 1);
                    let schema = footer.file_metadata().schema_descr();
                    Some(format!("{} {}", schema.column(0).name(), derivations.get()))
                })
                .unwrap()
        };
        assert_eq!(*get(&footer("a", numbers(), false)), "a 1");
        let longer = Arc::new(Int64Array::from_iter_values(0..100));
        assert_eq!(*get(&footer("a", longer, false)), "a 1");

        // Files of another schema derive their own, and leave the first's.
        assert_eq!(*get(&footer("b", numbers(), false)), "b 2");
        let strings = Arc::new(StringArray::from(vec!["x"]));
        assert_eq!(*get(&footer("a", strings, false)), "a 3");
        assert_eq!(*get(&footer("a", numbers(), true)), "a 4");
        assert_eq!(*get(&footer("a", numbers(), false)), "a 1");
    }

    #[test]
    fn nothing_derived_of_the_first_schema_is_nothing_for_its_files_only() {
        let first = FirstSchema::<Schema>::default();
        let a = footer("a", Arc::new(Int64Array::from(vec![1])), false);
        let b = footer("b", Arc::new(Int64Array::from(vec![1])), false);
        assert!(first.get(&a, || None).is_none());
        assert!(first.get(&a, || Some(Schema::empty())).is_none());
        assert!(first.get(&b, || Some(Schema::empty())).is_some());
    }
}
