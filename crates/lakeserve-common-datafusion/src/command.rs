use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion_common::{DFSchema, DFSchemaRef, Result, internal_err};

/// The result contract selected by a command's planner, independent of runtime input.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CommandOutput {
    Empty,
    /// Retained for internal writes and commands outside SQL row-level DML.
    Count,
    AffectedRows,
    MergeRows,
    /// The rows a buffered append committed, and the snapshot it committed them in.
    Appended,
}

impl CommandOutput {
    pub fn schema(self) -> SchemaRef {
        let names: &[&str] = match self {
            Self::Empty => &[],
            Self::Count => &["count"],
            Self::Appended => &["count", "snapshot_id"],
            Self::AffectedRows => &["num_affected_rows"],
            Self::MergeRows => &[
                "num_affected_rows",
                "num_updated_rows",
                "num_deleted_rows",
                "num_inserted_rows",
            ],
        };
        Arc::new(Schema::new(
            names
                .iter()
                .map(|name| Field::new(*name, DataType::Int64, true))
                .collect::<Vec<_>>(),
        ))
    }

    #[expect(clippy::expect_used)]
    pub fn df_schema(self) -> DFSchemaRef {
        // The fixed result fields are unique and unqualified.
        Arc::new(DFSchema::try_from(self.schema()).expect("valid command result schema"))
    }

    /// Empty results contain neither columns nor rows. Call only after consuming the mutation.
    pub fn batch(self, values: &[i64]) -> Result<RecordBatch> {
        let schema = self.schema();
        if values.len() != schema.fields().len() {
            return internal_err!("command result does not match its planned schema");
        }
        if self == Self::Empty {
            return Ok(RecordBatch::new_empty(schema));
        }
        let columns = values
            .iter()
            .map(|value| Arc::new(Int64Array::from(vec![*value])) as ArrayRef)
            .collect();
        Ok(RecordBatch::try_new(schema, columns)?)
    }

    pub fn empty_batch(self) -> Result<RecordBatch> {
        self.batch(&vec![0; self.schema().fields().len()])
    }
}

/// Fixed schemas let a client describe an index command without running it.
/// In particular, describing VERIFY must not open any index objects.
pub fn show_indexes_schema(extended: bool) -> SchemaRef {
    let mut fields = vec![
        Field::new("index_name", DataType::Utf8, false),
        Field::new("index_type", DataType::Utf8, false),
        Field::new("column_name", DataType::Utf8, false),
    ];
    if extended {
        fields.push(Field::new("snapshot_id", DataType::Int64, true));
        fields.push(Field::new("enabled", DataType::Boolean, false));
        fields.extend(
            [
                "total_files",
                "indexed_files",
                "missing_files",
                "unknown_files",
                "total_rows",
                "indexed_rows",
                "data_bytes",
                "indexed_data_bytes",
                "index_bytes",
            ]
            .map(|name| Field::new(name, DataType::UInt64, false)),
        );
        fields.push(Field::new("coverage_pct", DataType::Float64, true));
        fields.push(Field::new("unreadable_files", DataType::UInt64, true));
    }
    Arc::new(Schema::new(fields))
}

/// Both ALTER TABLE MATERIALIZE INDEX and the system procedure return one row.
pub fn materialize_index_schema() -> SchemaRef {
    let fields = [
        "selected_files",
        "selected_bytes",
        "built_files",
        "reused_files",
        "written_index_bytes",
        "deferred_files",
        "skipped_files",
        "snapshot_id",
    ]
    .map(|name| Field::new(name, DataType::Int64, name == "snapshot_id"));
    Arc::new(Schema::new(fields.to_vec()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_results_have_static_nullable_long_schemas() -> Result<()> {
        for (output, columns, rows) in [
            (CommandOutput::Empty, 0, 0),
            (CommandOutput::Count, 1, 1),
            (CommandOutput::AffectedRows, 1, 1),
            (CommandOutput::MergeRows, 4, 1),
            (CommandOutput::Appended, 2, 1),
        ] {
            let batch = output.empty_batch()?;
            assert_eq!(batch.num_columns(), columns);
            assert_eq!(batch.num_rows(), rows);
            assert_eq!(output.df_schema().as_arrow(), batch.schema().as_ref());
            assert!(
                batch
                    .schema()
                    .fields()
                    .iter()
                    .all(|field| field.is_nullable() && field.data_type() == &DataType::Int64)
            );
        }
        Ok(())
    }
}
