use datafusion::arrow::array::RecordBatch;
use datafusion::common::Result;
use lakeserve_common_datafusion::array::serde::ArrowSerializer;
use lakeserve_system_store::catalog::{EntryRow, OptionRow, SessionRow, SummaryRow, SystemTable};

pub(crate) trait SystemTableRow {
    fn build_record_batch(table: SystemTable, rows: Vec<Self>) -> Result<RecordBatch>
    where
        Self: Sized;
}

pub(crate) fn build_rows<T>(table: SystemTable, rows: Vec<T>) -> Result<RecordBatch>
where
    T: SystemTableRow,
{
    T::build_record_batch(table, rows)
}

macro_rules! impl_serialized_system_table_row {
    ($($row:ty),+ $(,)?) => {
        $(
            impl SystemTableRow for $row {
                fn build_record_batch(table: SystemTable, rows: Vec<Self>) -> Result<RecordBatch> {
                    ArrowSerializer::build_record_batch_with_schema(&rows, table.schema())
                }
            }
        )+
    };
}

impl_serialized_system_table_row!(OptionRow, SessionRow, EntryRow, SummaryRow);
