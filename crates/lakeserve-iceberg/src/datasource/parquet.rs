use datafusion::arrow::datatypes::Schema;
use datafusion::config::{ParquetOptions, TableParquetOptions};

pub(crate) fn parquet_options(
    schema: &Schema,
    nan_free: bool,
    mut options: ParquetOptions,
) -> TableParquetOptions {
    // Bloom filters are read for float columns too: a filter hashes a float by its bits, so the
    // scan does not ask it about the values that SQL equality matches by more than their bits, the
    // two zeros and NaNs, and asks it about every other value.
    if !nan_free
        && schema
            .flattened_fields()
            .iter()
            .any(|field| field.data_type().is_floating())
    {
        // Parquet bounds omit NaNs and do not prove their absence. Comparisons
        // must still reach row evaluation, including negative/payload NaNs.
        options.pruning = false;
        options.enable_page_index = false;
    }
    TableParquetOptions {
        global: options,
        ..Default::default()
    }
}
