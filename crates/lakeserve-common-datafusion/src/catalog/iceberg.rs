use super::managed;

pub(crate) const ICEBERG_TABLE_TYPE_VALUE: &str = "iceberg";

pub fn is_iceberg_table_marker(key: &str, value: &str) -> bool {
    managed::is_lake_source_marker(key, value, ICEBERG_TABLE_TYPE_VALUE)
}
