//! Arrow data types used in system tables.
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};

pub(crate) fn string() -> DataType {
    DataType::Utf8
}

pub(crate) fn int64() -> DataType {
    DataType::Int64
}

pub(crate) fn float64() -> DataType {
    DataType::Float64
}

pub(crate) fn timestamp() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
}
