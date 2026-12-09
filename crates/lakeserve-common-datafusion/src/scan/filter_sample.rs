//! The rows of a small table that a scan's filter keeps, which planning reads by running the
//! filter on the table, so that estimates see where the kept rows lie in the scan's other
//! columns: HyPer and Umbra estimate a filter by evaluating it on a sample of its table, and
//! Oracle's dynamic sampling runs a query's filters on its tables when it plans the query.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{cast, concat_batches, take_record_batch};
use datafusion::arrow::datatypes::{
    DataType, Decimal64Type, Decimal128Type, Float64Type, SchemaRef,
};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{PhysicalExpr, split_conjunction};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Result, ScalarValue};

/// Whether a sample holds the values of columns of `data_type`: integers, dates, times and
/// decimals, whose values lie at positions a step apart, where join estimates find which of them
/// the other side of a join holds.
pub fn is_sampled_type(data_type: &DataType) -> bool {
    data_type.is_integer()
        || matches!(
            data_type,
            DataType::Date32
                | DataType::Date64
                | DataType::Timestamp(_, _)
                | DataType::Decimal64(_, _)
                | DataType::Decimal128(_, _)
        )
}

/// The position of `value` on a line that the values of its type map to in order, a step apart:
/// integers, dates, times and decimals, by the integers they are held as.
pub fn position(value: &ScalarValue) -> Option<f64> {
    Some(match value {
        ScalarValue::Int8(Some(v)) => f64::from(*v),
        ScalarValue::Int16(Some(v)) => f64::from(*v),
        ScalarValue::Int32(Some(v)) | ScalarValue::Date32(Some(v)) => f64::from(*v),
        ScalarValue::UInt8(Some(v)) => f64::from(*v),
        ScalarValue::UInt16(Some(v)) => f64::from(*v),
        ScalarValue::UInt32(Some(v)) => f64::from(*v),
        ScalarValue::Int64(Some(v))
        | ScalarValue::Date64(Some(v))
        | ScalarValue::TimestampSecond(Some(v), _)
        | ScalarValue::TimestampMillisecond(Some(v), _)
        | ScalarValue::TimestampMicrosecond(Some(v), _)
        | ScalarValue::TimestampNanosecond(Some(v), _)
        | ScalarValue::Decimal64(Some(v), _, _) => *v as f64,
        ScalarValue::UInt64(Some(v)) => *v as f64,
        ScalarValue::Decimal128(Some(v), _, _) => *v as f64,
        _ => return None,
    })
}

/// The fewest kept rows a sample holds of a filter that keeps more: it holds every row up to
/// twice this many, and evenly spaced rows past it.
const SAMPLE_ROWS: usize = 8192;

/// The rows of a scan's table that a filter keeps.
#[derive(Debug)]
pub struct FilterSample {
    /// The conjuncts of the filter, with their columns by name.
    conjuncts: Vec<Arc<dyn PhysicalExpr>>,
    /// The rows of the table.
    pub table_rows: usize,
    /// The rows the filter keeps.
    pub rows: usize,
    /// The kept rows in the sample, evenly spaced.
    pub sampled: usize,
    /// What the sample holds of each of the scan's columns, by name.
    columns: HashMap<String, SampledColumn>,
}

/// What a sample of kept rows holds of one of their columns.
#[derive(Debug)]
pub struct SampledColumn {
    /// The least and greatest sampled value, if some are not null.
    pub bounds: Option<(ScalarValue, ScalarValue)>,
    /// The sampled rows where the column is null.
    pub nulls: usize,
    /// The distinct sampled values.
    pub distinct: usize,
    /// The distinct sampled values that appear once.
    pub once: usize,
    /// The positions of the sampled values that are not null, in order, if the column is of a
    /// sampled type (see [`is_sampled_type`] and [`position`]).
    pub positions: Option<Arc<[f64]>>,
}

impl SampledColumn {
    fn try_new(values: &ArrayRef) -> Result<Self> {
        let converter = RowConverter::new(vec![SortField::new(values.data_type().clone())])?;
        let rows = converter.convert_columns(&[Arc::clone(values)])?;
        let mut counts = HashMap::new();
        let mut bounds = None;
        for index in (0..values.len()).filter(|&index| values.is_valid(index)) {
            let row = rows.row(index);
            *counts.entry(row).or_insert(0usize) += 1;
            bounds = Some(match bounds {
                None => (row, row),
                Some((min, max)) => (row.min(min), row.max(max)),
            });
        }
        let bounds = match bounds {
            Some((min, max)) => {
                let values = converter.convert_rows([min, max])?;
                Some((
                    ScalarValue::try_from_array(&values[0], 0)?,
                    ScalarValue::try_from_array(&values[0], 1)?,
                ))
            }
            None => None,
        };
        Ok(Self {
            bounds,
            nulls: values.null_count(),
            distinct: counts.len(),
            once: counts.values().filter(|&&count| count == 1).count(),
            positions: positions(values)?,
        })
    }

    /// Bytes of memory the summary holds.
    fn memory_size(&self) -> usize {
        size_of::<Self>()
            + self
                .bounds
                .as_ref()
                .map_or(0, |(min, max)| min.size() + max.size())
            + self
                .positions
                .as_ref()
                .map_or(0, |positions| size_of_val(&**positions))
    }
}

/// The positions of the `values` that are not null, in order, if they are of a sampled type.
fn positions(values: &ArrayRef) -> Result<Option<Arc<[f64]>>> {
    let mut positions: Vec<f64> = match values.data_type() {
        DataType::Decimal64(_, _) => values
            .as_primitive::<Decimal64Type>()
            .iter()
            .flatten()
            .map(|v| v as f64)
            .collect(),
        DataType::Decimal128(_, _) => values
            .as_primitive::<Decimal128Type>()
            .iter()
            .flatten()
            .map(|v| v as f64)
            .collect(),
        data_type if is_sampled_type(data_type) => {
            let integers = match data_type {
                DataType::Date32 => cast(values, &DataType::Int32)?,
                DataType::Date64 | DataType::Timestamp(_, _) => cast(values, &DataType::Int64)?,
                _ => Arc::clone(values),
            };
            cast(&integers, &DataType::Float64)?
                .as_primitive::<Float64Type>()
                .iter()
                .flatten()
                .collect()
        }
        _ => return Ok(None),
    };
    positions.sort_unstable_by(f64::total_cmp);
    Ok(Some(positions.into()))
}

impl FilterSample {
    /// Whether `predicate`, over columns named as the scan's, is the filter of the sample.
    pub fn is_sample_of(&self, predicate: &Arc<dyn PhysicalExpr>) -> Result<bool> {
        let conjuncts = named_conjuncts(predicate)?;
        Ok(conjuncts.len() == self.conjuncts.len()
            && conjuncts
                .iter()
                .all(|conjunct| self.conjuncts.iter().any(|own| own.eq(conjunct))))
    }

    /// Whether the sample holds every row the filter keeps.
    pub fn is_complete(&self) -> bool {
        self.sampled == self.rows
    }

    /// What the sample holds of the scan's column `name`.
    pub fn column(&self, name: &str) -> Option<&SampledColumn> {
        self.columns.get(name)
    }

    /// Bytes of memory the sample holds.
    pub fn memory_size(&self) -> usize {
        size_of::<Self>()
            + self
                .columns
                .iter()
                .map(|(name, column)| name.capacity() + column.memory_size())
                .sum::<usize>()
    }
}

/// Builds a [`FilterSample`] from the rows a filter keeps, as they stream: it holds every
/// `stride`-th of them, and doubles the stride when it holds twice [`SAMPLE_ROWS`].
#[derive(Debug)]
pub struct FilterSampler {
    schema: SchemaRef,
    stride: usize,
    rows: usize,
    held: Vec<RecordBatch>,
    held_rows: usize,
}

impl FilterSampler {
    pub fn new(schema: SchemaRef) -> Self {
        Self {
            schema,
            stride: 1,
            rows: 0,
            held: vec![],
            held_rows: 0,
        }
    }

    /// Takes the next `batch` of kept rows.
    pub fn push(&mut self, batch: &RecordBatch) -> Result<()> {
        let first = self.rows;
        self.rows += batch.num_rows();
        let batch = every(
            batch,
            self.stride,
            (self.stride - first % self.stride) % self.stride,
        )?;
        self.held_rows += batch.num_rows();
        self.held.push(batch);
        if self.held_rows >= 2 * SAMPLE_ROWS {
            let held = concat_batches(&self.schema, &self.held)?;
            let held = every(&held, 2, 0)?;
            self.stride *= 2;
            self.held_rows = held.num_rows();
            self.held = vec![held];
        }
        Ok(())
    }

    /// The sample of `predicate`, the filter whose kept rows it took, over `table_rows` rows.
    pub fn finish(
        self,
        predicate: &Arc<dyn PhysicalExpr>,
        table_rows: usize,
    ) -> Result<FilterSample> {
        let sample = concat_batches(&self.schema, &self.held)?;
        let columns = self
            .schema
            .fields()
            .iter()
            .zip(sample.columns())
            .map(|(field, values)| Ok((field.name().clone(), SampledColumn::try_new(values)?)))
            .collect::<Result<_>>()?;
        Ok(FilterSample {
            conjuncts: named_conjuncts(predicate)?,
            table_rows,
            rows: self.rows,
            sampled: sample.num_rows(),
            columns,
        })
    }
}

/// The rows of `batch` at `first`, `first + stride`, and so on.
fn every(batch: &RecordBatch, stride: usize, first: usize) -> Result<RecordBatch> {
    if stride == 1 {
        return Ok(batch.clone());
    }
    let indices = (first..batch.num_rows())
        .step_by(stride)
        .map(|index| u32::try_from(index).unwrap_or(u32::MAX))
        .collect::<UInt32Array>();
    Ok(take_record_batch(batch, &indices)?)
}

/// The conjuncts of `predicate` with every column at index 0, so that predicates over schemas
/// that hold their columns at other places compare equal.
fn named_conjuncts(predicate: &Arc<dyn PhysicalExpr>) -> Result<Vec<Arc<dyn PhysicalExpr>>> {
    split_conjunction(predicate)
        .into_iter()
        .map(|conjunct| {
            Arc::clone(conjunct)
                .transform(|expr| {
                    Ok(match expr.downcast_ref::<Column>() {
                        Some(column) => Transformed::yes(
                            Arc::new(Column::new(column.name(), 0)) as Arc<dyn PhysicalExpr>
                        ),
                        None => Transformed::no(expr),
                    })
                })
                .map(|transformed| transformed.data)
        })
        .collect()
}

/// The filter sample that planning attached to the files of `scan`.
pub fn scan_filter_sample(scan: &FileScanConfig) -> Option<&FilterSample> {
    scan.file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .find_map(|file| file.extensions.get::<FilterSample>())
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};

    use super::{FilterSampler, SAMPLE_ROWS};

    fn batch(values: std::ops::Range<i64>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(values.collect::<Int64Array>())]).unwrap()
    }

    fn predicate(index: usize) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("k", index)),
            Operator::Gt,
            lit(0i64),
        ))
    }

    #[test]
    fn samples_hold_evenly_spaced_rows_of_every_batch() {
        let schema = batch(0..0).schema();
        let mut sampler = FilterSampler::new(schema);
        let mut start = 0;
        for size in [1000, 7, 30_000, 1, 0, 12_345] {
            sampler.push(&batch(start..start + size)).unwrap();
            start += size;
        }
        let sample = sampler.finish(&predicate(0), 100_000).unwrap();
        assert_eq!(sample.rows, start as usize);
        assert!(!sample.is_complete());
        let values = sample.column("k").unwrap().positions.as_ref().unwrap();
        assert!(values.len() >= SAMPLE_ROWS && values.len() < 2 * SAMPLE_ROWS);
        let stride = values[1] - values[0];
        assert!((1..values.len()).all(|i| values[i] - values[i - 1] == stride));
        assert_eq!(values[0], 0.0);
    }

    #[test]
    fn small_samples_hold_every_kept_row() {
        let mut sampler = FilterSampler::new(batch(0..0).schema());
        sampler.push(&batch(5..370)).unwrap();
        let sample = sampler.finish(&predicate(3), 73_049).unwrap();
        assert!(sample.is_complete());
        let column = sample.column("k").unwrap();
        assert_eq!(column.positions.as_ref().unwrap().len(), 365);
        assert_eq!((column.distinct, column.once, column.nulls), (365, 365, 0));
        assert_eq!(
            column.bounds,
            Some((ScalarValue::Int64(Some(5)), ScalarValue::Int64(Some(369))))
        );
        assert!(sample.is_sample_of(&predicate(0)).unwrap());
        let other: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("k", 0)),
            Operator::Gt,
            lit(1i64),
        ));
        assert!(!sample.is_sample_of(&other).unwrap());
    }
}
