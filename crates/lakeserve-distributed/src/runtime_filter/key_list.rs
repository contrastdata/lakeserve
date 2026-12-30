//! The keys of a small build side, one by one.
//!
//! A Bloom filter and summaries only answer whether a key may be in the build side. A scan that
//! finds rows by key, as one with an index does, needs the keys. In one process DataFusion hands
//! such a scan the keys of a small build as an IN list, and here a runtime filter carries them
//! within the same limits, to become the same expression in the scans of other workers.

use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, StructArray};
use datafusion::arrow::compute::{concat_batches, filter_record_batch, is_not_null};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use datafusion::common::key_summary::KeySummary;
use datafusion::common::{Result, internal_datafusion_err};
use datafusion::config::ConfigOptions;
use datafusion::functions::core::r#struct;
use datafusion::physical_expr::expressions::{Column, InListExpr};
use datafusion::physical_expr::{PhysicalExprRef, ScalarFunctionExpr};

use super::build::EXACT_HASHES;

/// What an owner's part of a filter tells scans of its keys, beside the Bloom filter.
#[derive(Debug, Clone, Default)]
pub(crate) struct ScanKeys {
    /// The summaries of the keys, one per key column, if it has them.
    pub(super) summaries: Vec<Option<KeySummary>>,
    /// The keys themselves, if they are few.
    pub(super) list: Option<KeyList>,
}

impl From<Vec<Option<KeySummary>>> for ScanKeys {
    fn from(summaries: Vec<Option<KeySummary>>) -> Self {
        Self {
            summaries,
            list: None,
        }
    }
}

/// Distinct keys without nulls, which match nothing: a column per key, and a row for each.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct KeyList(RecordBatch);

impl KeyList {
    /// The keys of all `owners`, if each of them has a list.
    pub(super) fn union<'a>(
        owners: impl Iterator<Item = Option<&'a KeyList>>,
    ) -> Option<Result<Self>> {
        let lists = owners.collect::<Option<Vec<_>>>()?;
        let schema = lists.first()?.0.schema();
        let union = concat_batches(&schema, lists.iter().map(|list| &list.0));
        Some(union.map(Self).map_err(Into::into))
    }

    pub(super) fn to_bytes(&self) -> Result<Vec<u8>> {
        let mut bytes = vec![];
        let mut writer = StreamWriter::try_new(&mut bytes, &self.0.schema())?;
        writer.write(&self.0)?;
        writer.finish()?;
        drop(writer);
        Ok(bytes)
    }

    pub(super) fn try_from_bytes(bytes: &[u8]) -> Result<Self> {
        let mut batches = StreamReader::try_new(bytes, None)?;
        let keys = batches
            .next()
            .ok_or_else(|| internal_datafusion_err!("a runtime filter's key list is empty"))??;
        Ok(Self(keys))
    }

    /// Whether `keys` are among the listed ones: `key IN (...)`, or `struct(keys...) IN (...)` of
    /// several, as a join in one process has its scans test them.
    pub(super) fn test(&self, keys: &[PhysicalExprRef]) -> Result<PhysicalExprRef> {
        let schema = self.0.schema();
        // The list is typed by its own columns, and then tests `keys` in their place.
        let own = |(i, field): (usize, &Arc<Field>)| {
            Arc::new(Column::new(field.name(), i)) as PhysicalExprRef
        };
        let own: Vec<_> = schema.fields().iter().enumerate().map(own).collect();
        let (own, tested, list) = match (own.as_slice(), keys) {
            ([own], [key]) => (
                Arc::clone(own),
                Arc::clone(key),
                Arc::clone(self.0.column(0)),
            ),
            _ if own.len() == keys.len() => {
                let list = StructArray::from(self.0.clone());
                let row = |keys: Vec<PhysicalExprRef>| -> PhysicalExprRef {
                    let field = Field::new("struct", list.data_type().clone(), true);
                    Arc::new(ScalarFunctionExpr::new(
                        "struct",
                        r#struct(),
                        keys,
                        Arc::new(field),
                        Arc::new(ConfigOptions::default()),
                    ))
                };
                let (own, tested) = (row(own), row(keys.to_vec()));
                (own, tested, Arc::new(list) as ArrayRef)
            }
            _ => {
                return Err(internal_datafusion_err!(
                    "a list of {} keys for a join on {}",
                    own.len(),
                    keys.len()
                ));
            }
        };
        let test: PhysicalExprRef =
            Arc::new(InListExpr::try_new_from_array(own, list, false, &schema)?);
        let mut children: Vec<_> = test.children().into_iter().cloned().collect();
        children[0] = tested;
        test.with_new_children(children)
    }
}

/// Collects the [`KeyList`] of a build side as its batches come, until it is past its limits.
pub(super) struct KeyLister {
    schema: SchemaRef,
    converter: RowConverter,
    keys: BTreeSet<OwnedRow>,
    max_keys: usize,
    max_bytes: usize,
    bytes: usize,
    rows: usize,
}

impl KeyLister {
    /// Lists at most `max_keys` keys of `key_exprs` over `build`, of at most `max_bytes`; `None`
    /// if a key's type cannot be listed.
    pub(super) fn try_new(
        key_exprs: &[PhysicalExprRef],
        build: &Schema,
        max_keys: usize,
        max_bytes: usize,
    ) -> Option<Self> {
        let fields = key_exprs
            .iter()
            .enumerate()
            .map(|(i, key)| {
                Some(Field::new(
                    format!("c{i}"),
                    key.data_type(build).ok()?,
                    true,
                ))
            })
            .collect::<Option<Vec<_>>>()?;
        let types = fields.iter().map(|f| SortField::new(f.data_type().clone()));
        let converter = RowConverter::new(types.collect()).ok()?;
        (max_keys > 0 && !fields.is_empty()).then(|| Self {
            schema: Arc::new(Schema::new(fields)),
            converter,
            keys: BTreeSet::new(),
            max_keys,
            max_bytes,
            bytes: 0,
            rows: 0,
        })
    }

    /// Adds the keys of a batch, one column each; false once there are too many to list.
    pub(super) fn add(&mut self, columns: Vec<ArrayRef>) -> Result<bool> {
        // A build that repeats few keys over many rows is not worth going through for its list.
        self.rows += columns.first().map_or(0, |column| column.len());
        if self.rows > EXACT_HASHES {
            return Ok(false);
        }
        let mut keys = RecordBatch::try_new(Arc::clone(&self.schema), columns)?;
        for column in 0..keys.num_columns() {
            if keys.column(column).null_count() > 0 {
                keys = filter_record_batch(&keys, &is_not_null(keys.column(column))?)?;
            }
        }
        let rows = self.converter.convert_columns(keys.columns())?;
        for row in &rows {
            let row = row.owned();
            let bytes = row.as_ref().len();
            if self.keys.insert(row) {
                self.bytes += bytes;
                if self.keys.len() > self.max_keys || self.bytes > self.max_bytes {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// The keys listed, in order; `None` if their type does not come back as it was.
    pub(super) fn finish(self) -> Option<KeyList> {
        let rows = self.keys.iter().map(OwnedRow::row);
        let columns = self.converter.convert_rows(rows).ok()?;
        RecordBatch::try_new(self.schema, columns).ok().map(KeyList)
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{AsArray, Int64Array, StringArray};
    use datafusion::arrow::datatypes::DataType;

    use super::*;

    fn column(name: &str, index: usize) -> PhysicalExprRef {
        Arc::new(Column::new(name, index))
    }

    fn build() -> RecordBatch {
        let id: ArrayRef = Arc::new(StringArray::from(vec![
            Some("b"),
            None,
            Some("a"),
            Some("b"),
        ]));
        let n: ArrayRef = Arc::new(Int64Array::from(vec![2, 9, 1, 2]));
        RecordBatch::try_from_iter_with_nullable([("id", id, true), ("n", n, true)]).unwrap()
    }

    fn lister(keys: &[PhysicalExprRef], max_keys: usize, max_bytes: usize) -> KeyLister {
        KeyLister::try_new(keys, &build().schema(), max_keys, max_bytes).unwrap()
    }

    /// Which rows of a probe side whose columns are in another order the list keeps.
    fn kept(list: &KeyList, keys: &[PhysicalExprRef]) -> Vec<bool> {
        let n: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 2, 9]));
        let id: ArrayRef = Arc::new(StringArray::from(vec![
            Some("a"),
            Some("a"),
            Some("b"),
            None,
        ]));
        let probe = RecordBatch::try_from_iter([("n", n), ("trace", id)]).unwrap();
        let test = list.test(keys).unwrap();
        let kept = test.evaluate(&probe).unwrap().into_array(4).unwrap();
        let kept = kept.as_boolean();
        (0..4).map(|i| kept.is_valid(i) && kept.value(i)).collect()
    }

    #[test]
    fn lists_distinct_keys_and_tests_rows_by_them_after_a_trip() {
        let batch = build();
        let (id, n) = (column("id", 0), column("n", 1));
        let mut one = lister(&[Arc::clone(&id)], 2, 1024);
        assert!(one.add(vec![Arc::clone(batch.column(0))]).unwrap());
        let one = KeyList::try_from_bytes(&one.finish().unwrap().to_bytes().unwrap()).unwrap();
        assert_eq!(one.0.num_rows(), 2);
        assert_eq!(kept(&one, &[column("trace", 1)]), [true, true, true, false]);

        let mut two = lister(&[id, n], 2, 1024);
        assert!(two.add(batch.columns().to_vec()).unwrap());
        let two = KeyList::try_from_bytes(&two.finish().unwrap().to_bytes().unwrap()).unwrap();
        let keys = [column("trace", 1), column("n", 0)];
        assert_eq!(kept(&two, &keys), [true, false, true, false]);
        assert!(two.test(&keys[..1]).is_err());
    }

    #[test]
    fn stops_past_its_limits() {
        let (batch, id) = (build(), [column("id", 0)]);
        for (max_keys, max_bytes) in [(1, 1024), (2, 1)] {
            let mut lister = lister(&id, max_keys, max_bytes);
            assert!(!lister.add(vec![Arc::clone(batch.column(0))]).unwrap());
        }
        assert!(KeyLister::try_new(&id, &batch.schema(), 0, 1024).is_none());
        let mut lister = lister(&id, 2, 1024);
        let repeated = StringArray::from(vec!["a"; EXACT_HASHES + 1]);
        assert!(!lister.add(vec![Arc::new(repeated)]).unwrap());
    }

    #[test]
    fn unites_the_lists_of_every_owner_or_none() {
        let list = |rows: usize| {
            let mut lister = lister(&[column("id", 0)], 9, 1024);
            lister.add(vec![build().column(0).slice(0, rows)]).unwrap();
            lister.finish().unwrap()
        };
        let (none, some) = (list(0), list(3));
        let union = KeyList::union([Some(&none), Some(&some)].into_iter());
        assert_eq!(union.unwrap().unwrap(), some);
        assert!(KeyList::union([Some(&some), None].into_iter()).is_none());
        // An empty build side matches nothing.
        assert_eq!(kept(&none, &[column("trace", 1)]), [false; 4]);
        assert_eq!(none.0.schema().field(0).data_type(), &DataType::Utf8);
    }
}
