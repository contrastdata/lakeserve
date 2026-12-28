//! What a snapshot's files hold of each value of a column, from one index of their bounds: a
//! query over the snapshot's files relation that filter estimates ask for every value a filter
//! compares the column with, answered by a few binary searches rather than by testing every file
//! of the snapshot against the value.
//!
//! A file may hold a value if it holds NaNs, or values between its bounds that include it, a
//! missing bound including every value; it holds no other value if it holds neither nulls nor
//! NaNs and both its bounds are the value. These are the outcomes of testing the file's metrics
//! against the column's equality with the value ([`Predicate::file`]), which a column that no
//! partition of the snapshot is derived from leaves to the metrics alone. The index reads the
//! metrics as that test does ([`FileDomain::of`]), and tests the files it cannot order against the
//! value as before.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::mem::{Discriminant, discriminant};
use std::sync::Arc;

use lakeserve_common_datafusion::scan::FileRows;

use crate::datasource::predicate::{FileDomain, Predicate, compare, nan};
use crate::spec::{DataFile, PrimitiveLiteral, PrimitiveType};

/// The literals that compare with one another: integers of either width, floating-point numbers
/// of either width, or literals of one kind (see [`compare`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Class {
    Integral,
    Floating,
    Other(Discriminant<PrimitiveLiteral>),
}

fn class(value: &PrimitiveLiteral) -> Class {
    match value {
        PrimitiveLiteral::Int(_) | PrimitiveLiteral::Long(_) => Class::Integral,
        PrimitiveLiteral::Float(_) | PrimitiveLiteral::Double(_) => Class::Floating,
        _ => Class::Other(discriminant(value)),
    }
}

/// The order of literals of one class, in which [`compare`] orders every two of them.
fn order(left: &PrimitiveLiteral, right: &PrimitiveLiteral) -> Ordering {
    compare(left, right).unwrap_or(Ordering::Equal)
}

/// Literals of one class in order, each once, with the rows of the files of the literals up to
/// each: `rows[i]` counts the files of the first `i` literals.
#[derive(Debug)]
struct Sorted {
    values: Vec<PrimitiveLiteral>,
    rows: Vec<u64>,
}

impl Sorted {
    /// The literals of `rows`, with the rows of each.
    fn new(rows: HashMap<Cow<'_, PrimitiveLiteral>, u64>) -> Self {
        let mut entries: Vec<(PrimitiveLiteral, u64)> = rows
            .into_iter()
            .map(|(value, rows)| (value.into_owned(), rows))
            .collect();
        entries.sort_by(|left, right| order(&left.0, &right.0));
        let mut values: Vec<PrimitiveLiteral> = Vec::new();
        let mut rows = vec![0u64];
        for (value, count) in entries {
            let total = rows.last().copied().unwrap_or(0).saturating_add(count);
            match values.last() {
                Some(last) if order(last, &value) == Ordering::Equal => {
                    if let Some(last) = rows.last_mut() {
                        *last = total;
                    }
                }
                _ => {
                    values.push(value);
                    rows.push(total);
                }
            }
        }
        Self { values, rows }
    }

    /// The rows of the files of the literals before `value`, and at it if `inclusive`.
    fn rows_before(&self, value: &PrimitiveLiteral, inclusive: bool) -> u64 {
        let index = self
            .values
            .partition_point(|literal| match order(literal, value) {
                Ordering::Less => true,
                Ordering::Equal => inclusive,
                Ordering::Greater => false,
            });
        self.rows[index]
    }

    fn bytes(&self) -> usize {
        self.values.iter().map(literal_bytes).sum::<usize>() + self.rows.len() * 8
    }
}

fn literal_bytes(value: &PrimitiveLiteral) -> usize {
    std::mem::size_of::<PrimitiveLiteral>()
        + match value {
            PrimitiveLiteral::String(text) => text.len(),
            PrimitiveLiteral::Binary(bytes) => bytes.len(),
            _ => 0,
        }
}

/// What the files of a snapshot hold of the values of one column, by their metrics.
#[derive(Debug)]
pub(super) struct BoundsIndex {
    /// The class of the bounds of the files the index orders; `None` if it orders none.
    class: Option<Class>,
    /// The rows of the files that may hold every value: those that hold NaNs, and those whose
    /// values have no lower bound, of which `uppers` counts those with an upper one.
    unbounded: u64,
    /// The lower bounds of the files whose values have one, with their rows.
    lowers: Sorted,
    /// The upper bounds of the files whose values have one, with their rows.
    uppers: Sorted,
    /// The one value of the files that hold no other, with their rows.
    single: Sorted,
    /// The files whose bounds the index does not order, tested against each value.
    tested: Vec<Arc<DataFile>>,
}

impl BoundsIndex {
    /// The index of `files` for the column with field ID `id` of type `primitive`, which no
    /// partition of theirs is derived from.
    pub(super) fn new<'a>(
        files: impl IntoIterator<Item = &'a Arc<DataFile>>,
        id: i32,
        primitive: &PrimitiveType,
    ) -> Self {
        let mut class_of_bounds = None;
        let mut unbounded = 0u64;
        // The rows of each bound, aggregated before the bounds are ordered: files share bounds.
        let mut lowers: HashMap<Cow<PrimitiveLiteral>, u64> = HashMap::new();
        let mut uppers: HashMap<Cow<PrimitiveLiteral>, u64> = HashMap::new();
        let mut single: HashMap<Cow<PrimitiveLiteral>, u64> = HashMap::new();
        fn add<'a>(
            rows_of: &mut HashMap<Cow<'a, PrimitiveLiteral>, u64>,
            value: Cow<'a, PrimitiveLiteral>,
            rows: u64,
        ) {
            let total = rows_of.entry(value).or_insert(0);
            *total = total.saturating_add(rows);
        }
        let mut tested = Vec::new();
        for file in files {
            let rows = file.record_count();
            if rows == 0 {
                continue;
            }
            let domain = FileDomain::of(file, id, primitive);
            if domain.nan {
                unbounded = unbounded.saturating_add(rows);
                continue;
            }
            if !domain.ordinary {
                continue;
            }
            // Bounds of another class than the others', or out of order, are tested as before.
            let ordered = [&domain.lower, &domain.upper]
                .into_iter()
                .flatten()
                .all(|bound| *class_of_bounds.get_or_insert(class(bound)) == class(bound))
                && (domain.lower.as_ref())
                    .zip(domain.upper.as_ref())
                    .is_none_or(|(lower, upper)| order(lower, upper) != Ordering::Greater);
            if !ordered {
                tested.push(Arc::clone(file));
                continue;
            }
            if !domain.null
                && let (Some(lower), Some(upper)) = (&domain.lower, &domain.upper)
                && order(lower, upper) == Ordering::Equal
            {
                add(&mut single, lower.clone(), rows);
            }
            match domain.lower {
                Some(lower) => add(&mut lowers, lower, rows),
                None => unbounded = unbounded.saturating_add(rows),
            }
            if let Some(upper) = domain.upper {
                add(&mut uppers, upper, rows);
            }
        }
        Self {
            class: class_of_bounds,
            unbounded,
            lowers: Sorted::new(lowers),
            uppers: Sorted::new(uppers),
            single: Sorted::new(single),
            tested,
        }
    }

    /// What the files hold of the value that `equality`, the column's equality with a value,
    /// compares the column with, if the index orders it among the files' bounds.
    pub(super) fn rows(&self, id: i32, equality: &Predicate) -> Option<FileRows> {
        let value = equality.equality(id)?;
        if nan(value) || self.class.is_some_and(|bounds| bounds != class(value)) {
            return None;
        }
        // A file whose bounds hold the value: its lower bound is at most the value, and its upper
        // bound not below it, which every lower bound is at most.
        let may_hold = self
            .unbounded
            .saturating_add(self.lowers.rows_before(value, true))
            .saturating_sub(self.uppers.rows_before(value, false));
        let hold_only =
            self.single.rows_before(value, true) - self.single.rows_before(value, false);
        let mut rows = FileRows {
            may_hold,
            hold_only,
        };
        for file in &self.tested {
            let truth = equality.file(file, None);
            if truth.may_match() {
                rows.may_hold += file.record_count();
            }
            if truth.all_match() {
                rows.hold_only += file.record_count();
            }
        }
        Some(rows)
    }

    /// A count of the bytes the index takes.
    pub(super) fn bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.lowers.bytes()
            + self.uppers.bytes()
            + self.single.bytes()
            + self.tested.len() * std::mem::size_of::<Arc<DataFile>>()
    }
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::collections::HashMap;

    use datafusion::prelude::{col, lit};
    use datafusion_common::ScalarValue;

    use super::*;
    use crate::spec::{
        DataContentType, DataFileFormat, Datum, NestedField, PrimitiveType, Schema, Type,
    };

    struct Metrics {
        rows: u64,
        nulls: Option<u64>,
        nans: Option<u64>,
        lower: Option<PrimitiveLiteral>,
        upper: Option<PrimitiveLiteral>,
    }

    fn data_file(primitive: &PrimitiveType, metrics: Metrics) -> Arc<DataFile> {
        let bound = |value: Option<PrimitiveLiteral>| {
            value
                .map(|value| HashMap::from([(1, Datum::new(primitive.clone(), value))]))
                .unwrap_or_default()
        };
        Arc::new(DataFile {
            content: DataContentType::Data,
            file_path: "f".to_string(),
            file_format: DataFileFormat::Parquet,
            partition: vec![],
            record_count: metrics.rows,
            file_size_in_bytes: 100,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: metrics
                .nulls
                .map(|n| HashMap::from([(1, n)]))
                .unwrap_or_default(),
            nan_value_counts: metrics
                .nans
                .map(|n| HashMap::from([(1, n)]))
                .unwrap_or_default(),
            lower_bounds: bound(metrics.lower),
            upper_bounds: bound(metrics.upper),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: vec![],
            equality_ids: vec![],
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
            text_index: None,
        })
    }

    /// A small deterministic generator, so that the files and values vary alike every run.
    struct Generator(u64);

    impl Generator {
        fn next(&mut self, below: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (self.0 >> 33) % below
        }
    }

    /// Compares the index's answers with testing every file against each value.
    fn agrees(
        primitive: PrimitiveType,
        literal: impl Fn(u64) -> PrimitiveLiteral,
        scalar: impl Fn(u64) -> ScalarValue,
    ) {
        let schema = Schema::builder()
            .with_fields([NestedField::optional(1, "c", Type::Primitive(primitive.clone())).into()])
            .build()
            .expect("schema");
        let mut generator = Generator(7);
        let maybe =
            |generator: &mut Generator, value: u64| (generator.next(5) != 0).then_some(value);
        let files = (0..400)
            .map(|_| {
                let rows = generator.next(4) * 10;
                let a = generator.next(20);
                let b = if generator.next(3) == 0 {
                    a
                } else {
                    generator.next(20)
                };
                // Bounds out of order now and then, as a writer may record them.
                let (lower, upper) = if generator.next(25) == 0 {
                    (a.max(b), a.min(b))
                } else {
                    (a.min(b), a.max(b))
                };
                let nulls = if generator.next(3) == 0 {
                    rows
                } else {
                    generator.next(2)
                };
                let nulls = maybe(&mut generator, nulls);
                let nans = generator.next(2);
                let nans = maybe(&mut generator, nans);
                let lower = maybe(&mut generator, lower).map(&literal);
                let upper = maybe(&mut generator, upper).map(&literal);
                data_file(
                    &primitive,
                    Metrics {
                        rows,
                        nulls,
                        nans,
                        lower,
                        upper,
                    },
                )
            })
            .collect::<Vec<_>>();
        let index = BoundsIndex::new(&files, 1, &primitive);
        for value in 0..22 {
            let equality = Predicate::new(&schema, &col("c").eq(lit(scalar(value))));
            let mut expected = FileRows::default();
            for file in &files {
                let truth = equality.file(file, None);
                if truth.may_match() {
                    expected.may_hold += file.record_count();
                }
                if truth.all_match() {
                    expected.hold_only += file.record_count();
                }
            }
            assert_eq!(
                index.rows(1, &equality),
                Some(expected),
                "{primitive:?} = {value}"
            );
        }
    }

    #[test]
    fn an_index_of_bounds_counts_the_files_of_a_value_as_testing_them_does() {
        agrees(
            PrimitiveType::Long,
            |v| PrimitiveLiteral::Long(v as i64),
            |v| ScalarValue::Int64(Some(v as i64)),
        );
        // Integers written before the column was promoted compare with the promoted values.
        agrees(
            PrimitiveType::Long,
            |v| PrimitiveLiteral::Int(v as i32),
            |v| ScalarValue::Int64(Some(v as i64)),
        );
        agrees(
            PrimitiveType::String,
            |v| PrimitiveLiteral::String(format!("t{v}")),
            |v| ScalarValue::from(format!("t{v}")),
        );
        agrees(
            PrimitiveType::Double,
            |v| PrimitiveLiteral::Double((v as f64 - 10.0).into()),
            |v| ScalarValue::Float64(Some(v as f64 - 10.0)),
        );
    }

    #[test]
    fn values_an_index_does_not_order_are_left_to_testing_the_files() {
        let primitive = PrimitiveType::Double;
        let schema = Schema::builder()
            .with_fields([NestedField::optional(1, "c", Type::Primitive(primitive.clone())).into()])
            .build()
            .expect("schema");
        let files = vec![data_file(
            &primitive,
            Metrics {
                rows: 10,
                nulls: Some(0),
                nans: Some(0),
                lower: Some(PrimitiveLiteral::Double(1.0.into())),
                upper: Some(PrimitiveLiteral::Double(2.0.into())),
            },
        )];
        let index = BoundsIndex::new(&files, 1, &primitive);
        let nan = Predicate::new(&schema, &col("c").eq(lit(f64::NAN)));
        assert_eq!(index.rows(1, &nan), None);
        // Another column's equality, or a comparison other than equality.
        assert_eq!(
            index.rows(2, &Predicate::new(&schema, &col("c").eq(lit(1.5)))),
            None
        );
        assert_eq!(
            index.rows(1, &Predicate::new(&schema, &col("c").lt(lit(1.5)))),
            None
        );
        assert_eq!(
            index.rows(1, &Predicate::new(&schema, &col("c").eq(lit(1.5)))),
            Some(FileRows {
                may_hold: 10,
                hold_only: 0
            })
        );
    }
}
