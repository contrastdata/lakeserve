//! A digest of how a build hashes rows and of the protocol its workers speak to one another.

use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{
    ArrayRef, Date32Array, Decimal128Array, Float64Array, Int64Array, RecordBatch, StringArray,
    StringViewArray,
};
use datafusion::common::Result;
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_expr::expressions::Column;
use twox_hash::XxHash3_64;

use crate::runtime_filter::key_hashes;
use crate::shuffle::hash_partition_ids;

/// The version of the frames and messages workers send one another; bump it with any change that
/// a worker of another build would reject or misread.
const PEER_PROTOCOL: u64 = 17;

/// The digest of this build; workers whose digests differ must not exchange rows, since the same
/// key would go to different partitions or fail another worker's runtime filter.
pub(crate) fn build_fingerprint() -> u64 {
    #[expect(clippy::expect_used, reason = "the sample rows are fixed and valid")]
    static FINGERPRINT: LazyLock<u64> =
        LazyLock::new(|| compute_fingerprint().expect("hashing the sample rows cannot fail"));
    *FINGERPRINT
}

/// Hashes sample rows of the common key types into partitions and runtime filters.
fn compute_fingerprint() -> Result<u64> {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![
            Some(0),
            Some(-1),
            Some(i64::MAX),
            Some(i64::MIN),
            None,
        ])),
        Arc::new(StringArray::from(vec![
            Some(""),
            Some("a"),
            Some("lakeserve"),
            None,
            Some("é"),
        ])),
        Arc::new(StringViewArray::from(vec![
            Some("short"),
            Some("a string longer than twelve bytes"),
            None,
            Some(""),
            Some("x"),
        ])),
        Arc::new(
            Decimal128Array::from(vec![
                Some(0),
                Some(-12345),
                Some(i128::MAX / 7),
                None,
                Some(1),
            ])
            .with_precision_and_scale(38, 2)?,
        ),
        Arc::new(Float64Array::from(vec![
            Some(0.0),
            Some(-0.0),
            Some(f64::NAN),
            Some(1.5),
            None,
        ])),
        Arc::new(Date32Array::from(vec![
            Some(0),
            Some(19000),
            None,
            Some(-1),
            Some(1),
        ])),
    ];
    let mut digest = Vec::new();
    for column in &columns {
        digest.extend(partition_ids(std::slice::from_ref(column))?);
    }
    digest.extend(partition_ids(&columns)?);
    let (batch, exprs) = keyed(&columns)?;
    let mut hashes = vec![];
    key_hashes(&exprs, &batch, &mut hashes)?;
    digest.extend(hashes);
    digest.push(PEER_PROTOCOL);
    let bytes: Vec<u8> = digest.iter().flat_map(|v| v.to_le_bytes()).collect();
    Ok(XxHash3_64::oneshot(&bytes))
}

/// The partitions of rows keyed by `columns`, out of a prime number of partitions.
fn partition_ids(columns: &[ArrayRef]) -> Result<Vec<u64>> {
    let (batch, exprs) = keyed(columns)?;
    let (mut hashes, mut partition_ids) = (vec![], vec![]);
    hash_partition_ids(&exprs, &batch, 65_521, &mut hashes, &mut partition_ids)?;
    Ok(partition_ids.into_iter().map(u64::from).collect())
}

/// A batch of `columns` and the expressions of its columns.
fn keyed(columns: &[ArrayRef]) -> Result<(RecordBatch, Vec<PhysicalExprRef>)> {
    let fields: Vec<(String, ArrayRef)> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| (format!("c{i}"), Arc::clone(c)))
        .collect();
    let batch = RecordBatch::try_from_iter(fields)?;
    let exprs: Vec<PhysicalExprRef> = (0..columns.len())
        .map(|i| Arc::new(Column::new(&format!("c{i}"), i)) as PhysicalExprRef)
        .collect();
    Ok((batch, exprs))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn the_fingerprint_is_stable_within_a_build() {
        assert_eq!(
            compute_fingerprint().unwrap(),
            compute_fingerprint().unwrap()
        );
        assert_eq!(build_fingerprint(), compute_fingerprint().unwrap());
    }
}
