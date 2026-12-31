//! The pieces of a steered scan: how they are told apart, what they cost, and how those that move
//! between workers travel.

use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::FileGroup;
use datafusion::execution::TaskContext;
use datafusion_proto::protobuf;
use lakeserve_common_datafusion::scan::{ScanPart, Steered};
use lakeserve_mesh::proto::{FileTable, ReleasedRange, WorkGrant};
use prost::Message;

use crate::proto::RemoteExecutionCodec;
use crate::reports::{attach_file_table, file_table};

/// A piece of a steered scan as the coordinator and its workers tell it apart: the range of a
/// file it reads. The parts a worker reads a range in (see [`ScanPart`]) are one piece.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct PieceKey {
    pub(crate) location: String,
    pub(crate) start: u64,
    pub(crate) end: u64,
}

impl PieceKey {
    pub(crate) fn of(file: &PartitionedFile) -> Self {
        let (start, end) = match &file.range {
            Some(range) => (range.start.max(0) as u64, range.end.max(0) as u64),
            None => (0, file.object_meta.size),
        };
        Self {
            location: file.object_meta.location.to_string(),
            start,
            end,
        }
    }

    pub(crate) fn fingerprint(&self) -> u64 {
        let path = twox_hash::XxHash3_64::oneshot(self.location.as_bytes());
        path ^ self.start.rotate_left(29) ^ self.end
    }

    pub(crate) fn released(self) -> ReleasedRange {
        ReleasedRange {
            location: self.location,
            start: self.start,
            end: self.end,
        }
    }

    pub(crate) fn from_released(range: ReleasedRange) -> Self {
        Self {
            location: range.location,
            start: range.start,
            end: range.end,
        }
    }
}

/// What a piece costs as its queue orders it, and as its streams report it finished.
pub(crate) fn cost(file: &PartitionedFile) -> u64 {
    file.scan_cost()
}

/// The bytes a piece reads: its range's, or a part's share of them. Rates, queues and the cost
/// model count these, on every worker and the coordinator alike.
pub(crate) fn bytes(file: &PartitionedFile) -> u64 {
    let range = match &file.range {
        Some(range) => range.end.saturating_sub(range.start).max(0) as u64,
        None => file.object_meta.size,
    };
    match file.extensions.get::<ScanPart>() {
        Some(part) => range / part.of.max(1) as u64,
        None => range,
    }
}

/// The parts of the range of a piece read in parts, and how many there are: the parts move only
/// together.
pub(crate) fn part_of(file: &PartitionedFile) -> Option<(PieceKey, usize)> {
    file.extensions
        .get::<ScanPart>()
        .map(|part| (PieceKey::of(file), part.of))
}

/// `files` of a scan read through the object store `store`, as they travel to the worker given
/// them: the files, their position deletes, and their table versions.
pub(crate) fn encode_grant(store: &str, files: &[PartitionedFile]) -> Result<WorkGrant> {
    let group = FileGroup::new(files.to_vec());
    let encoded = protobuf::FileGroup::try_from(&group)?.encode_to_vec();
    let (position_deletes, row_selections) =
        RemoteExecutionCodec::try_encode_file_selections(files.iter())?;
    let row_selections = row_selections
        .map(|rows| rows.encode_to_vec())
        .unwrap_or_default();
    let position_deletes = position_deletes
        .map(|deletes| deletes.encode_to_vec())
        .unwrap_or_default();
    let file_tables = files
        .iter()
        .filter_map(|file| file_table(store, file, false))
        .collect();
    Ok(WorkGrant {
        files: encoded,
        position_deletes,
        row_selections,
        file_tables,
        done: false,
        retry_after: 0,
        owned_ranges: vec![],
    })
}

/// The files of `grant`, each with its position deletes and table version, marked as files of the
/// steered scan `steered`.
pub(crate) fn decode_grant(
    ctx: &TaskContext,
    grant: &WorkGrant,
    steered: Steered,
) -> Result<Vec<PartitionedFile>> {
    if grant.files.is_empty() {
        return Ok(vec![]);
    }
    let group = protobuf::FileGroup::decode(grant.files.as_slice())
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let deletes = (!grant.position_deletes.is_empty())
        .then(|| {
            crate::proto::r#gen::IcebergPositionDeletes::decode(grant.position_deletes.as_slice())
        })
        .transpose()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let rows = (!grant.row_selections.is_empty())
        .then(|| crate::proto::r#gen::ParquetRowSelections::decode(grant.row_selections.as_slice()))
        .transpose()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let groups = RemoteExecutionCodec::try_decode_file_selections(
        ctx,
        vec![FileGroup::try_from(&group)?],
        deletes,
        rows,
    )?;
    let tables: std::collections::HashMap<&str, &FileTable> = grant
        .file_tables
        .iter()
        .map(|table| (table.location.as_str(), table))
        .collect();
    Ok(groups
        .into_iter()
        .flat_map(FileGroup::into_inner)
        .map(|mut file| {
            if let Some(table) = tables.get(file.object_meta.location.as_ref()) {
                attach_file_table(&mut file, table);
            }
            file.extensions.insert(steered);
            file
        })
        .collect())
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn pieces_are_their_ranges_and_parts_of_one_range_are_one_piece() {
        let file = PartitionedFile::new("t/a.parquet", 1000).with_range(100, 400);
        assert_eq!(
            PieceKey::of(&file),
            PieceKey {
                location: "t/a.parquet".into(),
                start: 100,
                end: 400
            }
        );
        let whole = PartitionedFile::new("t/b.parquet", 1000);
        assert_eq!(PieceKey::of(&whole).end, 1000);
        let part = file.clone().with_extension(ScanPart {
            index: 1,
            of: 3,
            together: true,
        });
        assert_eq!(part_of(&part), Some((PieceKey::of(&file), 3)));
        assert_eq!(part_of(&file), None);
        assert_eq!(cost(&file), 300);
    }

    #[test]
    fn a_grant_carries_its_files_and_marks_them() {
        use datafusion::datasource::physical_plan::parquet::ParquetRowSelection;
        use datafusion::parquet::arrow::arrow_reader::RowSelection;

        let rows = RowSelection::from_consecutive_ranges([1..3, 8..9].into_iter(), 9);
        let files = vec![
            PartitionedFile::new("t/a.parquet", 1000).with_range(0, 500),
            PartitionedFile::new("t/b.parquet", 2000)
                .with_extension(ParquetRowSelection::new(rows.clone())),
        ];
        let grant = encode_grant("s3://bucket", &files).unwrap();
        let ctx = TaskContext::default();
        let steered = Steered { scan: 3, task: 1 };
        let decoded = decode_grant(&ctx, &grant, steered).unwrap();
        assert_eq!(decoded.len(), 2);
        assert!(!decoded[0].extensions.contains::<ParquetRowSelection>());
        assert_eq!(
            decoded[1]
                .extensions
                .get::<ParquetRowSelection>()
                .unwrap()
                .selection(),
            &rows,
        );
        for (decoded, file) in decoded.iter().zip(&files) {
            assert_eq!(PieceKey::of(decoded), PieceKey::of(file));
            assert_eq!(decoded.extensions.get::<Steered>(), Some(&steered));
        }
        assert!(
            decode_grant(&ctx, &WorkGrant::default(), steered)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn work_grants_preserve_required_bitmaps_across_moves() {
        use datafusion::arrow::buffer::BooleanBuffer;
        use datafusion::datasource::physical_plan::parquet::ParquetRowSelection;
        use datafusion::parquet::arrow::arrow_reader::RowSelection;
        use lakeserve_common_datafusion::scan::RequiredRowSelection;

        let mask = BooleanBuffer::collect_bool(65_537, |n| n % 3 == 0);
        let file = PartitionedFile::new("t/c.parquet", 1000)
            .with_extension(ParquetRowSelection::new(RowSelection::from_boolean_buffer(
                mask.clone(),
            )))
            .with_extension(RequiredRowSelection {
                parquet_suffix: Some(38),
            });
        let ctx = TaskContext::default();
        let mut files = vec![file.clone().with_range(0, 400), file.with_range(400, 1000)];
        for task in 1..=2 {
            let grant = encode_grant("s3://bucket", &files).unwrap();
            assert!(grant.row_selections.len() < 8300);
            files = decode_grant(&ctx, &grant, Steered { scan: 1, task }).unwrap();
            for f in &files {
                assert!(f.extensions.contains::<RequiredRowSelection>());
                assert_eq!(f.metadata_size_hint, Some(38));
                let selected = f.extensions.get::<ParquetRowSelection>().unwrap();
                assert_eq!(selected.selection().as_mask(), Some(&mask));
            }
        }
    }
}
