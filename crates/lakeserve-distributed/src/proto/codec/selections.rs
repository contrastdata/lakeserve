//! A scan can keep its SQL predicate and send sparse hints, or rely on exact index
//! matches. The latter must survive both initial placement and later work grants.

use std::collections::hash_map::Entry;

use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::ParquetRowSelection;
use datafusion::parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use lakeserve_common_datafusion::scan::RequiredRowSelection;
use lakeserve_iceberg::datasource::equality_deletes::{EqualityDeleteSet, FileEqualityDeletes};

use super::*;

// Cap both the expansion of a single selection and the extra size of a whole
// scan task or work grant. A sparse lookup costs just a few varints per hit.
const MAX_FILE_RUNS: usize = 8_192;
const MAX_SCAN_RUNS: usize = 65_536;

fn decode_runs(runs: &[u64], max_runs: usize) -> Result<ParquetRowSelection> {
    if !(2..=max_runs).contains(&runs.len()) {
        return plan_err!("invalid Parquet selection run count");
    }
    let mut rows = 0usize;
    let mut selectors = Vec::with_capacity(runs.len());
    for (index, &count) in runs.iter().enumerate() {
        let count = usize::try_from(count)
            .map_err(|_| plan_datafusion_err!("Parquet selection run too large"))?;
        rows = rows
            .checked_add(count)
            .ok_or_else(|| plan_datafusion_err!("Parquet selection length overflow"))?;
        if index != 0 && count == 0 {
            return plan_err!("empty Parquet selection run");
        }
        selectors.push(RowSelector {
            skip: index % 2 == 0,
            row_count: count,
        });
    }
    Ok(ParquetRowSelection::new(RowSelection::from(selectors)))
}

/// Each range of a file uses positions relative to the entire file. The planner clones
/// the file's extensions by Arc, so the encoder can identify repeated selections without
/// comparing or hashing the bitmap. A reference must stay within one object.
fn exact_rows(
    index: u64,
    rows: &RowSelection,
    reuse_file: Option<u64>,
    remaining: &mut usize,
) -> Result<r#gen::ParquetFileRows> {
    let mut encoded = r#gen::ParquetFileRows {
        file: index,
        reuse_file,
        ..Default::default()
    };
    if reuse_file.is_some() {
        return Ok(encoded);
    }
    charge(rows, remaining)?;
    if let Some(mask) = rows.as_mask() {
        // Write only logical bits, even for a slice with a non-byte-aligned offset.
        encoded.bitmap_rows = mask.len() as u32;
        encoded.bitmap = mask
            .bit_chunks()
            .iter_padded()
            .flat_map(u64::to_le_bytes)
            .take(mask.len().div_ceil(8))
            .collect();
    } else {
        encoded.runs = encode_runs(rows);
    }
    Ok(encoded)
}

fn encode_runs(rows: &RowSelection) -> Vec<u64> {
    let mut runs = Vec::new();
    for selector in rows.iter() {
        if runs.is_empty() && !selector.skip {
            runs.push(0);
        }
        runs.push(selector.row_count as u64);
    }
    runs
}

fn charge(rows: &RowSelection, remaining: &mut usize) -> Result<()> {
    *remaining = remaining
        .checked_sub(RequiredRowSelection::bytes(rows))
        .ok_or_else(|| {
            plan_datafusion_err!("required Parquet selections exceed the scan budget")
        })?;
    Ok(())
}

fn decode_exact(
    rows: r#gen::ParquetFileRows,
    remaining: &mut usize,
) -> Result<ParquetRowSelection> {
    let selected = if rows.bitmap_rows == 0 && rows.bitmap.is_empty() {
        // An initial zero skip does not allocate a selector in the result.
        decode_runs(&rows.runs, *remaining / size_of::<RowSelector>() + 1)?
    } else {
        let n = rows.bitmap_rows as usize;
        if !rows.runs.is_empty()
            || n == 0
            || n.div_ceil(8) != rows.bitmap.len()
            || rows.bitmap.len() > *remaining
        {
            return plan_err!("invalid Parquet selection bitmap");
        }
        let mask = BooleanBuffer::new(rows.bitmap.into(), 0, n);
        ParquetRowSelection::new(RowSelection::from_boolean_buffer(mask))
    };
    charge(selected.selection(), remaining)?;
    Ok(selected)
}

impl RemoteExecutionCodec {
    /// A missing or oversized required selection is a plan error, never permission to
    /// return unfiltered rows. Optional hints keep their smaller, independent run budget.
    pub(crate) fn try_encode_file_selections<'a>(
        scanned: impl Iterator<Item = &'a PartitionedFile>,
    ) -> Result<(
        Option<r#gen::IcebergPositionDeletes>,
        Option<r#gen::ParquetRowSelections>,
    )> {
        let mut table_url = None;
        let mut files = vec![];
        let mut equality_sets = vec![];
        let mut encoded_sets = HashMap::new();
        let mut selected = vec![];
        let mut budget = MAX_SCAN_RUNS;
        let mut bytes = RequiredRowSelection::MAX_BYTES;
        let mut seen = HashMap::new();
        let mut scanned = scanned.peekable();
        let required = scanned
            .peek()
            .is_some_and(|f| f.extensions.contains::<RequiredRowSelection>());
        for (index, file) in scanned.enumerate() {
            let exact = file.extensions.get::<RequiredRowSelection>();
            if required != exact.is_some() {
                return plan_err!("incomplete set of required Parquet selections");
            }
            if let Some(deletes) = PositionDeletes::of(file) {
                table_url.get_or_insert_with(|| deletes.table_url().to_string());
                let equality = deletes
                    .equality()
                    .map(|equality| -> Result<_> {
                        let set = match encoded_sets.entry(Arc::as_ptr(equality.set())) {
                            Entry::Occupied(known) => *known.get(),
                            Entry::Vacant(new) => {
                                equality_sets.push(equality.set().encode()?);
                                *new.insert(equality_sets.len() as u32 - 1)
                            }
                        };
                        Ok(r#gen::IcebergFileEqualityDeletes {
                            set,
                            files: equality.files().to_vec(),
                            data_sequence_number: equality.data_sequence_number(),
                        })
                    })
                    .transpose()?;
                files.push(r#gen::IcebergFilePositionDeletes {
                    file: index as u64,
                    data_file_path: deletes.data_file_path().to_string(),
                    delete_files_json: deletes.encode_delete_files()?,
                    equality,
                });
            }
            let Some(hint) = file.extensions.get::<ParquetRowSelection>() else {
                if required {
                    return plan_err!("missing required Parquet selection");
                }
                continue;
            };
            if let Some(exact) = exact {
                let key = (&file.object_meta.location, std::ptr::from_ref(hint));
                let first = *seen.entry(key).or_insert(index as u64);
                let reuse = (first != index as u64).then_some(first);
                let mut rows = exact_rows(index as u64, hint.selection(), reuse, &mut bytes)?;
                rows.parquet_suffix = exact
                    .parquet_suffix
                    .and_then(|n| n.try_into().ok())
                    .unwrap_or_default();
                selected.push(rows);
            } else if hint.selection().as_mask().is_none()
                && hint.selection().iter().count() <= budget.min(MAX_FILE_RUNS)
            {
                let runs = encode_runs(hint.selection());
                if (2..=budget.min(MAX_FILE_RUNS)).contains(&runs.len()) {
                    budget -= runs.len();
                    selected.push(r#gen::ParquetFileRows {
                        file: index as u64,
                        runs,
                        ..Default::default()
                    });
                }
            }
        }
        Ok((
            table_url.map(|table_url| r#gen::IcebergPositionDeletes {
                table_url,
                files,
                equality_sets_json: equality_sets,
            }),
            (!selected.is_empty()).then_some(r#gen::ParquetRowSelections {
                files: selected,
                required,
            }),
        ))
    }

    pub(crate) fn try_decode_file_selections(
        ctx: &TaskContext,
        file_groups: Vec<FileGroup>,
        position_deletes: Option<r#gen::IcebergPositionDeletes>,
        row_selections: Option<r#gen::ParquetRowSelections>,
    ) -> Result<Vec<FileGroup>> {
        if position_deletes.is_none() && row_selections.is_none() {
            return Ok(file_groups);
        }
        let reader = position_deletes
            .as_ref()
            .map(|deletes| {
                let runtime = ctx.runtime_env();
                let config = ctx.session_config();
                let reader = PositionDeleteReader::try_new(&runtime, config, &deletes.table_url)?;
                if deletes.equality_sets_json.is_empty() {
                    return Ok(reader);
                }
                reader.with_equality_deletes(&runtime, config)
            })
            .transpose()?;
        let equality_sets = (position_deletes.iter())
            .flat_map(|deletes| &deletes.equality_sets_json)
            .map(|set| EqualityDeleteSet::try_decode(set).map(Arc::new))
            .collect::<Result<Vec<_>>>()?;
        let mut deletes = position_deletes
            .into_iter()
            .flat_map(|p| p.files)
            .peekable();
        let required = row_selections.as_ref().is_some_and(|s| s.required);
        let mut selections = row_selections.into_iter().flat_map(|s| s.files).peekable();
        let mut bytes = RequiredRowSelection::MAX_BYTES;
        let mut seen = HashMap::<u64, (_, Arc<ParquetRowSelection>)>::new();
        let mut index = 0;
        let mut budget = MAX_SCAN_RUNS;
        let file_groups = file_groups
            .into_iter()
            .map(|group| {
                let statistics = group.file_statistics(None).cloned();
                let files = group
                    .into_inner()
                    .into_iter()
                    .map(|mut file| {
                        if let Some(reader) = &reader
                            && let Some(deletes) = deletes.next_if(|deletes| deletes.file == index)
                        {
                            let equality = deletes
                                .equality
                                .map(|equality| {
                                    let set = (equality_sets.get(equality.set as usize))
                                        .ok_or_else(|| {
                                            plan_datafusion_err!("unknown equality delete set")
                                        })?;
                                    FileEqualityDeletes::try_new(
                                        Arc::clone(set),
                                        equality.files,
                                        equality.data_sequence_number,
                                        file.object_meta.clone(),
                                    )
                                })
                                .transpose()?;
                            let deletes = PositionDeletes::try_decode(
                                reader.clone(),
                                deletes.data_file_path,
                                &deletes.delete_files_json,
                            )?
                            .with_equality(equality);
                            file.extensions.insert(deletes.into_extension());
                        }
                        let rows = selections.next_if(|rows| rows.file == index);
                        if required {
                            let rows = rows.ok_or_else(|| {
                                plan_datafusion_err!("missing required Parquet selection")
                            })?;
                            let suffix = u64::from(rows.parquet_suffix);
                            let parquet_suffix = ((8
                                ..=object_store::OBJECT_STORE_COALESCE_DEFAULT)
                                .contains(&suffix)
                                && suffix <= file.object_meta.size)
                                .then_some(suffix as usize);
                            let selection = if let Some(previous) = rows.reuse_file {
                                let Some((path, selection)) = seen.get(&previous) else {
                                    return plan_err!("unknown Parquet selection reference");
                                };
                                if path != &file.object_meta.location
                                    || !rows.runs.is_empty()
                                    || !rows.bitmap.is_empty()
                                    || rows.bitmap_rows != 0
                                {
                                    return plan_err!("invalid Parquet selection reference");
                                }
                                Arc::clone(selection)
                            } else {
                                let selection = Arc::new(decode_exact(rows, &mut bytes)?);
                                seen.insert(
                                    index,
                                    (file.object_meta.location.clone(), Arc::clone(&selection)),
                                );
                                selection
                            };
                            file.extensions.insert_arc(selection);
                            file.extensions
                                .insert(RequiredRowSelection { parquet_suffix });
                            if let Some(suffix) = parquet_suffix {
                                file.metadata_size_hint = Some(suffix);
                            }
                        } else if let Some(rows) = rows {
                            if rows.reuse_file.is_some()
                                || !rows.bitmap.is_empty()
                                || rows.bitmap_rows != 0
                            {
                                return plan_err!("invalid optional Parquet selection");
                            }
                            budget = budget.checked_sub(rows.runs.len()).ok_or_else(|| {
                                plan_datafusion_err!("too many Parquet selection runs")
                            })?;
                            file.extensions
                                .insert(decode_runs(&rows.runs, MAX_FILE_RUNS)?);
                        }
                        index += 1;
                        Ok(file)
                    })
                    .collect::<Result<Vec<_>>>()?;
                let group = FileGroup::new(files);
                Ok(match statistics {
                    Some(statistics) => group.with_statistics(Arc::new(statistics)),
                    None => group,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if deletes.next().is_some() || selections.next().is_some() {
            return plan_err!("row selections of files that the scan does not read");
        }
        Ok(file_groups)
    }
}

#[cfg(test)]
mod selection_tests {
    use super::*;

    #[test]
    fn invalid_runs_are_rejected() {
        let decode_runs = |runs: &[u64]| super::decode_runs(runs, MAX_FILE_RUNS);
        assert!(decode_runs(&[1]).is_err());
        assert!(decode_runs(&[1, 0]).is_err());
        assert!(decode_runs(&[1, u64::MAX]).is_err());
        assert!(decode_runs(&vec![1; MAX_FILE_RUNS + 1]).is_err());
    }

    #[test]
    fn fragmented_hints_are_omitted_without_displacing_other_files() -> Result<()> {
        let fragmented = RowSelection::from_consecutive_ranges(
            (1..=MAX_FILE_RUNS).step_by(2).map(|n| n..n + 1),
            MAX_FILE_RUNS + 1,
        );
        let files = [
            PartitionedFile::new("a", 1).with_extension(ParquetRowSelection::new(fragmented)),
            PartitionedFile::new("b", 2).with_extension(decode_runs(&[1, 2, 3], MAX_FILE_RUNS)?),
        ];
        let (deletes, rows) = RemoteExecutionCodec::try_encode_file_selections(files.iter())?;
        assert!(deletes.is_none());
        let rows = rows.ok_or_else(|| plan_datafusion_err!("missing rows"))?;
        assert_eq!(rows.files.len(), 1);
        assert_eq!(rows.files[0].file, 1);
        assert_eq!(rows.files[0].runs, [1, 2, 3]);
        Ok(())
    }

    fn required(path: &str, rows: RowSelection) -> PartitionedFile {
        PartitionedFile::new(path, 100)
            .with_extension(ParquetRowSelection::new(rows))
            .with_extension(RequiredRowSelection::default())
    }

    #[test]
    fn an_exact_bitmap_travels_once_for_split_ranges_even_when_sliced() -> Result<()> {
        let ctx = TaskContext::default();
        for bits in [1, 7, 8, 63, 64, 65, 127, 131_071] {
            let mask = BooleanBuffer::collect_bool(bits + 11, |i| i % 3 == 1).slice(7, bits);
            let original = required("dense", RowSelection::from_boolean_buffer(mask.clone()));
            let sparse = RowSelection::from_consecutive_ranges([0..1, 4..7].into_iter(), 20);
            let files = [
                original.clone().with_range(0, 45),
                required("sparse", sparse.clone()),
                original.with_range(45, 100),
            ];
            let (_, encoded) = RemoteExecutionCodec::try_encode_file_selections(files.iter())?;
            let rows = encoded.ok_or_else(|| plan_datafusion_err!("missing required rows"))?;
            assert!(rows.required);
            assert_eq!(rows.files[0].bitmap.len(), bits.div_ceil(8));
            assert!(rows.files[0].runs.is_empty());
            assert_eq!(rows.files[1].runs, [0, 1, 3, 3, 13]);
            assert_eq!(rows.files[2].reuse_file, Some(0));
            assert!(rows.files[2].bitmap.is_empty());
            let groups = vec![
                FileGroup::new(vec![PartitionedFile::new("dense", 100).with_range(0, 45)]),
                FileGroup::new(vec![
                    PartitionedFile::new("sparse", 100),
                    PartitionedFile::new("dense", 100).with_range(45, 100),
                ]),
            ];
            let decoded =
                RemoteExecutionCodec::try_decode_file_selections(&ctx, groups, None, Some(rows))?;
            let selected = decoded
                .iter()
                .flat_map(FileGroup::iter)
                .map(|file| {
                    assert!(file.extensions.contains::<RequiredRowSelection>());
                    file.extensions
                        .get_arc::<ParquetRowSelection>()
                        .ok_or_else(|| plan_datafusion_err!("missing selection"))
                })
                .collect::<Result<Vec<_>>>()?;
            assert!(Arc::ptr_eq(&selected[0], &selected[2]));
            assert_eq!(selected[0].selection().as_mask(), Some(&mask));
            assert_eq!(selected[1].selection(), &sparse);
        }
        Ok(())
    }

    #[test]
    fn incomplete_or_malformed_required_selections_are_never_ignored() -> Result<()> {
        let ctx = TaskContext::default();
        let files = [
            PartitionedFile::new("a", 100),
            PartitionedFile::new("b", 100),
        ];
        let missing = files[0]
            .clone()
            .with_extension(RequiredRowSelection::default());
        assert!(RemoteExecutionCodec::try_encode_file_selections([&missing].into_iter()).is_err());
        let marked = required(
            "b",
            RowSelection::from_boolean_buffer(BooleanBuffer::new_set(11)),
        );
        assert!(
            RemoteExecutionCodec::try_encode_file_selections([&files[0], &marked].into_iter())
                .is_err()
        );
        let (_, valid) =
            RemoteExecutionCodec::try_encode_file_selections([&marked, &marked].into_iter())?;
        let valid = valid.ok_or_else(|| plan_datafusion_err!("missing rows"))?;
        let invalid = |rows| {
            let groups = vec![FileGroup::new(files.to_vec())];
            assert!(
                RemoteExecutionCodec::try_decode_file_selections(&ctx, groups, None, Some(rows))
                    .is_err()
            );
        };
        invalid(valid.clone()); // A range cannot refer to another object.
        let mut rows = valid.clone();
        rows.files.pop();
        invalid(rows);
        let mut rows = valid.clone();
        rows.files[0].bitmap_rows = 24;
        invalid(rows);
        let mut rows = valid;
        rows.files[0].runs = vec![0, 11];
        invalid(rows);
        assert!(
            decode_exact(
                r#gen::ParquetFileRows {
                    bitmap: vec![1],
                    bitmap_rows: 9,
                    ..Default::default()
                },
                &mut 64
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn oversized_required_selections_cannot_be_silently_truncated() -> Result<()> {
        let bits = RequiredRowSelection::MAX_BYTES * 8;
        let mask = BooleanBuffer::new_set(bits);
        let a = required("a", RowSelection::from_boolean_buffer(mask));
        let b = required("b", RowSelection::from(vec![RowSelector::select(10)]));
        let (_, rows) = RemoteExecutionCodec::try_encode_file_selections([&a, &a].into_iter())?;
        let rows = rows.ok_or_else(|| plan_datafusion_err!("missing rows"))?;
        assert_eq!(rows.files.len(), 2);
        assert_eq!(rows.files[1].reuse_file, Some(0));
        assert!(RemoteExecutionCodec::try_encode_file_selections([&a, &b].into_iter()).is_err());
        Ok(())
    }
}
