//! Merges the deletion vectors a commit adds for the same data file, as Iceberg's
//! `MergingSnapshotProducer.mergeDVs` does, so that a snapshot has at most one per data file.

use std::collections::HashMap;

use roaring::RoaringTreemap;
use url::Url;

use crate::io::StoreContext;
use crate::io::deletion_vector::{
    DeletionVector, TARGET_PUFFIN_SIZE, read_deletion_vector, write_deletion_vectors,
};
use crate::operations::write::uncommitted::UncommittedFiles;
use crate::spec::DataFile;

/// Returns `files` with the deletion vectors of each data file combined into one, and the
/// locations of the Puffin files written for the combined ones.
pub(crate) async fn merge_duplicate_deletion_vectors(
    store: &StoreContext,
    files: Vec<DataFile>,
) -> Result<(Vec<DataFile>, Vec<String>), String> {
    let mut vectors_by_file = HashMap::<String, usize>::new();
    for file in files.iter().filter(|file| file.is_deletion_vector()) {
        if let Some(path) = &file.referenced_data_file {
            *vectors_by_file.entry(path.clone()).or_default() += 1;
        }
    }
    if vectors_by_file.values().all(|count| *count < 2) {
        return Ok((files, vec![]));
    }
    let mut merged = Vec::with_capacity(files.len());
    let mut duplicates = HashMap::<String, Vec<DataFile>>::new();
    for file in files {
        match file
            .referenced_data_file
            .as_ref()
            .filter(|path| file.is_deletion_vector() && vectors_by_file[*path] > 1)
        {
            Some(path) => duplicates.entry(path.clone()).or_default().push(file),
            None => merged.push(file),
        }
    }
    let mut written = Vec::new();
    let mut uploads = UncommittedFiles::default();
    for (path, vectors) in duplicates {
        let mut positions = RoaringTreemap::new();
        for vector in &vectors {
            let (Some(offset), Some(size)) = (vector.content_offset, vector.content_size_in_bytes)
            else {
                return Err(format!(
                    "Iceberg deletion vector {} has no blob range",
                    vector.file_path
                ));
            };
            positions |= read_deletion_vector(
                store,
                &vector.file_path,
                offset as u64..(offset + size) as u64,
                vector.record_count,
            )
            .await
            .map_err(|error| error.to_string())?;
        }
        let first = &vectors[0];
        // The combined vector goes next to the first of the vectors it replaces.
        let directory = first
            .file_path
            .rsplit_once('/')
            .map(|(directory, _)| format!("{directory}/"))
            .ok_or_else(|| format!("invalid Iceberg deletion vector path {}", first.file_path))?;
        let directory = Url::parse(&directory).map_err(|error| error.to_string())?;
        let directory_store =
            StoreContext::new(store.base.clone(), &directory).map_err(|error| error.to_string())?;
        let mut files = write_deletion_vectors(
            &directory_store,
            &directory.into(),
            vec![DeletionVector {
                referenced_data_file: path,
                partition_spec_id: first.partition_spec_id,
                partition: first.partition.clone(),
                positions,
            }],
            TARGET_PUFFIN_SIZE,
        )
        .await
        .map_err(|error| error.to_string())?;
        uploads.add(&directory_store, &files);
        written.extend(files.iter().map(|file| file.file_path.clone()));
        merged.append(&mut files);
    }
    uploads.hand_on();
    Ok((merged, written))
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[tokio::test]
    async fn vectors_for_one_data_file_combine_into_one() {
        let url = Url::parse("memory:///table/data/").expect("URL");
        let store = StoreContext::new(Arc::new(object_store::memory::InMemory::new()), &url)
            .expect("store");
        let vector = |data_file: &str, positions: &[u64]| DeletionVector {
            referenced_data_file: data_file.to_string(),
            partition_spec_id: 0,
            partition: vec![],
            positions: RoaringTreemap::from_iter(positions.iter().copied()),
        };
        let files = write_deletion_vectors(
            &store,
            &url.clone().into(),
            vec![
                vector("memory:///table/data/a.parquet", &[1, 2]),
                vector("memory:///table/data/b.parquet", &[0]),
                vector("memory:///table/data/a.parquet", &[2, 7]),
            ],
            TARGET_PUFFIN_SIZE,
        )
        .await
        .expect("vectors");
        let (merged, written) = merge_duplicate_deletion_vectors(&store, files)
            .await
            .expect("merge");
        assert_eq!(merged.len(), 2);
        assert_eq!(written.len(), 1);
        let combined = merged
            .iter()
            .find(|file| {
                file.referenced_data_file.as_deref() == Some("memory:///table/data/a.parquet")
            })
            .expect("combined vector");
        assert_eq!(combined.record_count, 3);
        let (offset, size) = combined
            .content_offset
            .zip(combined.content_size_in_bytes)
            .expect("combined vector range");
        let positions = read_deletion_vector(
            &store,
            &combined.file_path,
            offset as u64..(offset + size) as u64,
            combined.record_count,
        )
        .await
        .expect("read");
        assert_eq!(positions.iter().collect::<Vec<_>>(), vec![1, 2, 7]);
    }
}
