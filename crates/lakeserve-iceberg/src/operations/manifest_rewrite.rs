//! Rewriting the manifests of a snapshot for `rewrite_manifests`, as Iceberg's action for Spark
//! does: the files of one partition spec are listed in order of their partitions, in as many
//! manifests as their size needs, so that a filter on partitions reads few of them.

use futures::{StreamExt, TryStreamExt, stream};

use super::SnapshotProducer;
use super::manifest_merge::ManifestMergeConfig;
use super::manifests::MANIFEST_CONCURRENCY;
use super::statement::CommitStatement;
use crate::io::StoreContext;
use crate::spec::manifest::{ManifestEntry, ManifestWriterBuilder};
use crate::spec::{Literal, ManifestContentType, ManifestFile, PrimitiveLiteral, Summary};

/// Which manifests to rewrite, and how.
#[derive(Debug, Clone)]
pub(crate) struct ManifestRewrite {
    /// The partition spec of the manifests to rewrite.
    pub spec_id: i32,
    /// The places in that spec of the fields to order files by, before the others.
    pub order: Vec<usize>,
}

/// How many manifests a snapshot replaced by how many, and how many it kept.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RewrittenManifests {
    pub rewritten: usize,
    pub added: usize,
    kept: usize,
}

impl RewrittenManifests {
    /// `summary` with what Iceberg says of the manifests of such a snapshot.
    pub(super) fn add_to(self, summary: Summary) -> Summary {
        [
            ("manifests-created", self.added),
            ("manifests-kept", self.kept),
            ("manifests-replaced", self.rewritten),
            // Spark's action, which hands over whole manifests, counts no entries.
            ("entries-processed", 0),
        ]
        .into_iter()
        .fold(summary, |summary, (key, value)| {
            summary.with_property(key, value.to_string())
        })
    }
}

/// Manifests of one content to replace, by their places in the snapshot's list, and by how many.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct RewriteGroup {
    inputs: Vec<usize>,
    outputs: usize,
}

impl ManifestRewrite {
    /// The groups of `manifests` to rewrite. A manifest that would become one again is kept.
    pub(crate) fn plan(
        &self,
        manifests: &[ManifestFile],
        config: &ManifestMergeConfig,
    ) -> Vec<RewriteGroup> {
        let target = config.target_size_bytes.max(1).unsigned_abs();
        [ManifestContentType::Data, ManifestContentType::Deletes]
            .into_iter()
            .filter_map(|content| {
                let inputs = (manifests.iter().enumerate())
                    .filter(|(_, manifest)| {
                        manifest.content == content && manifest.partition_spec_id == self.spec_id
                    })
                    .map(|(index, _)| index)
                    .collect::<Vec<_>>();
                let size = (inputs.iter())
                    .map(|&index| manifests[index].manifest_length.max(0).unsigned_abs())
                    .fold(0, u64::saturating_add);
                let outputs = usize::try_from(size.div_ceil(target))
                    .unwrap_or(usize::MAX)
                    .max(1);
                (inputs.len() > 1 || (inputs.len() == 1 && outputs > 1))
                    .then_some(RewriteGroup { inputs, outputs })
            })
            .collect()
    }

    /// Orders files by their values of [`Self::order`], then by all of their partition's, nulls
    /// first.
    fn sort(&self, entries: &mut [ManifestEntry]) {
        fn value(entry: &ManifestEntry, place: usize) -> Option<&PrimitiveLiteral> {
            match entry.data_file.partition.get(place) {
                Some(Some(Literal::Primitive(value))) => Some(value),
                _ => None,
            }
        }
        entries.sort_by(|a, b| {
            let fields = a.data_file.partition.len().max(b.data_file.partition.len());
            (self.order.iter().copied().chain(0..fields))
                .map(|place| value(a, place).cmp(&value(b, place)))
                .find(|order| order.is_ne())
                .unwrap_or(std::cmp::Ordering::Equal)
        });
    }
}

impl SnapshotProducer<'_> {
    /// The manifests that list the files of `manifests` once `rewrite` is done. Each file keeps
    /// its snapshot, its sequence numbers and its row IDs.
    pub(super) async fn rewrite_manifests(
        &self,
        store: &StoreContext,
        statement: &mut CommitStatement,
        manifests: Vec<ManifestFile>,
        rewrite: &ManifestRewrite,
        config: &ManifestMergeConfig,
        sequence_number: i64,
    ) -> Result<(Vec<ManifestFile>, RewrittenManifests), String> {
        let snapshot_id = statement.snapshot_id();
        let mut counts = RewrittenManifests::default();
        let mut replaced = vec![false; manifests.len()];
        let mut output = vec![];
        for RewriteGroup { inputs, outputs } in rewrite.plan(&manifests, config) {
            let mut metadata = self.merge_metadata(rewrite.spec_id).ok_or_else(|| {
                format!(
                    "Iceberg manifests of partition spec {} cannot be rewritten: the table's \
                     current schema lacks a column that it partitions by",
                    rewrite.spec_id
                )
            })?;
            metadata.content = manifests[inputs[0]].content.clone();
            let loads = (inputs.iter())
                .map(|&index| {
                    let file = &manifests[index];
                    async move {
                        let manifest = crate::io::load_manifest(store, &file.manifest_path)
                            .await
                            .map_err(|error| error.to_string())?;
                        Self::live_entries(&manifest, file)
                    }
                })
                .collect::<Vec<_>>();
            let mut entries = stream::iter(loads)
                .buffered(MANIFEST_CONCURRENCY)
                .try_concat()
                .await?;
            rewrite.sort(&mut entries);
            let length = entries.len().div_ceil(outputs).max(1);
            let mut entries = entries.into_iter().peekable();
            while entries.peek().is_some() {
                let mut writer =
                    ManifestWriterBuilder::new(Some(snapshot_id), None, metadata.clone()).build();
                for entry in entries.by_ref().take(length) {
                    writer.add_existing_entry(entry)?;
                }
                let location = self.pend_manifest(statement, writer, None)?;
                let pending = statement.pending(&location).ok_or_else(|| {
                    format!("rewritten Iceberg manifest {location} is not pending")
                })?;
                output.push(pending.stamped(sequence_number));
                counts.added += 1;
            }
            counts.rewritten += inputs.len();
            for index in inputs {
                replaced[index] = true;
            }
        }
        let kept = (manifests.into_iter().zip(replaced))
            .filter(|(manifest, replaced)| {
                !replaced && super::manifests::should_keep(manifest, snapshot_id)
            })
            .map(|(manifest, _)| manifest);
        let rewritten = output.len();
        output.extend(kept);
        counts.kept = output.len() - rewritten;
        Ok((output, counts))
    }
}
