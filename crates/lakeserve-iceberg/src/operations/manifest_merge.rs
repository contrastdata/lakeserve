//! Which manifests a snapshot merges, as Iceberg's `ManifestMergeManager` decides it: grouped by
//! partition spec, packed from the end to the target size, and merged unless a bin holding the
//! first (newest) manifest has fewer than the minimum count.

use std::collections::{BTreeMap, HashMap};

use crate::spec::ManifestFile;

const MERGE_ENABLED: &str = "commit.manifest-merge.enabled";
const TARGET_SIZE_BYTES: &str = "commit.manifest.target-size-bytes";
const MIN_COUNT_TO_MERGE: &str = "commit.manifest.min-count-to-merge";

/// The `commit.manifest*` table properties.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ManifestMergeConfig {
    pub enabled: bool,
    pub target_size_bytes: i64,
    pub min_count_to_merge: usize,
}

impl Default for ManifestMergeConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            target_size_bytes: 8 * 1024 * 1024,
            min_count_to_merge: 100,
        }
    }
}

impl ManifestMergeConfig {
    pub(crate) fn from_properties(properties: &HashMap<String, String>) -> Result<Self, String> {
        let default = Self::default();
        Ok(Self {
            enabled: property(properties, MERGE_ENABLED)?.unwrap_or(default.enabled),
            target_size_bytes: property(properties, TARGET_SIZE_BYTES)?
                .unwrap_or(default.target_size_bytes),
            min_count_to_merge: property(properties, MIN_COUNT_TO_MERGE)?
                .unwrap_or(default.min_count_to_merge),
        })
    }
}

fn property<T: std::str::FromStr>(
    properties: &HashMap<String, String>,
    key: &str,
) -> Result<Option<T>, String> {
    properties
        .get(key)
        .map(|value| {
            value
                .trim()
                .to_ascii_lowercase()
                .parse()
                .map_err(|_| format!("invalid Iceberg table property {key}={value}"))
        })
        .transpose()
}

/// One output of merging: a manifest kept as is, or the manifests merged into one.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MergeOutput {
    Keep(usize),
    Merge { spec_id: i32, inputs: Vec<usize> },
}

/// Plans the merge of `manifests`, whose first element is the newest, by index.
pub(crate) fn plan_merge(
    manifests: &[ManifestFile],
    config: &ManifestMergeConfig,
) -> Vec<MergeOutput> {
    if !config.enabled || manifests.is_empty() {
        return (0..manifests.len()).map(MergeOutput::Keep).collect();
    }
    // Specs in descending id order, as Iceberg groups them.
    let mut groups = BTreeMap::<std::cmp::Reverse<i32>, Vec<usize>>::new();
    for (index, manifest) in manifests.iter().enumerate() {
        groups
            .entry(std::cmp::Reverse(manifest.partition_spec_id))
            .or_default()
            .push(index);
    }
    let mut outputs = Vec::new();
    for (std::cmp::Reverse(spec_id), group) in groups {
        let weights = group
            .iter()
            .map(|&index| manifests[index].manifest_length)
            .collect::<Vec<_>>();
        for bin in pack_end(&weights, config.target_size_bytes) {
            let inputs = bin
                .into_iter()
                .map(|position| group[position])
                .collect::<Vec<_>>();
            if inputs.len() == 1
                || (inputs.contains(&0) && inputs.len() < config.min_count_to_merge)
            {
                outputs.extend(inputs.into_iter().map(MergeOutput::Keep));
            } else {
                outputs.push(MergeOutput::Merge { spec_id, inputs });
            }
        }
    }
    outputs
}

/// Iceberg's `ListPacker.packEnd` with a lookback of one: items are packed in order from the
/// end, so that the bin holding the first item is the one left short.
fn pack_end(weights: &[i64], target: i64) -> Vec<Vec<usize>> {
    let mut bins = Vec::new();
    let mut bin = Vec::new();
    let mut weight = 0i64;
    for index in (0..weights.len()).rev() {
        if !bin.is_empty() && weight.saturating_add(weights[index]) > target {
            bins.push(std::mem::take(&mut bin));
            weight = 0;
        }
        bin.push(index);
        weight = weight.saturating_add(weights[index]);
    }
    if !bin.is_empty() {
        bins.push(bin);
    }
    bins.reverse();
    for bin in &mut bins {
        bin.reverse();
    }
    bins
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::spec::ManifestContentType;

    fn manifest(spec_id: i32, length: i64) -> ManifestFile {
        ManifestFile {
            manifest_path: format!("m-{spec_id}-{length}"),
            manifest_length: length,
            partition_spec_id: spec_id,
            content: ManifestContentType::Data,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: 1,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(1),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            partitions: None,
            key_metadata: None,
            first_row_id: None,
        }
    }

    fn config(target_size_bytes: i64, min_count_to_merge: usize) -> ManifestMergeConfig {
        ManifestMergeConfig {
            enabled: true,
            target_size_bytes,
            min_count_to_merge,
        }
    }

    #[test]
    fn properties_override_the_defaults() {
        let properties = HashMap::from([
            (MERGE_ENABLED.to_string(), "false".to_string()),
            (TARGET_SIZE_BYTES.to_string(), "1024".to_string()),
            (MIN_COUNT_TO_MERGE.to_string(), "5".to_string()),
        ]);
        assert_eq!(
            ManifestMergeConfig::from_properties(&properties).unwrap(),
            ManifestMergeConfig {
                enabled: false,
                target_size_bytes: 1024,
                min_count_to_merge: 5,
            }
        );
        assert_eq!(
            ManifestMergeConfig::from_properties(&HashMap::new()).unwrap(),
            ManifestMergeConfig::default()
        );
    }

    #[test]
    fn packing_from_the_end_leaves_the_first_bin_short() {
        assert_eq!(pack_end(&[1, 3, 3, 3], 6), vec![vec![0, 1], vec![2, 3]]);
        assert_eq!(pack_end(&[5, 5, 5], 6), vec![vec![0], vec![1], vec![2]]);
        assert_eq!(pack_end(&[10, 1], 6), vec![vec![0], vec![1]]);
    }

    #[test]
    fn the_bin_with_the_new_manifest_waits_for_the_minimum_count() {
        let manifests = (0..4).map(|_| manifest(0, 1)).collect::<Vec<_>>();
        assert_eq!(
            plan_merge(&manifests, &config(100, 5)),
            (0..4).map(MergeOutput::Keep).collect::<Vec<_>>()
        );
        assert_eq!(
            plan_merge(&manifests, &config(100, 4)),
            vec![MergeOutput::Merge {
                spec_id: 0,
                inputs: vec![0, 1, 2, 3]
            }]
        );
        // A full bin of older manifests merges whatever the count.
        assert_eq!(
            plan_merge(&manifests, &config(2, 100)),
            vec![
                MergeOutput::Keep(0),
                MergeOutput::Keep(1),
                MergeOutput::Merge {
                    spec_id: 0,
                    inputs: vec![2, 3]
                },
            ]
        );
    }

    #[test]
    fn manifests_merge_within_their_partition_spec_newest_spec_first() {
        let manifests = vec![
            manifest(0, 1),
            manifest(1, 1),
            manifest(0, 1),
            manifest(1, 1),
        ];
        assert_eq!(
            plan_merge(&manifests, &config(100, 2)),
            vec![
                MergeOutput::Merge {
                    spec_id: 1,
                    inputs: vec![1, 3]
                },
                MergeOutput::Merge {
                    spec_id: 0,
                    inputs: vec![0, 2]
                },
            ]
        );
        let disabled = ManifestMergeConfig {
            enabled: false,
            ..config(100, 2)
        };
        assert_eq!(plan_merge(&manifests, &disabled).len(), 4);
    }
}
