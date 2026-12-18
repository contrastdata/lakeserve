use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_common::{Result, exec_err};

use super::action_schema::CommitMeta;
use super::{IcebergEqualityDeleteWriterExec, IcebergWriterExec};

#[derive(Debug, Default)]
pub struct WriterCompletions {
    groups: BTreeMap<String, (usize, BTreeSet<usize>)>,
    planned: bool,
    metadata_only: bool,
}

impl WriterCompletions {
    pub fn for_plan(plan: &Arc<dyn ExecutionPlan>) -> Result<Self> {
        let mut out = Self::default();
        plan.apply(|node| {
            let id = if let Some(writer) = node.downcast_ref::<IcebergWriterExec>() {
                Some(&writer.writer_id)
            } else {
                node.downcast_ref::<IcebergEqualityDeleteWriterExec>()
                    .map(|writer| &writer.writer_id)
            };
            if let Some(id) = id {
                out.groups.insert(
                    id.clone(),
                    (
                        node.output_partitioning().partition_count(),
                        BTreeSet::new(),
                    ),
                );
                return Ok(TreeNodeRecursion::Jump);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        out.planned = !out.groups.is_empty();
        out.metadata_only = !out.planned;
        Ok(out)
    }

    /// Discard an attempt's observations, keeping only the planned identities.
    pub fn reset(&mut self) {
        if self.planned {
            for (_, seen) in self.groups.values_mut() {
                seen.clear();
            }
        } else {
            self.groups.clear();
        }
    }

    pub fn observe(&mut self, meta: &CommitMeta) -> Result<()> {
        if meta.writer_partitions == 0 && meta.writer_id.is_empty() && self.metadata_only {
            return Ok(());
        }
        if meta.writer_id.is_empty() || meta.writer_partitions == 0 {
            return exec_err!(
                "Iceberg writer completion identity is missing; incompatible writer protocol"
            );
        }
        if meta.writer_partition >= meta.writer_partitions {
            return exec_err!("Iceberg writer partition is outside its completion range");
        }
        if self.planned && !self.groups.contains_key(&meta.writer_id) {
            return exec_err!("Iceberg completion does not belong to a planned writer");
        }
        let (expected, seen) = self
            .groups
            .entry(meta.writer_id.clone())
            .or_insert_with(|| (meta.writer_partitions, BTreeSet::new()));
        if *expected != meta.writer_partitions {
            return exec_err!("Iceberg writer partition count changed during execution");
        }
        if !seen.insert(meta.writer_partition) {
            return exec_err!("duplicate Iceberg writer partition completion");
        }
        Ok(())
    }

    pub fn finish(&self) -> Result<()> {
        if self.groups.is_empty() && !self.metadata_only {
            return exec_err!("Iceberg writer stream ended without any partition completions");
        }
        for (expected, seen) in self.groups.values() {
            if seen.len() != *expected {
                return exec_err!(
                    "Iceberg commit received the output of {} of {expected} writer partitions",
                    seen.len()
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn completion(id: &str, partition: usize, count: usize) -> CommitMeta {
        CommitMeta {
            writer_id: id.into(),
            writer_partition: partition,
            writer_partitions: count,
            ..Default::default()
        }
    }

    #[test]
    fn completion_requires_exact_partition_coverage() -> Result<()> {
        let mut tracker = WriterCompletions::default();
        assert!(tracker.finish().is_err());
        tracker.observe(&completion("worker-a", 1, 2))?;
        assert!(tracker.finish().is_err());
        assert!(tracker.observe(&completion("worker-a", 1, 2)).is_err());
        assert!(tracker.observe(&completion("worker-a", 2, 2)).is_err());
        assert!(tracker.observe(&completion("worker-a", 0, 3)).is_err());
        tracker.observe(&completion("worker-a", 0, 2))?;
        tracker.observe(&completion("worker-b", 0, 1))?;
        tracker.finish()?;
        assert!(tracker.observe(&completion("", 0, 1)).is_err());
        Ok(())
    }

    #[test]
    fn absent_planned_writer_group_fails() -> Result<()> {
        let mut tracker = WriterCompletions {
            groups: BTreeMap::from([
                ("a".into(), (1, BTreeSet::new())),
                ("b".into(), (1, BTreeSet::new())),
            ]),
            planned: true,
            metadata_only: false,
        };
        tracker.observe(&completion("a", 0, 1))?;
        assert!(tracker.finish().is_err());
        assert!(tracker.observe(&completion("c", 0, 1)).is_err());
        tracker.reset();
        tracker.observe(&completion("b", 0, 1))?;
        assert!(tracker.finish().is_err());
        assert!(tracker.observe(&completion("c", 0, 1)).is_err());
        tracker.observe(&completion("a", 0, 1))?;
        tracker.finish()
    }
}
