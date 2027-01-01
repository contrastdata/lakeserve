//! Writes of files that replace others: `INSERT OVERWRITE` and its like.

use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt::{self, Formatter};
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, RecordBatch, StringArray};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::listing::helpers::parse_partitions_for_path;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{Distribution, PhysicalExpr};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_common::{DataFusionError, Result, exec_err, internal_err};
use datafusion_datasource::ListingTableUrl;
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::ObjectStore;
use object_store::path::Path;

/// The partitions of a table of files for which a condition holds.
#[derive(Debug, Clone)]
pub(super) struct MatchingPartitions {
    /// The condition, over `columns`.
    pub(super) condition: Arc<dyn PhysicalExpr>,
    /// The partition columns, in the order of the directories, with their types.
    pub(super) columns: SchemaRef,
}

/// The files that a write replaces.
#[derive(Debug, Clone)]
pub(super) enum Replaced {
    /// Everything under the path, whatever its format.
    All,
    Matching(MatchingPartitions),
    /// The partitions that the write has rows for.
    Written,
}

/// What [`FileReplaceExec`] does with the files that are there.
#[derive(Debug, Clone)]
pub(super) enum Replacement {
    Replace(Replaced),
    /// Writes nothing if a partition matches already.
    Unless(MatchingPartitions),
}

/// Runs its input, a write of files under a path, and then deletes the files that it replaces.
///
/// These are the files that were there when it started, so that the write can read them, and a
/// write that fails leaves them.
#[derive(Debug)]
pub struct FileReplaceExec {
    input: Arc<dyn ExecutionPlan>,
    path: ListingTableUrl,
    replacement: Replacement,
}

impl FileReplaceExec {
    pub(super) fn new(
        input: Arc<dyn ExecutionPlan>,
        path: ListingTableUrl,
        replacement: Replacement,
    ) -> Self {
        Self {
            input,
            path,
            replacement,
        }
    }
}

impl DisplayAs for FileReplaceExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        write!(f, "{}: path={}, ", self.name(), self.path.prefix())?;
        match &self.replacement {
            Replacement::Replace(Replaced::All) => write!(f, "replaces=all"),
            Replacement::Replace(Replaced::Written) => write!(f, "replaces=written partitions"),
            Replacement::Replace(Replaced::Matching(partitions)) => {
                write!(f, "replaces=[{}]", partitions.condition)
            }
            Replacement::Unless(partitions) => write!(f, "unless=[{}]", partitions.condition),
        }
    }
}

impl ExecutionPlan for FileReplaceExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        match &self.replacement {
            Replacement::Replace(Replaced::Matching(partitions))
            | Replacement::Unless(partitions) => f(&partitions.condition),
            Replacement::Replace(Replaced::All | Replaced::Written) => {
                Ok(TreeNodeRecursion::Continue)
            }
        }
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (Some(input), true) = (children.pop(), children.is_empty()) else {
            return internal_err!("{} requires exactly one child", self.name());
        };
        Ok(Arc::new(Self::new(
            input,
            self.path.clone(),
            self.replacement.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return exec_err!("{} has no partition {partition}", self.name());
        }
        let input = Arc::clone(&self.input);
        let path = self.path.clone();
        let replacement = self.replacement.clone();
        let output = async move {
            let store = context.runtime_env().object_store(&path)?;
            let store = store.as_ref();
            let found = files(store, &path).await?;
            let options = &context.session_config().options().execution;
            let no_value = &options.listing_table_hive_default_partition_name;
            let replaced = match &replacement {
                Replacement::Replace(Replaced::All | Replaced::Written) => found,
                Replacement::Replace(Replaced::Matching(partitions)) => {
                    partitions.files(&path, &found, no_value)?
                }
                Replacement::Unless(partitions) => {
                    match partitions.files(&path, &found, no_value)?.is_empty() {
                        true => vec![],
                        false => return Ok(vec![]),
                    }
                }
            };
            let output = input.execute(0, Arc::clone(&context))?;
            let output = output.try_collect::<Vec<_>>().await?;
            let replaced = match replacement {
                Replacement::Replace(Replaced::Written) => {
                    let now = files(store, &path).await?;
                    of_written_partitions(replaced, &now)
                }
                _ => replaced,
            };
            let replaced = futures::stream::iter(replaced).map(Ok).boxed();
            let deleted = store.delete_stream(replaced);
            deleted
                .try_for_each(|_| futures::future::ready(Ok(())))
                .await?;
            forget_listings(&context, &path);
            Ok::<_, DataFusionError>(output)
        };
        let output = output
            .into_stream()
            .map_ok(|batches| futures::stream::iter(batches).map(Ok))
            .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            output,
        )))
    }
}

/// The files under `path` now, whatever a session holds of an earlier listing.
async fn files(store: &dyn ObjectStore, path: &ListingTableUrl) -> Result<Vec<Path>> {
    let files = store.list(Some(path.prefix()));
    Ok(files.map_ok(|file| file.location).try_collect().await?)
}

/// Drops the kept listings that have files under `path`, which would name deleted ones.
fn forget_listings(context: &TaskContext, path: &ListingTableUrl) {
    let Some(listings) = context.runtime_env().cache_manager.get_list_files_cache() else {
        return;
    };
    let path = path.prefix();
    for listing in listings.list_entries().into_keys() {
        if listing.path.prefix_matches(path) || path.prefix_matches(&listing.path) {
            listings.remove(&listing);
        }
    }
}

/// Those of `before` in a directory that has a file `now` that is not one of them.
fn of_written_partitions(before: Vec<Path>, now: &[Path]) -> Vec<Path> {
    let directory = |file: &Path| {
        let mut parts = file.parts().collect::<Vec<_>>();
        parts.pop();
        Path::from_iter(parts)
    };
    let known = before.iter().collect::<HashSet<_>>();
    let written = now.iter().filter(|file| !known.contains(file));
    let written = written.map(directory).collect::<HashSet<_>>();
    before
        .into_iter()
        .filter(|file| written.contains(&directory(file)))
        .collect()
}

impl MatchingPartitions {
    /// Those of `files`, under `path`, that are in a matching partition.
    fn files(&self, path: &ListingTableUrl, files: &[Path], no_value: &str) -> Result<Vec<Path>> {
        let names = || self.columns.fields().iter().map(|x| x.name().as_str());
        let partitions = files.iter().map(|file| {
            let values = parse_partitions_for_path(path, file, names())?;
            (values.len() == self.columns.fields().len()).then_some(values)
        });
        let partitions = partitions.collect::<Vec<_>>();
        let text = |partition: &Option<Vec<Cow<str>>>, index: usize| {
            let text = partition.as_ref()?[index].as_ref();
            (text != no_value).then(|| text.to_string())
        };
        let options = CastOptions {
            safe: false,
            ..Default::default()
        };
        let columns = self.columns.fields().iter().enumerate();
        let columns = columns
            .map(|(index, field)| {
                let texts = partitions.iter().map(|partition| text(partition, index));
                let texts = Arc::new(texts.collect::<StringArray>()) as ArrayRef;
                Ok(cast_with_options(&texts, field.data_type(), &options)?)
            })
            .collect::<Result<Vec<_>>>()?;
        if files.is_empty() {
            return Ok(vec![]);
        }
        let values = RecordBatch::try_new(Arc::clone(&self.columns), columns)?;
        let matches = self.condition.evaluate(&values)?;
        let matches = matches.into_array(files.len())?;
        let matches = matches.as_boolean();
        let matches = matches
            .iter()
            .zip(&partitions)
            .map(|(matches, partition)| partition.is_some() && matches == Some(true));
        let found = matches.zip(files).filter(|(matches, _)| *matches);
        Ok(found.map(|(_, file)| file.clone()).collect())
    }
}
