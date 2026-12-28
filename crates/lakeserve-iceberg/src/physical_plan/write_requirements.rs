// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The distribution and ordering an Iceberg write requires of its input, following Iceberg's
//! Spark integration: `SparkWriteConf` chooses the distribution mode and `SparkWriteUtil` the
//! clustering and ordering for each command.

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion_common::{DataFusionError, Result, ScalarValue, ToDFSchema, internal_err, plan_err};
use lakeserve_source::datasource::{MERGE_FILE_COLUMN, MERGE_ROW_INDEX_COLUMN, RowLevelCommand};
use serde::{Deserialize, Serialize};

use crate::physical_plan::partition_transform_expr::IcebergPartitionTransformExpr;
use crate::physical_plan::write_context::IcebergWriteContext;
use crate::physical_plan::writer_options::IcebergWriterExecOptions;
use crate::row_level_metadata::{MERGE_FILE_METADATA_COLUMN, MERGE_PARTITION_SPEC_ID_COLUMN};
use crate::spec::{FormatVersion, NullOrder, PartitionSpec, SortDirection, SortOrder, Transform};

const WRITE_DISTRIBUTION_MODE: &str = "write.distribution-mode";
const DELETE_DISTRIBUTION_MODE: &str = "write.delete.distribution-mode";
const UPDATE_DISTRIBUTION_MODE: &str = "write.update.distribution-mode";
const MERGE_DISTRIBUTION_MODE: &str = "write.merge.distribution-mode";
pub(super) const FANOUT_ENABLED: &str = "write.spark.fanout.enabled";

/// How rows are spread across writers (`write.distribution-mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DistributionMode {
    None,
    Hash,
    Range,
}

impl FromStr for DistributionMode {
    type Err = DataFusionError;

    fn from_str(value: &str) -> Result<Self> {
        match value.to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "hash" => Ok(Self::Hash),
            "range" => Ok(Self::Range),
            _ => plan_err!("unknown Iceberg write distribution mode: {value}"),
        }
    }
}

/// The statement that writes, as the rules tell them apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteCommand {
    /// Appends and overwrites.
    Insert,
    /// A copy-on-write DELETE, UPDATE or MERGE, which rewrites data files.
    CopyOnWrite(RowLevelCommand),
    /// A merge-on-read DELETE, UPDATE or MERGE, which writes position deletes.
    PositionDelta(RowLevelCommand),
}

/// A value the distribution or ordering of a write refers to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteKey {
    /// A transform of a table column.
    Field {
        source_id: i32,
        transform: Transform,
    },
    /// The partition spec of the row's data file (`_spec_id`).
    SpecId,
    /// The partition of the row's data file (`_partition`).
    Partition,
    /// The row's data file (`_file`).
    File,
    /// The row's position in its data file (`_pos`).
    Position,
}

/// A key of an ordering.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteSortKey {
    pub key: WriteKey,
    pub descending: bool,
    pub nulls_first: bool,
}

impl WriteSortKey {
    fn ascending(key: WriteKey) -> Self {
        Self {
            key,
            descending: false,
            nulls_first: true,
        }
    }
}

/// How rows must be spread across writers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteDistribution {
    #[default]
    Unspecified,
    /// Rows with equal keys reach the same writer.
    Clustered(Vec<WriteKey>),
    /// Each writer receives a range of the ordering.
    Ordered(Vec<WriteSortKey>),
    /// Every row reaches one writer.
    Single,
}

/// The distribution and local ordering a write requires, and the writer it uses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteRequirements {
    pub distribution: WriteDistribution,
    pub ordering: Vec<WriteSortKey>,
    /// Whether a writer keeps a file open for every partition it sees, rather than one at a time
    /// over input clustered by partition.
    pub fanout: bool,
}

impl Default for WriteRequirements {
    fn default() -> Self {
        Self {
            distribution: WriteDistribution::Unspecified,
            ordering: vec![],
            fanout: true,
        }
    }
}

/// The table and options that the requirements of a write depend on.
pub struct WriteLayout<'a> {
    pub spec: &'a PartitionSpec,
    pub sort_order: &'a SortOrder,
    pub properties: &'a HashMap<String, String>,
    /// The `distribution-mode` write option.
    pub distribution_mode: Option<&'a str>,
    /// The `fanout-enabled` write option.
    pub fanout_enabled: Option<bool>,
    /// Whether position deletes are deletion vectors, of which a data file may have only one.
    pub deletion_vectors: bool,
}

impl WriteLayout<'_> {
    fn partitioned(&self) -> bool {
        !self.spec.is_unpartitioned()
    }

    fn sorted(&self) -> bool {
        !self.sort_order.is_unsorted()
    }

    fn fanout_enabled(&self, default: bool) -> Result<bool> {
        match self.fanout_enabled {
            Some(enabled) => Ok(enabled),
            None => self
                .properties
                .get(FANOUT_ENABLED)
                .map(|value| {
                    value.parse::<bool>().map_err(|_| {
                        DataFusionError::Plan(format!("invalid {FANOUT_ENABLED}: {value}"))
                    })
                })
                .transpose()
                .map(|enabled| enabled.unwrap_or(default)),
        }
    }

    /// The configured mode: the write option, then the table property.
    fn configured_mode(&self, property: &str) -> Result<Option<DistributionMode>> {
        self.distribution_mode
            .or_else(|| self.properties.get(property).map(String::as_str))
            .map(str::parse)
            .transpose()
    }

    /// `SparkWriteConf.adjustWriteDistributionMode`.
    fn adjusted(&self, mode: DistributionMode) -> DistributionMode {
        match mode {
            DistributionMode::Range if !self.partitioned() && !self.sorted() => {
                DistributionMode::None
            }
            DistributionMode::Hash if !self.partitioned() => DistributionMode::None,
            mode => mode,
        }
    }

    /// `SparkWriteConf.distributionMode`.
    fn insert_mode(&self) -> Result<DistributionMode> {
        Ok(match self.configured_mode(WRITE_DISTRIBUTION_MODE)? {
            Some(mode) => self.adjusted(mode),
            None if self.sorted() => DistributionMode::Range,
            None if self.partitioned() => DistributionMode::Hash,
            None => DistributionMode::None,
        })
    }

    /// `SparkWriteConf.copyOnWriteDistributionMode` and `positionDeltaDistributionMode`.
    pub fn distribution_mode(&self, command: WriteCommand) -> Result<DistributionMode> {
        let row_level_mode = |property| {
            self.configured_mode(property)
                .map(|mode| mode.unwrap_or(DistributionMode::Hash))
        };
        match command {
            WriteCommand::Insert => self.insert_mode(),
            WriteCommand::CopyOnWrite(RowLevelCommand::Merge) => {
                match self.configured_mode(MERGE_DISTRIBUTION_MODE)? {
                    Some(mode) => Ok(self.adjusted(mode)),
                    None if self.partitioned() => Ok(DistributionMode::Hash),
                    None => self.insert_mode(),
                }
            }
            WriteCommand::CopyOnWrite(command) | WriteCommand::PositionDelta(command) => {
                match command {
                    RowLevelCommand::Truncate | RowLevelCommand::Delete => {
                        row_level_mode(DELETE_DISTRIBUTION_MODE)
                    }
                    RowLevelCommand::Update => row_level_mode(UPDATE_DISTRIBUTION_MODE),
                    RowLevelCommand::Merge => row_level_mode(MERGE_DISTRIBUTION_MODE),
                }
            }
        }
    }

    /// Spark's `SparkWriteUtil.clustering`: the partition transforms.
    fn clustering(&self) -> Vec<WriteKey> {
        self.spec
            .fields()
            .iter()
            .filter(|field| field.transform != Transform::Void)
            .map(|field| WriteKey::Field {
                source_id: field.source_id,
                transform: field.transform,
            })
            .collect()
    }

    /// `SortOrderUtil.buildSortOrder`: the sort order, behind the partition transforms it does
    /// not already cluster by.
    fn ordering(&self) -> Vec<WriteSortKey> {
        if !self.sorted() && !self.partitioned() {
            return vec![];
        }
        let fields = self.spec.fields();
        let mut required = fields
            .iter()
            .filter(|field| field.transform != Transform::Void)
            .filter(|field| {
                // A finer transform of the same source clusters this one too.
                !fields.iter().any(|other| {
                    other != *field
                        && other.source_id == field.source_id
                        && other.transform.satisfies_order_of(&field.transform)
                })
            })
            .map(|field| (field.source_id, field.transform))
            .collect::<Vec<_>>();
        let sort_fields = if self.sorted() {
            self.sort_order.fields.as_slice()
        } else {
            &[]
        };
        for sort_field in sort_fields {
            let key = (sort_field.source_id, sort_field.transform);
            if let Some(index) = required.iter().position(|field| *field == key) {
                required.remove(index);
                continue;
            }
            required.retain(|(source_id, transform)| {
                !(*source_id == sort_field.source_id
                    && sort_field.transform.satisfies_order_of(transform))
            });
            break;
        }
        required
            .into_iter()
            .map(|(source_id, transform)| {
                WriteSortKey::ascending(WriteKey::Field {
                    source_id,
                    transform,
                })
            })
            .chain(sort_fields.iter().map(|field| WriteSortKey {
                key: WriteKey::Field {
                    source_id: field.source_id,
                    transform: field.transform,
                },
                descending: field.direction == SortDirection::Descending,
                nulls_first: field.null_order == NullOrder::First,
            }))
            .collect()
    }

    /// `SparkWriteUtil.writeOrdering`.
    fn write_ordering(&self) -> Result<Vec<WriteSortKey>> {
        Ok(if self.fanout_enabled(true)? && !self.sorted() {
            vec![]
        } else {
            self.ordering()
        })
    }

    /// Whether input in `ordering` arrives clustered by partition.
    fn clusters_by_partition(&self, ordering: &[WriteSortKey]) -> bool {
        let mut remaining = self.clustering();
        for sort in ordering {
            if remaining.is_empty() {
                break;
            }
            let WriteKey::Field {
                source_id,
                transform,
            } = &sort.key
            else {
                break;
            };
            let before = remaining.len();
            remaining.retain(|key| {
                !matches!(key, WriteKey::Field { source_id: id, transform: partition }
                    if id == source_id && transform.satisfies_order_of(partition))
            });
            if remaining.len() == before {
                break;
            }
        }
        remaining.is_empty()
    }

    /// The requirements of `command` under `mode`, from `SparkWriteUtil.writeRequirements`,
    /// `copyOnWriteRequirements` and `positionDeltaRequirements`.
    ///
    /// Position deltas never split one data file's deletes between writers: a range is
    /// planned as the hash clustering on the same keys, and with deletion vectors so is no
    /// distribution at all.
    pub fn requirements(
        &self,
        command: WriteCommand,
        mode: DistributionMode,
    ) -> Result<WriteRequirements> {
        use DistributionMode::{Hash, None, Range};
        use WriteDistribution::{Clustered, Ordered, Unspecified};
        let keys = |keys: &[WriteKey]| keys.to_vec();
        let ascending = |keys: &[WriteKey]| {
            keys.iter()
                .cloned()
                .map(WriteSortKey::ascending)
                .collect::<Vec<_>>()
        };
        let file_partition = [WriteKey::SpecId, WriteKey::Partition, WriteKey::File];
        let spec_partition = &file_partition[..2];
        let position_deletes = ascending(&[
            WriteKey::SpecId,
            WriteKey::Partition,
            WriteKey::File,
            WriteKey::Position,
        ]);
        let (distribution, ordering) = match command {
            WriteCommand::Insert | WriteCommand::CopyOnWrite(RowLevelCommand::Merge) => {
                let distribution = match mode {
                    None => Unspecified,
                    Hash => Clustered(self.clustering()),
                    Range => Ordered(self.ordering()),
                };
                (distribution, self.write_ordering()?)
            }
            WriteCommand::CopyOnWrite(_) => {
                let distribution = match mode {
                    None => Unspecified,
                    Hash if self.partitioned() => Clustered(self.clustering()),
                    Hash => Clustered(vec![WriteKey::File]),
                    Range if self.partitioned() || self.sorted() => Ordered(self.ordering()),
                    Range => Ordered(ascending(&[WriteKey::File, WriteKey::Position])),
                };
                (distribution, self.write_ordering()?)
            }
            WriteCommand::PositionDelta(command) => {
                let clustering = match command {
                    RowLevelCommand::Update | RowLevelCommand::Merge => {
                        let prefix = if self.partitioned() {
                            spec_partition
                        } else {
                            &file_partition[..]
                        };
                        [keys(prefix), self.clustering()].concat()
                    }
                    RowLevelCommand::Delete | RowLevelCommand::Truncate if self.partitioned() => {
                        keys(spec_partition)
                    }
                    RowLevelCommand::Delete | RowLevelCommand::Truncate => keys(&file_partition),
                };
                let distribution = match mode {
                    None if !self.deletion_vectors => Unspecified,
                    _ => Clustered(clustering),
                };
                let ordering = match command {
                    RowLevelCommand::Update | RowLevelCommand::Merge => {
                        if self.fanout_enabled(true)? && !self.sorted() {
                            vec![]
                        } else {
                            [position_deletes, self.ordering()].concat()
                        }
                    }
                    RowLevelCommand::Delete | RowLevelCommand::Truncate => {
                        if self.fanout_enabled(true)? {
                            vec![]
                        } else {
                            position_deletes
                        }
                    }
                };
                (distribution, ordering)
            }
        };
        // `SparkWriteConf.useFanoutWriter`; a clustered writer also needs input that the
        // ordering clusters by partition.
        let fanout =
            self.fanout_enabled(ordering.is_empty())? || !self.clusters_by_partition(&ordering);
        Ok(WriteRequirements {
            distribution,
            ordering,
            fanout,
        })
    }
}

/// The requirements Spark plans for `command` into the table of `context`.
pub fn table_write_requirements(
    command: WriteCommand,
    context: &IcebergWriteContext,
    options: &IcebergWriterExecOptions,
) -> Result<WriteRequirements> {
    let unpartitioned = PartitionSpec::unpartitioned_spec();
    let layout = WriteLayout {
        spec: context
            .writer_partition_spec
            .as_ref()
            .unwrap_or(&unpartitioned),
        sort_order: &context.sort_order,
        properties: &options.properties(context),
        distribution_mode: options.distribution_mode.as_deref(),
        fanout_enabled: options.fanout_enabled,
        deletion_vectors: context
            .base_table
            .as_ref()
            .is_some_and(|base| base.format_version == FormatVersion::V3),
    };
    layout.requirements(command, layout.distribution_mode(command)?)
}

/// The order of the rows of each data file that a writer whose input is in `ordering` writes,
/// for the partition spec `spec`: `ordering` without the keys that hold one value in each data
/// file, the transforms of `spec`'s fields, which order nothing within a file. A writer writes
/// each file's rows in the order they arrive, so a file holds a subsequence of its input.
fn data_file_ordering<'a>(
    ordering: &'a [WriteSortKey],
    spec: &PartitionSpec,
) -> impl Iterator<Item = &'a WriteSortKey> {
    let spec_fields = spec
        .fields()
        .iter()
        .filter(|field| field.transform != Transform::Void)
        .map(|field| (field.source_id, field.transform))
        .collect::<Vec<_>>();
    ordering.iter().filter(move |sort| {
        !matches!(
            &sort.key,
            WriteKey::Field { source_id, transform }
                if spec_fields.contains(&(*source_id, *transform))
        )
    })
}

/// What a writer whose input is in the order of `ordering` can declare of the order of the rows
/// of the data files it writes for `context`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DataFileOrder {
    /// The data files' `sort_order_id`: the table's sort order where each file's rows are in it,
    /// the unsorted order where the table has no other, and none otherwise.
    pub sort_order_id: Option<i32>,
    /// The leading top-level columns, by their names in the writer's schema, that each file's
    /// rows are sorted by, as its footer declares them in `sorting_columns`, with whether each
    /// sorts descending and places NULLs first.
    pub sorted_by: Vec<(String, bool, bool)>,
}

impl DataFileOrder {
    pub fn new(ordering: &[WriteSortKey], context: &IcebergWriteContext) -> Self {
        let unpartitioned = PartitionSpec::unpartitioned_spec();
        let spec = context
            .writer_partition_spec
            .as_ref()
            .unwrap_or(&unpartitioned);
        Self::of(ordering, spec, &context.sort_order, &context.writer_schema)
    }

    /// What a writer of `ordering` declares of the files of `spec` of a table with sort order
    /// `order` and schema `schema`.
    fn of(
        ordering: &[WriteSortKey],
        spec: &PartitionSpec,
        order: &SortOrder,
        schema: &crate::spec::Schema,
    ) -> Self {
        let file_keys = data_file_ordering(ordering, spec).collect::<Vec<_>>();
        let sort_keys = order
            .fields
            .iter()
            .map(|field| WriteSortKey {
                key: WriteKey::Field {
                    source_id: field.source_id,
                    transform: field.transform,
                },
                descending: field.direction == SortDirection::Descending,
                nulls_first: field.null_order == NullOrder::First,
            })
            .collect::<Vec<_>>();
        let sort_keys = data_file_ordering(&sort_keys, spec).collect::<Vec<_>>();
        let sorted = order.fields.iter().all(|field| field.source_ids.is_empty())
            && sort_keys.len() <= file_keys.len()
            && sort_keys.iter().zip(&file_keys).all(|(a, b)| a == b);
        let sort_order_id = (order.is_unsorted() || sorted)
            .then(|| i32::try_from(order.order_id).ok())
            .flatten();
        let sorted_by = file_keys
            .iter()
            .map_while(|sort| match &sort.key {
                WriteKey::Field {
                    source_id,
                    transform: Transform::Identity,
                } => {
                    let path = schema.field_path_by_id(*source_id)?;
                    let [field] = path.as_slice() else {
                        return None;
                    };
                    Some((field.name.clone(), sort.descending, sort.nulls_first))
                }
                _ => None,
            })
            .collect();
        Self {
            sort_order_id,
            sorted_by,
        }
    }
}

/// The column a write's input carries for the transformed value of the writer spec's field
/// at `index`, so the value is computed once for both the exchange and the writer.
pub fn partition_value_column(index: usize) -> String {
    format!("__iceberg_partition_{index}")
}

/// The expression for `key` over `schema`.
///
/// A partition transform reads its projected column when the input carries one. Metadata
/// columns are null for inputs without them, such as the inserts of an insert-only MERGE.
pub fn key_expr(
    key: &WriteKey,
    schema: &Schema,
    context: &IcebergWriteContext,
) -> Result<Arc<dyn PhysicalExpr>> {
    let metadata = |name: &str, data_type: &DataType| -> Result<Arc<dyn PhysicalExpr>> {
        Ok(match schema.index_of(name) {
            Ok(index) => Arc::new(Column::new(name, index)),
            Err(_) => Arc::new(Literal::new(ScalarValue::try_from(data_type)?)),
        })
    };
    match key {
        WriteKey::Field {
            source_id,
            transform,
        } => {
            let projected = context
                .writer_partition_spec
                .iter()
                .flat_map(|spec| spec.fields())
                .position(|field| field.source_id == *source_id && field.transform == *transform)
                .map(partition_value_column)
                .and_then(|name| schema.index_of(&name).ok().map(|index| (name, index)));
            if let Some((name, index)) = projected {
                return Ok(Arc::new(Column::new(&name, index)));
            }
            transform_expr(
                source_expr(schema, context, *source_id)?,
                *transform,
                schema,
            )
        }
        WriteKey::SpecId => metadata(MERGE_PARTITION_SPEC_ID_COLUMN, &DataType::Int32),
        WriteKey::Partition => metadata(MERGE_FILE_METADATA_COLUMN, &DataType::Utf8),
        WriteKey::File => metadata(MERGE_FILE_COLUMN, &DataType::Utf8),
        WriteKey::Position => metadata(MERGE_ROW_INDEX_COLUMN, &DataType::Int64),
    }
}

/// The expressions of `keys` over `schema`.
pub fn key_exprs(
    keys: &[WriteKey],
    schema: &Schema,
    context: &IcebergWriteContext,
) -> Result<Vec<Arc<dyn PhysicalExpr>>> {
    keys.iter()
        .map(|key| key_expr(key, schema, context))
        .collect()
}

/// The ordering of `keys` over `schema`, or `None` for no keys.
pub fn sort_exprs(
    keys: &[WriteSortKey],
    schema: &Schema,
    context: &IcebergWriteContext,
) -> Result<Option<LexOrdering>> {
    keys.iter()
        .map(|key| {
            Ok(PhysicalSortExpr {
                expr: key_expr(&key.key, schema, context)?,
                options: SortOptions {
                    descending: key.descending,
                    nulls_first: key.nulls_first,
                },
            })
        })
        .collect::<Result<Vec<_>>>()
        .map(LexOrdering::new)
}

/// The expression of the table column with field ID `source_id`.
fn source_expr(
    schema: &Schema,
    context: &IcebergWriteContext,
    source_id: i32,
) -> Result<Arc<dyn PhysicalExpr>> {
    let path = context
        .writer_schema
        .field_path_by_id(source_id)
        .ok_or_else(|| {
            datafusion_common::plan_datafusion_err!(
                "Missing scalar Iceberg write field {source_id}"
            )
        })?;
    let Some((root, children)) = path.split_first() else {
        return internal_err!("Empty Iceberg write field path");
    };
    let mut expr = datafusion_expr::Expr::Column(datafusion_common::Column::from_name(&root.name));
    for field in children {
        expr = datafusion::functions::core::expr_fn::get_field(expr, field.name.as_str());
    }
    datafusion::physical_expr::create_physical_expr(
        &expr,
        &schema.clone().to_dfschema()?,
        &Default::default(),
        &Default::default(),
    )
}

fn transform_expr(
    source: Arc<dyn PhysicalExpr>,
    transform: Transform,
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>> {
    if transform == Transform::Identity {
        return Ok(source);
    }
    let expr: Arc<dyn PhysicalExpr> =
        Arc::new(IcebergPartitionTransformExpr::new(source, transform));
    expr.data_type(schema)?;
    Ok(expr)
}

/// The partition values of the writer spec's non-void fields, by field index.
pub fn partition_value_exprs(
    schema: &Schema,
    context: &IcebergWriteContext,
) -> Result<Vec<(usize, Arc<dyn PhysicalExpr>)>> {
    context
        .writer_partition_spec
        .iter()
        .flat_map(|spec| spec.fields())
        .enumerate()
        .filter(|(_, field)| field.transform != Transform::Void)
        .map(|(index, field)| {
            let source = source_expr(schema, context, field.source_id)?;
            Ok((index, transform_expr(source, field.transform, schema)?))
        })
        .collect()
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests;
