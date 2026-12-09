//! `compute_table_stats`: the distinct values of a snapshot's columns, estimated with theta
//! sketches and kept in a statistics file that the table's metadata lists for the snapshot, as
//! Iceberg's Spark procedure keeps them. Planning reads the `ndv` property of each sketch.
//!
//! The file also holds a frequent items sketch of each column, a blob type of Lakeserve's own:
//! planning estimates equalities from the counts of frequent values, as PostgreSQL does from a
//! column's most common values. Only the footer of the file lists those blobs; the table's metadata
//! lists the theta sketches, the blob types that the Puffin specification defines, so that readers
//! that accept only those still read the table.
//!
//! It also holds a theta sketch of the distinct combinations of the values of each group of
//! columns that the call names (`column_groups => array('a,b', 'c,d,e')`; an empty array names
//! none), as PostgreSQL's extended statistics count the distinct combinations of a group of
//! columns: a blob type of Lakeserve's own (`lakeserve-column-group-theta-v1`) that only the footer
//! lists. Without the argument, the groups are those that the table's statistics hold, so that a
//! table keeps its groups, and those that planning wanted most of the table
//! ([`wanted_column_groups`]), up to `iceberg.statistics_max_column_groups` in all. A call of some
//! columns counts the groups of only those columns, and keeps the others' as it keeps the other
//! columns' sketches.
//!
//! The sketches are an aggregate of a scan of the snapshot, which the engine distributes like any
//! query; the procedure writes their Puffin file and commits it to the table.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{Array, BinaryArray, RecordBatch, StringArray};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::common::{Column, DFSchema, DataFusionError, Result, plan_err};
use datafusion::execution::TaskContext;
use datafusion_expr::{EmptyRelation, Expr, LogicalPlan, LogicalPlanBuilder, lit};
use lakeserve_common_datafusion::scan::wanted_column_groups;
use lakeserve_function::aggregate::iceberg_column_statistics::ColumnSketch;
use lakeserve_function::aggregate::iceberg_frequent_items::{IcebergFrequentItemsFunction, decode};
use lakeserve_function::aggregate::iceberg_theta_sketch::{IcebergThetaSketchFunction, estimate};
use lakeserve_source::datasource::{OptionLayer, SourceInfo};
use lakeserve_source::lakeprocedure::LakeProcedureCall;
use object_store::ObjectStoreExt;
use serde::{Deserialize, Serialize};

use super::arguments::{optional_i64, optional_string_list};
use super::snapshot::{PreparedSnapshotOperation, commit_prepared_operation};
use super::table::ProcedureTable;
use crate::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use crate::datasource::scan::AppendedFiles;
use crate::lake_source::{IcebergReadPurpose, build_iceberg_scan, load_iceberg_read_table};
use crate::logical::IcebergTableSource;
use crate::operations::statistics_file::{
    FREQUENT_ITEMS_SAMPLE, SnapshotSketches, THETA_SKETCH_BLOB, encode_puffin,
    file_base_snapshot_id, file_unreflected_rows, frequent_items_stride, listed_column_groups,
    read_snapshot_sketches, snapshot_statistics_file, statistics_blobs, statistics_entry,
    statistics_file,
};
use crate::spec::catalog::TableUpdate;
use crate::spec::{BlobMetadata, PrimitiveType, Snapshot, StatisticsFile, TableMetadata, Type};
use crate::utils::external_error;

/// What the procedure's input computes and the procedure commits.
#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct ComputeTableStatsPlan {
    /// The snapshot, if the table has one; without one there is nothing to compute.
    snapshot: Option<SketchedSnapshot>,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
struct SketchedSnapshot {
    #[serde(default)]
    table_uuid: Option<uuid::Uuid>,
    snapshot_id: i64,
    sequence_number: i64,
    /// The field IDs of the columns, in the order of the input's sketches: a theta sketch and a
    /// frequent items sketch of each.
    field_ids: Vec<i32>,
    /// Every how many values the frequent items sketches count one.
    stride: u64,
    /// Whether the call named the snapshot: statistics of the current snapshot are committed so
    /// that later snapshots use them, and of a named one, for that one.
    #[serde(default)]
    named: bool,
    /// The sketches of the columns not computed, which the statistics the snapshot uses hold, if
    /// the call computes only some.
    #[serde(default)]
    carried: Option<CarriedStatistics>,
    #[serde(default)]
    incremental: bool,
    /// The field IDs of the groups of columns, ascending, in the order of their sketches after
    /// the columns'.
    #[serde(default)]
    groups: Vec<Vec<i32>>,
    /// The table's location, as the wanted groups name it.
    #[serde(default)]
    table_uri: String,
    /// The wanted groups, by their columns' names, that the call adopted: forgotten once the
    /// statistics that count them are committed, so that a computation that fails or is cancelled
    /// leaves them wanted.
    #[serde(default)]
    adopted: Vec<Vec<String>>,
}

/// Columns of a statistics file that a computation of other columns keeps.
#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
struct CarriedStatistics {
    path: String,
    file_size: i64,
    footer_size: i64,
    field_ids: Vec<i32>,
    /// The row changes that the file's sketches don't reflect, up to the snapshot.
    unreflected_rows: u64,
    /// The snapshot whose rows the file's sketches were last computed of in full.
    base_snapshot_id: i64,
    /// The groups of columns, by their field IDs ascending, whose sketches are kept.
    #[serde(default)]
    groups: Vec<Vec<i32>>,
}

/// The input that computes the sketches of the snapshot's columns, one row with a sketch per
/// column, and what to commit of them.
pub(super) async fn plan_compute_table_stats(
    session: &dyn Session,
    mut info: SourceInfo,
    call: &LakeProcedureCall,
) -> Result<(LogicalPlan, ComputeTableStatsPlan)> {
    let invocation = &call.invocation;
    let (table, _) =
        load_iceberg_read_table(session, info.clone(), IcebergReadPurpose::DataScan).await?;
    let metadata = table.metadata();
    let named = optional_i64(invocation, "snapshot_id")?.is_some();
    let snapshot = match optional_i64(invocation, "snapshot_id")? {
        Some(id) => match metadata.snapshots.iter().find(|s| s.snapshot_id() == id) {
            Some(snapshot) => Some(snapshot),
            None => return plan_err!("Snapshot {id} does not exist"),
        },
        None => metadata.current_snapshot(),
    };
    let Some(snapshot) = snapshot else {
        let empty = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        });
        return Ok((empty, ComputeTableStatsPlan { snapshot: None }));
    };
    let columns = columns(
        metadata,
        snapshot.schema_id(),
        optional_string_list(invocation, "columns")?,
    )?;
    let explicit = optional_string_list(invocation, "column_groups")?
        .map(|groups| named_groups(metadata, snapshot.schema_id(), &groups))
        .transpose()?;
    info.options.push(OptionLayer::OptionList {
        items: vec![(
            "snapshot-id".to_string(),
            snapshot.snapshot_id().to_string(),
        )],
    });
    let scan = build_iceberg_scan(session, info).await?;
    let table_uri = scan.table_uri().to_string();
    let (groups, carried_groups, adopted) = match explicit {
        Some(groups) => (groups, vec![], vec![]),
        None => {
            let max_groups = IcebergMetadataCache::of(session.config()).map_or(
                IcebergMetadataCacheOptions::default().statistics_max_column_groups,
                |cache| cache.statistics_max_column_groups(),
            );
            // Planning reads the current snapshot's statistics: only those adopt wanted groups.
            kept_and_adopted_groups(metadata, snapshot, &columns, &table_uri, max_groups, !named)
        }
    };
    let mut carried = carried_statistics(metadata, snapshot, &columns, &carried_groups);
    let rows = snapshot
        .summary()
        .additional_properties
        .get("total-records")
        .and_then(|rows| rows.parse::<u64>().ok())
        .unwrap_or(0);
    let stride = frequent_items_stride(rows, FREQUENT_ITEMS_SAMPLE);
    let mut scan = scan;
    let mut incremental = false;
    if session
        .config()
        .get_extension::<crate::catalog_tables::MaintenanceTarget>()
        .is_some()
        && !named
        && carried.is_none()
        && let Some((base, files)) =
            append_delta(&table, snapshot, &columns, &groups, stride).await?
    {
        carried = Some(base);
        incremental = true;
        scan = Arc::new(Arc::unwrap_or_clone(scan).with_appended_files(files));
    }
    let source = Arc::new(IcebergTableSource::new(scan));
    let schema = datafusion_expr::TableSource::schema(source.as_ref());
    let mut read = columns
        .iter()
        .chain(groups.iter().flatten())
        .map(|(_, name)| name.as_str())
        .collect::<Vec<_>>();
    read.sort_unstable();
    read.dedup();
    let projection = read
        .iter()
        .map(|name| schema.index_of(name))
        .collect::<Result<Vec<_>, _>>()?;
    let sketch = datafusion_expr::AggregateUDF::from(IcebergThetaSketchFunction::new());
    let frequent = datafusion_expr::AggregateUDF::from(IcebergFrequentItemsFunction::new());
    let sketches = columns
        .iter()
        .enumerate()
        .flat_map(|(i, (_, name))| {
            let column = Expr::Column(Column::new_unqualified(name));
            [
                sketch
                    .call(vec![column.clone()])
                    .alias(format!("sketch_{i}")),
                frequent
                    .call(vec![column, lit(stride as i64)])
                    .alias(format!("frequent_{i}")),
            ]
        })
        .chain(groups.iter().enumerate().map(|(i, group)| {
            let group = group
                .iter()
                .map(|(_, name)| Expr::Column(Column::new_unqualified(name)))
                .collect();
            sketch.call(group).alias(format!("group_{i}"))
        }))
        .collect::<Vec<_>>();
    let input = LogicalPlanBuilder::scan("compute_table_stats", source, Some(projection))?
        .aggregate(Vec::<Expr>::new(), sketches)?
        .build()?;
    Ok((
        input,
        ComputeTableStatsPlan {
            snapshot: Some(SketchedSnapshot {
                table_uuid: metadata.table_uuid,
                snapshot_id: snapshot.snapshot_id(),
                sequence_number: snapshot.sequence_number(),
                field_ids: columns.into_iter().map(|(id, _)| id).collect(),
                stride,
                named,
                carried,
                incremental,
                groups: groups
                    .into_iter()
                    .map(|group| group.into_iter().map(|(id, _)| id).collect())
                    .collect(),
                table_uri,
                adopted,
            }),
        },
    ))
}

/// The field IDs and names of the columns of a group.
type NamedGroup = Vec<(i32, String)>;

async fn append_delta(
    table: &crate::table::Table,
    head: &Snapshot,
    columns: &[(i32, String)],
    groups: &[NamedGroup],
    stride: u64,
) -> Result<Option<(CarriedStatistics, AppendedFiles)>> {
    use crate::io::load_manifest_list_with_version;
    use crate::spec::snapshots::Operation;
    use crate::spec::{ManifestContentType, ManifestStatus};
    use crate::table::files::manifest_entries;

    let meta = table.metadata();
    if meta.statistics.is_empty() {
        return Ok(None);
    }
    let parents: HashMap<_, _> = meta
        .snapshots
        .iter()
        .map(|s| (s.snapshot_id(), s))
        .collect();
    let complete: HashMap<_, _> = meta
        .statistics
        .iter()
        .filter(|f| {
            file_unreflected_rows(f) == 0
                && (groups.is_empty() || file_base_snapshot_id(f) == f.snapshot_id)
        })
        .map(|f| (f.snapshot_id, f))
        .collect();
    let mut added = HashSet::new();
    let mut files = 0usize;
    let mut snapshot = head;
    let file = loop {
        if !added.is_empty()
            && let Some(&file) = complete.get(&snapshot.snapshot_id())
        {
            break file;
        }
        if snapshot.summary().operation != Operation::Append
            || !added.insert(snapshot.snapshot_id())
        {
            return Ok(None);
        }
        let Some(count) = snapshot
            .summary()
            .additional_properties
            .get("added-data-files")
            .and_then(|n| n.parse::<usize>().ok())
            .and_then(|n| files.checked_add(n))
        else {
            return Ok(None);
        };
        files = count;
        let Some(&parent) = snapshot
            .parent_snapshot_id()
            .and_then(|id| parents.get(&id))
        else {
            return Ok(None);
        };
        if head.schema_id().is_none() || parent.schema_id() != head.schema_id() {
            return Ok(None);
        }
        snapshot = parent;
    };
    let field_ids: Vec<_> = columns.iter().map(|(id, _)| *id).collect();
    let groups: Vec<Vec<_>> = groups
        .iter()
        .map(|g| g.iter().map(|(id, _)| *id).collect())
        .collect();
    let store = table
        .store_context()
        .clone()
        .with_manifest_schemas(meta.schemas.clone().into());
    let Ok(base) = read_snapshot_sketches(&store, file, Some(&field_ids), Some(&groups)).await
    else {
        return Ok(None);
    };
    if base.stride != Some(stride)
        || base.columns.len() != field_ids.len()
        || !field_ids.iter().all(|id| {
            base.columns
                .iter()
                .any(|(field, s)| field == id && s.frequent.is_some())
        })
        || !groups
            .iter()
            .all(|ids| base.groups.iter().any(|(fields, _)| fields == ids))
        || base
            .columns
            .iter()
            .map(|(_, s)| s)
            .chain(base.groups.iter().map(|(_, s)| s))
            .any(|s| {
                estimate(&s.theta).is_err()
                    || s.frequent.as_ref().is_some_and(|f| decode(f).is_err())
            })
    {
        return Ok(None);
    }
    let list =
        load_manifest_list_with_version(&store, head.manifest_list(), meta.format_version).await?;
    let mut delta = Vec::new();
    for manifest in list
        .entries()
        .iter()
        .filter(|m| m.content == ManifestContentType::Data && added.contains(&m.added_snapshot_id))
    {
        for entry in manifest_entries(&store, manifest).await? {
            if entry.status != ManifestStatus::Deleted
                && entry.snapshot_id.is_some_and(|id| added.contains(&id))
            {
                delta.push((
                    Arc::new(entry.data_file),
                    entry.sequence_number.unwrap_or(manifest.sequence_number),
                ));
            }
        }
    }
    Ok((delta.len() == files).then(|| {
        (
            CarriedStatistics {
                path: file.statistics_path.clone(),
                file_size: file.file_size_in_bytes,
                footer_size: file.file_footer_size_in_bytes,
                field_ids,
                groups,
                unreflected_rows: 0,
                base_snapshot_id: file.snapshot_id,
            },
            delta,
        )
    }))
}

/// The columns of a group, each once, in the order of their field IDs.
fn normalized_group(mut group: NamedGroup) -> NamedGroup {
    group.sort_by_key(|(id, _)| *id);
    group.dedup_by_key(|(id, _)| *id);
    group
}

/// The groups of columns that `column_groups` names, each of columns separated by commas, each
/// once.
fn named_groups(
    metadata: &TableMetadata,
    schema_id: Option<i32>,
    groups: &[String],
) -> Result<Vec<NamedGroup>> {
    let mut named: Vec<NamedGroup> = vec![];
    for group in groups {
        let names = group
            .split(',')
            .map(|name| name.trim().to_string())
            .filter(|name| !name.is_empty())
            .collect::<Vec<_>>();
        let columns = normalized_group(columns(metadata, schema_id, Some(names))?);
        if columns.len() < 2 {
            return plan_err!("A column group needs two columns or more: '{group}'");
        }
        if !named.contains(&columns) {
            named.push(columns);
        }
    }
    Ok(named)
}

/// The groups of columns to count of a call that names none, those whose sketches it keeps, and
/// the wanted groups it adopts, by their names. The groups that the statistics `snapshot` uses
/// hold are counted again if the call computes all their columns, and kept otherwise; a group of
/// a column that the snapshot's schema no longer has goes. If `adopt`, it adds to them the groups
/// of the computed columns that planning wanted most of the table at `table`, while the groups
/// number fewer than `max_groups`. The wants stay until the statistics are committed
/// ([`forget_adopted_groups`]).
fn kept_and_adopted_groups(
    metadata: &TableMetadata,
    snapshot: &Snapshot,
    computed: &[(i32, String)],
    table: &str,
    max_groups: usize,
    adopt: bool,
) -> (Vec<NamedGroup>, Vec<Vec<i32>>, Vec<Vec<String>>) {
    let Ok(fields) = columns(metadata, snapshot.schema_id(), None) else {
        return (vec![], vec![], vec![]);
    };
    let existing = snapshot_statistics_file(metadata, snapshot.snapshot_id())
        .map(listed_column_groups)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|(ids, _)| {
            let group = ids
                .iter()
                .map(|id| fields.iter().find(|(field, _)| field == id).cloned())
                .collect::<Option<Vec<_>>>()?;
            let group = normalized_group(group);
            (group.len() > 1).then_some(group)
        })
        .collect::<Vec<_>>();
    let is_computed = |group: &[(i32, String)]| {
        group
            .iter()
            .all(|(id, _)| computed.iter().any(|(c, _)| c == id))
    };
    let (mut counted, kept): (Vec<_>, Vec<_>) =
        existing.into_iter().partition(|group| is_computed(group));
    let kept = kept
        .into_iter()
        .map(|group| group.into_iter().map(|(id, _)| id).collect::<Vec<_>>())
        .collect::<Vec<_>>();
    let mut adopted = vec![];
    let wanted = if adopt {
        wanted_column_groups().most_wanted(table)
    } else {
        vec![]
    };
    for (names, _) in wanted {
        if counted.len() + kept.len() >= max_groups {
            break;
        }
        let Ok(group) = columns(metadata, snapshot.schema_id(), Some(names.clone())) else {
            continue;
        };
        let group = normalized_group(group);
        let ids = group.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        if group.len() > 1
            && is_computed(&group)
            && !counted.contains(&group)
            && !kept.contains(&ids)
        {
            counted.push(group);
            adopted.push(names);
        }
    }
    if !adopted.is_empty() {
        log::info!(
            "compute_table_stats of {table} counts the wanted column groups {}",
            adopted
                .iter()
                .map(|names| names.join(","))
                .collect::<Vec<_>>()
                .join("; ")
        );
    }
    (counted, kept, adopted)
}

/// Forgets the wanted groups that the committed statistics of `snapshot` count.
fn forget_adopted_groups(snapshot: &SketchedSnapshot) {
    if !snapshot.adopted.is_empty() {
        wanted_column_groups().forget(&snapshot.table_uri, &snapshot.adopted);
    }
}

/// The field IDs and names of the columns to sketch: those named, or the snapshot schema's
/// top-level primitive columns, as Iceberg's action chooses them.
fn columns(
    metadata: &TableMetadata,
    schema_id: Option<i32>,
    requested: Option<Vec<String>>,
) -> Result<Vec<(i32, String)>> {
    let schema = schema_id
        .and_then(|id| {
            metadata
                .schemas
                .iter()
                .find(|schema| schema.schema_id() == id)
        })
        .or_else(|| metadata.current_schema())
        .ok_or_else(|| DataFusionError::Plan("Iceberg table has no schema".to_string()))?;
    let fields = schema.as_struct().fields();
    match requested {
        None => Ok(fields
            .iter()
            .filter(|field| sketched(&field.field_type))
            .map(|field| (field.id, field.name.clone()))
            .collect()),
        Some(names) => names
            .into_iter()
            .map(|name| {
                match fields.iter().find(|field| field.name == name).or_else(|| {
                    fields
                        .iter()
                        .find(|field| field.name.eq_ignore_ascii_case(&name))
                }) {
                    Some(field) if sketched(&field.field_type) => {
                        Ok((field.id, field.name.clone()))
                    }
                    Some(_) => plan_err!("Can't compute statistics of non-primitive column {name}"),
                    None => plan_err!("Can't find column {name} in the table's schema"),
                }
            })
            .collect(),
    }
}

/// Whether a column of `field_type` is sketched: a primitive, which Iceberg's variant is not.
fn sketched(field_type: &Type) -> bool {
    field_type.is_primitive() && !matches!(field_type, Type::Primitive(PrimitiveType::Variant))
}

/// The columns that a computation of only `computed` keeps from the statistics `snapshot` uses,
/// and the groups of columns `groups`: the others, and those, unless the type of a column changed
/// since those were computed.
fn carried_statistics(
    metadata: &TableMetadata,
    snapshot: &Snapshot,
    computed: &[(i32, String)],
    groups: &[Vec<i32>],
) -> Option<CarriedStatistics> {
    let all = columns(metadata, snapshot.schema_id(), None).ok()?;
    if groups.is_empty()
        && all
            .iter()
            .all(|(id, _)| computed.iter().any(|(c, _)| c == id))
    {
        return None;
    }
    let (file, changed) = statistics_entry(metadata, snapshot.snapshot_id())?;
    let schema_of = |snapshot_id: i64| {
        let schema_id = metadata
            .snapshots
            .iter()
            .find(|s| s.snapshot_id() == snapshot_id)?
            .schema_id()?;
        metadata.schemas.iter().find(|s| s.schema_id() == schema_id)
    };
    let (then, now) = (
        schema_of(file.snapshot_id)?,
        schema_of(snapshot.snapshot_id())?,
    );
    let unchanged = |id: &i32| match (then.field_by_id(*id), now.field_by_id(*id)) {
        (Some(a), Some(b)) => a.field_type == b.field_type,
        _ => false,
    };
    let field_ids = file
        .blob_metadata
        .iter()
        .filter(|blob| blob.r#type == THETA_SKETCH_BLOB)
        .flat_map(|blob| blob.fields.first().copied())
        .filter(|id| !computed.iter().any(|(c, _)| c == id))
        .filter(unchanged)
        .collect::<Vec<_>>();
    let groups = groups
        .iter()
        .filter(|group| group.iter().all(unchanged))
        .cloned()
        .collect::<Vec<_>>();
    (!field_ids.is_empty() || !groups.is_empty()).then(|| CarriedStatistics {
        path: file.statistics_path.clone(),
        file_size: file.file_size_in_bytes,
        footer_size: file.file_footer_size_in_bytes,
        field_ids,
        unreflected_rows: file_unreflected_rows(file).saturating_add(changed),
        base_snapshot_id: file_base_snapshot_id(file),
        groups,
    })
}

impl CarriedStatistics {
    /// The statistics file, listing the fields kept.
    fn file(&self) -> StatisticsFile {
        StatisticsFile {
            snapshot_id: 0,
            statistics_path: self.path.clone(),
            file_size_in_bytes: self.file_size,
            file_footer_size_in_bytes: self.footer_size,
            key_metadata: None,
            blob_metadata: self
                .field_ids
                .iter()
                .map(|field_id| BlobMetadata {
                    r#type: THETA_SKETCH_BLOB.to_string(),
                    snapshot_id: 0,
                    sequence_number: 0,
                    fields: vec![*field_id],
                    properties: Default::default(),
                })
                .collect(),
        }
    }
}

/// The statistics entries that statistics computed for `snapshot_id` supersede, by snapshot,
/// with their files: those of the current snapshot and of its ancestors after `snapshot_id` whose
/// sketches were last computed in full of `snapshot_id` or an earlier snapshot, as an append
/// merges into older statistics. Statistics computed in full of a later snapshot, as those of an
/// overwrite or of another computation, stay.
fn superseded_statistics(metadata: &TableMetadata, snapshot_id: i64) -> Vec<(i64, String)> {
    let parents = metadata
        .snapshots
        .iter()
        .map(|snapshot| (snapshot.snapshot_id(), snapshot.parent_snapshot_id()))
        .collect::<std::collections::HashMap<_, _>>();
    // The snapshots from the current one back to `snapshot_id`.
    let mut since = vec![];
    let mut id = metadata
        .current_snapshot()
        .map(|snapshot| snapshot.snapshot_id());
    for _ in 0..=parents.len() {
        let Some(current) = id else {
            // The snapshot is not an ancestor of the current one, whose statistics stay.
            return vec![];
        };
        since.push(current);
        if current == snapshot_id {
            break;
        }
        id = parents.get(&current).copied().flatten();
    }
    if since.last() != Some(&snapshot_id) {
        return vec![];
    }
    let after = &since[..since.len() - 1];
    metadata
        .statistics
        .iter()
        .filter(|file| after.contains(&file.snapshot_id))
        .filter(|file| !after.contains(&file_base_snapshot_id(file)))
        .map(|file| (file.snapshot_id, file.statistics_path.clone()))
        .collect()
}

/// Writes the sketches of `sketches`, the input's one row, as the snapshot's statistics file and
/// commits it to the table; the procedure's output names the file.
pub(crate) async fn commit_table_stats(
    ctx: &TaskContext,
    table: &ProcedureTable,
    plan: &ComputeTableStatsPlan,
    sketches: Vec<RecordBatch>,
    schema: SchemaRef,
) -> Result<RecordBatch> {
    let Some(snapshot) = &plan.snapshot else {
        return Ok(RecordBatch::new_empty(schema));
    };
    let row = sketches
        .iter()
        .find(|batch| batch.num_rows() > 0)
        .ok_or_else(|| DataFusionError::Internal("compute_table_stats got no sketches".into()))?;
    let sketch = |column: usize| -> Result<Vec<u8>> {
        let sketches = row
            .column(column)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| DataFusionError::Internal("a sketch must be binary".into()))?;
        Ok(sketches.value(0).to_vec())
    };
    let columns = snapshot
        .field_ids
        .iter()
        .enumerate()
        .map(|(column, &field_id)| {
            Ok((
                field_id,
                ColumnSketch {
                    theta: sketch(2 * column)?,
                    frequent: Some(sketch(2 * column + 1)?),
                },
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let table_url = table.table_url().await?;
    let store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(&table_url)
        .map_err(external_error)?;
    let groups = snapshot
        .groups
        .iter()
        .enumerate()
        .map(|(group, fields)| {
            Ok((
                fields.clone(),
                ColumnSketch {
                    theta: sketch(2 * snapshot.field_ids.len() + group)?,
                    frequent: None,
                },
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut sketches = SnapshotSketches {
        columns,
        groups,
        stride: Some(snapshot.stride),
        unreflected_rows: 0,
        base_snapshot_id: None,
    };
    if let Some(carried) = &snapshot.carried {
        let file = carried.file();
        let store_ctx = crate::io::StoreContext::new(Arc::clone(&store), &table_url)?;
        // Columns that can't be read are left out, as columns never computed are.
        let read = read_snapshot_sketches(
            &store_ctx,
            &file,
            Some(&carried.field_ids),
            Some(&carried.groups),
        );
        if snapshot.incremental {
            sketches.merge(&read.await?)?;
        } else {
            match read.await {
                Ok(kept) => {
                    for (field_id, mut sketch) in kept.columns {
                        if kept.stride != sketches.stride {
                            sketch.frequent = None;
                        }
                        sketches.columns.push((field_id, sketch));
                    }
                    sketches.groups.extend(kept.groups);
                    // The columns kept are as stale as before, and as old.
                    sketches.unreflected_rows = carried.unreflected_rows;
                    sketches.base_snapshot_id = Some(carried.base_snapshot_id);
                }
                Err(error) => log::warn!("cannot read {}: {error}", carried.path),
            }
        }
    }
    let blobs = statistics_blobs(snapshot.snapshot_id, snapshot.sequence_number, &sketches)?;
    let (puffin, footer_size) = encode_puffin(&blobs)?;
    let name = format!(
        "metadata/{}-{}.stats",
        snapshot.snapshot_id,
        uuid::Uuid::new_v4()
    );
    let location = table_url.join(&name).map_err(external_error)?.to_string();
    let path =
        crate::utils::url_to_object_path(&url::Url::parse(&location).map_err(external_error)?)?;
    let file_size = puffin.len();
    store
        .put(&path, puffin.into())
        .await
        .map_err(external_error)?;
    let statistics = statistics_file(
        snapshot.snapshot_id,
        location.clone(),
        file_size,
        footer_size,
        blobs,
    );
    let snapshot_id = snapshot.snapshot_id;
    let named = snapshot.named;
    let committed = commit_prepared_operation(
        ctx,
        &table_url,
        &table.table_properties,
        table.lakehouse_table(),
        false,
        snapshot.table_uuid,
        |metadata| {
            let statistics = statistics.clone();
            async move {
                if !metadata
                    .snapshots
                    .iter()
                    .any(|s| s.snapshot_id() == snapshot_id)
                {
                    return plan_err!("Snapshot {snapshot_id} was expired meanwhile");
                }
                // The statistics of the snapshots committed since this one merged their rows into
                // the older statistics this one replaces: they give way to these, which the walk
                // from those snapshots reaches with their changes unreflected.
                let superseded = if named {
                    vec![]
                } else {
                    superseded_statistics(&metadata, snapshot_id)
                };
                let mut updates = vec![TableUpdate::SetStatistics { statistics }];
                updates.extend(superseded.iter().map(|(snapshot_id, _)| {
                    TableUpdate::RemoveStatistics {
                        snapshot_id: *snapshot_id,
                    }
                }));
                Ok(PreparedSnapshotOperation {
                    requirements: vec![],
                    updates,
                    manifests: vec![],
                    output: superseded,
                    changed: true,
                })
            }
        },
    )
    .await;
    // The file stays when the commit fails: the error does not tell a commit that failed from
    // one whose outcome is unknown and that may have landed, and deleting the file of a commit
    // that landed would leave the table naming a file that is gone. An uncommitted file is an
    // orphan, which Iceberg's `remove_orphan_files` deletes.
    let committed = committed?;
    forget_adopted_groups(snapshot);
    // The files of superseded statistics that no remaining entry lists.
    let removed = committed
        .output
        .iter()
        .map(|(snapshot_id, _)| *snapshot_id)
        .collect::<Vec<_>>();
    for (_, superseded) in &committed.output {
        let listed = committed.base.statistics.iter().any(|file| {
            &file.statistics_path == superseded && !removed.contains(&file.snapshot_id)
        });
        if listed {
            continue;
        }
        if let Ok(url) = url::Url::parse(superseded)
            && let Ok(path) = crate::utils::url_to_object_path(&url)
            && let Err(error) = store.delete(&path).await
        {
            log::warn!("cannot remove superseded statistics file {superseded}: {error}");
        }
    }
    Ok(RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(vec![location]))],
    )?)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::spec::NestedField;

    /// Snapshots 1 <- 2 <- 3 <- 4 <- 5: statistics computed of 1, merged by the append 2, computed
    /// of the overwrite 3, merged by the append 4; 5 has none.
    fn metadata() -> TableMetadata {
        let snapshot = |id: i64| {
            let mut snapshot = serde_json::json!({
                "snapshot-id": id,
                "sequence-number": id,
                "timestamp-ms": 0,
                "manifest-list": "metadata/snap.avro",
                "summary": {"operation": "append"}
            });
            if id > 1 {
                snapshot["parent-snapshot-id"] = (id - 1).into();
            }
            snapshot
        };
        let entry = |id: i64, base: i64| {
            serde_json::json!({
                "snapshot-id": id,
                "statistics-path": format!("metadata/{id}.stats"),
                "file-size-in-bytes": 100,
                "file-footer-size-in-bytes": 10,
                "blob-metadata": [{
                    "type": THETA_SKETCH_BLOB,
                    "snapshot-id": id,
                    "sequence-number": id,
                    "fields": [1],
                    "properties": {"ndv": "1", "lakeserve.base-snapshot-id": base.to_string()}
                }]
            })
        };
        let metadata = serde_json::json!({
            "format-version": 2,
            "location": "file:///tmp/table",
            "last-sequence-number": 5,
            "last-updated-ms": 0,
            "last-column-id": 2,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "Status", "required": false, "type": "string"},
                {"id": 2, "name": "Region", "required": false, "type": "string"}
            ]}],
            "current-schema-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "default-spec-id": 0,
            "last-partition-id": 0,
            "properties": {},
            "current-snapshot-id": 5,
            "snapshots": [snapshot(1), snapshot(2), snapshot(3), snapshot(4), snapshot(5)],
            "statistics": [entry(1, 1), entry(2, 1), entry(3, 3), entry(4, 3)],
            "snapshot-log": [],
            "metadata-log": []
        });
        TableMetadata::from_json(&serde_json::to_vec(&metadata).unwrap()).unwrap()
    }

    #[test]
    fn fresh_statistics_supersede_only_those_merged_into_older_ones() {
        let metadata = metadata();
        // Of snapshot 2: the append 4 merged into the overwrite's statistics, which stay.
        assert!(superseded_statistics(&metadata, 2).is_empty());
        // Of snapshot 1: the append 2 merged into snapshot 1's statistics.
        assert_eq!(
            superseded_statistics(&metadata, 1),
            vec![(2, "metadata/2.stats".to_string())]
        );
        // Of snapshot 4: nothing after it has statistics.
        assert!(superseded_statistics(&metadata, 4).is_empty());
    }

    #[test]
    fn variant_columns_are_not_sketched() {
        let mut metadata = metadata();
        metadata.schemas = vec![
            crate::spec::Schema::builder()
                .with_schema_id(0)
                .with_fields([
                    Arc::new(NestedField::optional(
                        1,
                        "id",
                        Type::Primitive(PrimitiveType::Long),
                    )),
                    Arc::new(NestedField::optional(
                        2,
                        "payload",
                        Type::Primitive(PrimitiveType::Variant),
                    )),
                ])
                .build()
                .unwrap(),
        ];
        assert_eq!(
            columns(&metadata, Some(0), None).unwrap(),
            vec![(1, "id".to_string())]
        );
        assert!(columns(&metadata, Some(0), Some(vec!["payload".to_string()])).is_err());
    }

    #[test]
    fn columns_are_found_by_their_name_in_any_case() {
        let metadata = metadata();
        let columns = columns(&metadata, Some(0), Some(vec!["status".to_string()])).unwrap();
        assert_eq!(columns, vec![(1, "Status".to_string())]);
    }

    #[test]
    fn wanted_groups_are_adopted_for_the_current_snapshot_and_forgotten_at_commit() {
        let metadata = metadata();
        let snapshot = metadata.current_snapshot().unwrap();
        let table = "test:///compute-table-stats/adopt";
        let wanted = vec!["Region".to_string(), "Status".to_string()];
        wanted_column_groups().record(table, &wanted);
        let computed = vec![(1, "Status".to_string()), (2, "Region".to_string())];
        // A call that names a snapshot adopts nothing.
        let (counted, kept, adopted) =
            kept_and_adopted_groups(&metadata, snapshot, &computed, table, 8, false);
        assert!(counted.is_empty() && kept.is_empty() && adopted.is_empty());
        // Of the current snapshot, the group is counted, and planning leaves it wanted: a
        // computation that fails or is cancelled before its commit loses nothing.
        let (counted, kept, adopted) =
            kept_and_adopted_groups(&metadata, snapshot, &computed, table, 8, true);
        assert_eq!(counted, vec![computed.clone()]);
        assert!(kept.is_empty());
        assert_eq!(adopted, vec![wanted.clone()]);
        assert_eq!(
            wanted_column_groups().most_wanted(table),
            vec![(wanted.clone(), 1)]
        );
        // The commit forgets it.
        forget_adopted_groups(&SketchedSnapshot {
            table_uuid: metadata.table_uuid,
            snapshot_id: snapshot.snapshot_id(),
            sequence_number: snapshot.sequence_number(),
            field_ids: vec![1, 2],
            stride: 1,
            named: false,
            carried: None,
            incremental: false,
            groups: vec![vec![1, 2]],
            table_uri: format!("{table}/"),
            adopted,
        });
        assert!(wanted_column_groups().most_wanted(table).is_empty());
    }
}
