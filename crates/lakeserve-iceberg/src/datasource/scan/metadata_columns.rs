//! The metadata columns of Iceberg tables, which a query reads beside a table's own by naming them,
//! as in Spark: the file and the place of each row in it, its partition and, in format version 3,
//! its lineage. All but the place and the lineage are one value for all rows of a file, which the
//! scan has as a partition value of the file; the others are made from these, the numbers of the
//! rows that the Parquet reader gives, and the lineage that a file holds of rows it was
//! rewritten with.
//!
//! Iceberg's `_deleted` is not among them: a query that names it reads the deleted rows as well.

use std::collections::{BTreeSet, HashSet};

use datafusion::common::internal_err;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CaseExpr, IsNotNullExpr, IsNullExpr, Literal as Constant,
};

use super::*;
use crate::datasource::type_converter::iceberg_type_to_arrow;
use crate::metadata_relation::files::{partition_type_of, partition_value};
use crate::row_lineage::{LAST_UPDATED_SEQUENCE_COLUMN, ROW_ID_COLUMN, append_lineage_fields};
use crate::spec::FormatVersion;
use crate::spec::types::StructType;

// The constants of a file that the scan's files may have as partition values.
const FILE: &str = "__lakeserve_iceberg_file";
const SPEC_ID: &str = "__lakeserve_iceberg_spec_id";
const PARTITION: &str = "__lakeserve_iceberg_partition";
const FIRST_ROW_ID: &str = "__lakeserve_iceberg_first_row_id";
const DATA_SEQUENCE_NUMBER: &str = "__lakeserve_iceberg_data_sequence_number";
const CHANGE_TYPE: &str = "__lakeserve_iceberg_change_type";
const CHANGE_ORDINAL: &str = "__lakeserve_iceberg_change_ordinal";
const COMMIT_SNAPSHOT_ID: &str = "__lakeserve_iceberg_commit_snapshot_id";

const FILE_CONSTANTS: [&str; 8] = [
    FILE,
    SPEC_ID,
    PARTITION,
    FIRST_ROW_ID,
    DATA_SEQUENCE_NUMBER,
    CHANGE_TYPE,
    CHANGE_ORDINAL,
    COMMIT_SNAPSHOT_ID,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MetadataColumn {
    File,
    Position,
    SpecId,
    Partition,
    RowId,
    LastUpdatedSequenceNumber,
    ChangeType,
    ChangeOrdinal,
    CommitSnapshotId,
}

impl MetadataColumn {
    /// Those that a query of a table names.
    const OF_TABLES: [Self; 6] = [
        Self::File,
        Self::Position,
        Self::SpecId,
        Self::Partition,
        Self::RowId,
        Self::LastUpdatedSequenceNumber,
    ];

    /// Those of a read of changes, which are among its columns without being named.
    const OF_CHANGES: [Self; 3] = [
        Self::ChangeType,
        Self::ChangeOrdinal,
        Self::CommitSnapshotId,
    ];

    /// The name that Iceberg reserves for the column.
    fn name(self) -> &'static str {
        match self {
            Self::File => "_file",
            Self::Position => "_pos",
            Self::SpecId => "_spec_id",
            Self::Partition => "_partition",
            Self::RowId => ROW_ID_COLUMN,
            Self::LastUpdatedSequenceNumber => LAST_UPDATED_SEQUENCE_COLUMN,
            Self::ChangeType => "_change_type",
            Self::ChangeOrdinal => "_change_ordinal",
            Self::CommitSnapshotId => "_commit_snapshot_id",
        }
    }

    /// Whether the rows of tables of `version` have the column.
    fn exists_in(self, version: FormatVersion) -> bool {
        match self {
            Self::RowId | Self::LastUpdatedSequenceNumber => version == FormatVersion::V3,
            _ => true,
        }
    }

    /// The constants of a file that the column is made from.
    fn constants(self) -> &'static [&'static str] {
        match self {
            Self::File => &[FILE],
            Self::SpecId => &[SPEC_ID],
            Self::Partition => &[PARTITION],
            Self::Position => &[],
            Self::RowId => &[FIRST_ROW_ID],
            Self::LastUpdatedSequenceNumber => &[FIRST_ROW_ID, DATA_SEQUENCE_NUMBER],
            Self::ChangeType => &[CHANGE_TYPE],
            Self::ChangeOrdinal => &[CHANGE_ORDINAL],
            Self::CommitSnapshotId => &[COMMIT_SNAPSHOT_ID],
        }
    }

    fn reads_position(self) -> bool {
        matches!(self, Self::Position | Self::RowId)
    }

    /// The column that a file may hold of the values, for rows that were in the table before.
    fn stored(self) -> Option<&'static str> {
        match self {
            Self::RowId | Self::LastUpdatedSequenceNumber => Some(self.name()),
            _ => None,
        }
    }
}

impl IcebergScan {
    /// The scan with those of the table's metadata columns that `names`, in lower case, has, after
    /// its own columns. A column of the table's own hides the metadata column of its name.
    pub(crate) fn with_metadata_columns(mut self, names: &HashSet<String>) -> Result<Self> {
        let columns = (MetadataColumn::OF_TABLES.into_iter())
            .filter(|column| names.contains(column.name()))
            .filter(|column| column.exists_in(self.format_version))
            .filter(|column| {
                !(self.arrow_schema.fields().iter())
                    .any(|field| field.name().eq_ignore_ascii_case(column.name()))
            })
            .filter(|column| !self.metadata_columns.contains(column))
            .collect();
        self.add_metadata_columns(columns)?;
        Ok(self)
    }

    /// The scan of `changes`, with the columns that say what happened to each row.
    pub(crate) fn of_changes(self, changes: Changes) -> Result<Self> {
        let mut scan = self.with_changes(Some(changes));
        for column in MetadataColumn::OF_CHANGES {
            let name = column.name();
            if scan.arrow_schema.field_with_name(name).is_ok() {
                return plan_err!("the changes of a table with a column {name} cannot be read");
            }
        }
        scan.add_metadata_columns(MetadataColumn::OF_CHANGES.to_vec())?;
        Ok(scan)
    }

    fn add_metadata_columns(&mut self, columns: Vec<MetadataColumn>) -> Result<()> {
        if columns.is_empty() {
            return Ok(());
        }
        let mut fields = self.output_schema.fields().to_vec();
        for column in &columns {
            let (data_type, nullable) = match column {
                MetadataColumn::File => (DataType::Utf8, false),
                MetadataColumn::Position => (DataType::Int64, false),
                MetadataColumn::SpecId => (DataType::Int32, false),
                MetadataColumn::Partition => (self.partition_type()?.1, true),
                MetadataColumn::ChangeType => (DataType::Utf8, false),
                MetadataColumn::ChangeOrdinal => (DataType::Int32, false),
                MetadataColumn::CommitSnapshotId => (DataType::Int64, false),
                MetadataColumn::RowId | MetadataColumn::LastUpdatedSequenceNumber => {
                    (DataType::Int64, true)
                }
            };
            fields.push(Arc::new(Field::new(column.name(), data_type, nullable)));
        }
        let metadata = self.output_schema.metadata().clone();
        self.output_schema = Arc::new(ArrowSchema::new_with_metadata(fields, metadata));
        self.metadata_columns.extend(columns);
        Ok(())
    }

    /// The fields of every partition spec of the table, as the `partition` column of `.files`.
    fn partition_type(&self) -> Result<(StructType, DataType)> {
        let partition = partition_type_of(&self.partition_specs, &self.schema)?;
        let data_type = iceberg_type_to_arrow(&Type::Struct(partition.clone()))?;
        Ok((partition, data_type))
    }

    /// Filters of the table's own columns choose the files to read, and are applied above the scan.
    pub(super) fn classify_with_metadata_columns(
        &self,
        filter: &Expr,
    ) -> TableProviderFilterPushDown {
        let own = (filter.column_refs().iter())
            .all(|column| self.arrow_schema.field_with_name(&column.name).is_ok());
        match self.classify_pushdown_for_expr(filter) {
            TableProviderFilterPushDown::Unsupported => TableProviderFilterPushDown::Unsupported,
            _ if own => TableProviderFilterPushDown::Inexact,
            _ => TableProviderFilterPushDown::Unsupported,
        }
    }

    pub(super) async fn scan_with_metadata_columns(
        &self,
        session: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let target = self.projected_arrow_schema(projection)?;
        let limit = limit.filter(|_| filters.is_empty());
        let planned = self.plan_files(session, filters, limit).await?;
        if planned.tasks.is_empty() {
            return Ok(Arc::new(EmptyExec::new(target)));
        }

        let own = self.arrow_schema.fields().len();
        let projection = match projection {
            Some(projection) => projection.clone(),
            None => (0..self.output_schema.fields().len()).collect(),
        };
        let columns = (projection.iter())
            .filter_map(|index| self.metadata_columns.get(index.checked_sub(own)?).copied())
            .collect::<Vec<_>>();
        let constants = (FILE_CONSTANTS.into_iter())
            .filter(|name| {
                columns
                    .iter()
                    .any(|column| column.constants().contains(name))
            })
            .collect::<Vec<_>>();

        // The files hold the table's columns and, if they are read, those of the lineage.
        let file_schema = match columns.iter().any(|column| column.stored().is_some()) {
            true => Arc::new(append_lineage_fields(&self.arrow_schema)?),
            false => Arc::clone(&self.arrow_schema),
        };
        let position = parquet_row_position_field(&file_schema);
        let (partition, partition_type) = self.partition_type()?;
        let constant_fields = (constants.iter())
            .map(|name| {
                let (data_type, nullable) = match *name {
                    FILE => (DataType::Utf8, false),
                    SPEC_ID => (DataType::Int32, false),
                    PARTITION => (partition_type.clone(), true),
                    DATA_SEQUENCE_NUMBER | COMMIT_SNAPSHOT_ID => (DataType::Int64, false),
                    CHANGE_TYPE => (DataType::Utf8, false),
                    CHANGE_ORDINAL => (DataType::Int32, false),
                    _ => (DataType::Int64, true),
                };
                Arc::new(Field::new(*name, data_type, nullable))
            })
            .collect::<Vec<_>>();
        let mut schema = TableSchema::builder(Arc::clone(&file_schema))
            .with_table_partition_cols(constant_fields);
        if columns.iter().any(|column| column.reads_position()) {
            schema = schema.with_virtual_columns(vec![Arc::clone(&position)]);
        }
        let schema = schema.build();

        let table_url = parse_table_uri(&self.table_uri)?;
        let store_ctx = StoreContext::new(
            get_object_store_from_session(session, &table_url)?,
            &table_url,
        )?;
        let tasks = planned.tasks.iter().collect::<Vec<_>>();
        let statistics_columns =
            StatisticsColumns::of(own, &self.expanded_own(&projection, own, filters));
        let mut files = self.create_partitioned_files(
            &store_ctx,
            tasks.iter().map(|task| Arc::clone(&task.data_file)),
            &statistics_columns,
        )?;
        let deletes = self.file_deletes(&tasks, &files)?;
        self.select_live_rows(session, &deletes, &mut files)?;
        for (file, task) in files.iter_mut().zip(&tasks) {
            let data = &task.data_file;
            file.partition_values = (constants.iter())
                .map(|name| match *name {
                    FILE => Ok(ScalarValue::Utf8(Some(data.file_path.clone()))),
                    SPEC_ID => Ok(ScalarValue::Int32(Some(data.partition_spec_id))),
                    PARTITION if partition.fields().is_empty() => {
                        ScalarValue::try_from(&partition_type)
                    }
                    PARTITION => partition_value(&self.partition_specs, data, &partition),
                    FIRST_ROW_ID => Ok(ScalarValue::Int64(data.first_row_id)),
                    DATA_SEQUENCE_NUMBER => Ok(ScalarValue::Int64(Some(task.data_sequence_number))),
                    other => match (other, &task.change) {
                        (CHANGE_TYPE, Some(change)) => Ok(ScalarValue::from(change.kind())),
                        (CHANGE_ORDINAL, Some(change)) => Ok(ScalarValue::from(change.ordinal)),
                        (COMMIT_SNAPSHOT_ID, Some(change)) => {
                            Ok(ScalarValue::from(change.snapshot_id))
                        }
                        _ => internal_err!("no constant {other} of an Iceberg file"),
                    },
                })
                .collect::<Result<_>>()?;
            if let Some(statistics) = file.statistics.take() {
                let mut statistics = Arc::unwrap_or_clone(statistics);
                (statistics.column_statistics)
                    .resize(file_schema.fields().len(), ColumnStatistics::new_unknown());
                *file = file.clone().with_statistics(Arc::new(statistics));
            }
        }

        // What the query reads of the files, of each column once.
        let table_schema = Arc::clone(schema.table_schema());
        let mut read = BTreeSet::new();
        for &index in &projection {
            let Some(column) = index
                .checked_sub(own)
                .and_then(|index| self.metadata_columns.get(index))
            else {
                read.insert(index);
                continue;
            };
            for name in column.constants().iter().copied().chain(column.stored()) {
                read.insert(table_schema.index_of(name)?);
            }
            if column.reads_position() {
                read.insert(table_schema.index_of(position.name())?);
            }
        }

        let object_store_url = self.object_store_url()?;
        let options = crate::datasource::parquet::parquet_options(
            &self.arrow_schema,
            false,
            session.config().options().execution.parquet.clone(),
        );
        let source = ParquetSource::new(schema)
            .with_table_parquet_options(options)
            .with_parquet_file_reader_factory(self.reader_factory(session, &object_store_url)?)
            .with_statistics_bounds(statistics_bounds(session));
        let partitions = session.config().target_partitions();
        let config = FileScanConfigBuilder::new(object_store_url, Arc::new(source))
            .with_file_groups(Self::create_file_groups(files, partitions))
            .with_projection_indices(Some(read.into_iter().collect()))?
            .with_limit(limit)
            .with_expr_adapter(Some(iceberg_schema_evolution_adapter()))
            .build();
        let (scan, _) = create_data_scan(session, config, None, vec![], None, false).await?;

        let scanned = scan.schema();
        let column = |name: &str| -> Result<Arc<dyn PhysicalExpr>> {
            Ok(Arc::new(Column::new(name, scanned.index_of(name)?)))
        };
        let made = (projection.iter().zip(target.fields()))
            .map(|(&index, field)| {
                let expr = match index.checked_sub(own) {
                    None => column(field.name())?,
                    Some(index) => match self.metadata_columns[index] {
                        MetadataColumn::File => column(FILE)?,
                        MetadataColumn::SpecId => column(SPEC_ID)?,
                        MetadataColumn::Partition => column(PARTITION)?,
                        MetadataColumn::ChangeType => column(CHANGE_TYPE)?,
                        MetadataColumn::ChangeOrdinal => column(CHANGE_ORDINAL)?,
                        MetadataColumn::CommitSnapshotId => column(COMMIT_SNAPSHOT_ID)?,
                        MetadataColumn::Position => column(position.name())?,
                        MetadataColumn::RowId => lineage(
                            column(FIRST_ROW_ID)?,
                            column(ROW_ID_COLUMN)?,
                            Arc::new(BinaryExpr::new(
                                column(FIRST_ROW_ID)?,
                                Operator::Plus,
                                column(position.name())?,
                            )),
                        )?,
                        MetadataColumn::LastUpdatedSequenceNumber => lineage(
                            column(FIRST_ROW_ID)?,
                            column(LAST_UPDATED_SEQUENCE_COLUMN)?,
                            column(DATA_SEQUENCE_NUMBER)?,
                        )?,
                    },
                };
                Ok((expr, field.name().clone()))
            })
            .collect::<Result<Vec<_>>>()?;
        let plan: Arc<dyn ExecutionPlan> = match made.is_empty() {
            true => scan,
            false => Arc::new(ProjectionExec::try_new(made, scan)?),
        };
        let plan = self.project_scan_schema(plan, &target)?;
        Ok(match limit {
            Some(limit) => global_limit(plan, limit),
            None => plan,
        })
    }

    /// The table's own columns of `projection` and of `filters`.
    fn expanded_own(&self, projection: &[usize], own: usize, filters: &[Expr]) -> Vec<usize> {
        let projected = projection
            .iter()
            .copied()
            .filter(|&index| index < own)
            .collect();
        self.expanded_projection(Some(&projected), filters)
            .unwrap_or(projected)
    }
}

/// The lineage of a row: what its file holds of it, or else `assigned`; null in a file without
/// row IDs, which the table had before it was upgraded to format version 3.
fn lineage(
    first_row_id: Arc<dyn PhysicalExpr>,
    stored: Arc<dyn PhysicalExpr>,
    assigned: Arc<dyn PhysicalExpr>,
) -> Result<Arc<dyn PhysicalExpr>> {
    let cases: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> = vec![
        (
            Arc::new(IsNullExpr::new(first_row_id)),
            Arc::new(Constant::new(ScalarValue::Int64(None))),
        ),
        (Arc::new(IsNotNullExpr::new(Arc::clone(&stored))), stored),
    ];
    Ok(Arc::new(CaseExpr::try_new(None, cases, Some(assigned))?))
}
