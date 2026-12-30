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

//! The plans of Iceberg writes after the physical optimizer, on one node.

#![expect(clippy::unwrap_used)]

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, Date32Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::config::ConfigNonZeroUsize;
use datafusion_common::stats::Precision;
use datafusion_common::{ColumnStatistics, Result, ScalarValue, Statistics};
use datafusion_datasource::PartitionedFile;
use lakeserve_common_datafusion::catalog::{CatalogPartitionField, PartitionTransform};
use lakeserve_common_datafusion::scan::{
    FileBounds, ParquetPlanning, ScanTable, file_metadata_cache_for, plan_parquet_files,
};
use lakeserve_common_datafusion::session::job::{JobRunner, JobService};
use lakeserve_common_datafusion::session::parallelism::Parallelism;
use lakeserve_common_datafusion::session::topology::{Classification, ProcessResources, Topology};
use lakeserve_source::datasource::{
    MERGE_FILE_COLUMN, MERGE_ROW_INDEX_COLUMN, MERGE_SOURCE_METRIC_COLUMN, OPERATION_COLUMN,
    PhysicalSinkMode, RowLevelCommand,
};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::properties::WriterProperties;
use url::Url;

use crate::io::StoreContext;
use crate::operations::bootstrap::{NewTableMetadataStyle, bootstrap_empty_table_metadata};
use crate::physical_plan::merge_row_projection::IcebergMergeRowProjection;
use crate::physical_plan::write_distribution::{plan_write_exchange, project_write_input};
use crate::physical_plan::write_requirements::{WriteCommand, table_write_requirements};
use crate::physical_plan::{
    IcebergPlanBuilder, IcebergTableConfig, IcebergWriterExec, IcebergWriterExecOptions,
    prepare_iceberg_write_context,
};
use crate::row_level_metadata::{MERGE_FILE_METADATA_COLUMN, MERGE_PARTITION_SPEC_ID_COLUMN};
use crate::spec::{
    NestedField, NullOrder, PartitionSpec, PrimitiveType, SortDirection, SortField, SortOrder,
    TableMetadata, Transform, Type,
};

const TABLE: &str = "file:///warehouse/db/t/";

struct Fixture {
    session: SessionContext,
    store: Arc<InMemory>,
}

impl Fixture {
    fn new() -> Self {
        Self::with_config(SessionConfig::new().with_target_partitions(4))
    }

    fn with_config(config: SessionConfig) -> Self {
        let session = SessionContext::new_with_config(config);
        let store = Arc::new(InMemory::new());
        session.runtime_env().register_object_store(
            &Url::parse("file:///").unwrap(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        Self { session, store }
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("event_date", DataType::Date32, true),
            Field::new("url", DataType::Utf8, true),
        ]))
    }

    /// An Iceberg table of `id`, `event_date` and `url`, sorted by `id` descending if `sorted`,
    /// whose data files are closed at one byte.
    async fn table(&self, spec: PartitionSpec, sorted: bool, version: &str) -> TableMetadata {
        let schema = crate::spec::Schema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "event_date",
                    Type::Primitive(PrimitiveType::Date),
                )),
                Arc::new(NestedField::optional(
                    3,
                    "url",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .unwrap();
        let table_url = Url::parse(TABLE).unwrap();
        let store = StoreContext::new(Arc::clone(&self.store) as _, &table_url).unwrap();
        let properties = [
            ("format-version".to_string(), version.to_string()),
            ("write.target-file-size-bytes".to_string(), "1".to_string()),
        ];
        let mut metadata = bootstrap_empty_table_metadata(
            &table_url,
            &store,
            schema,
            spec,
            &properties,
            NewTableMetadataStyle::Hadoop,
        )
        .await
        .unwrap()
        .table_metadata;
        if sorted {
            metadata.sort_orders.push(SortOrder {
                order_id: 1,
                fields: vec![SortField {
                    source_id: 1,
                    source_ids: vec![],
                    transform: Transform::Identity,
                    direction: SortDirection::Descending,
                    null_order: NullOrder::Last,
                }],
            });
            metadata.default_sort_order_id = Some(1);
        }
        metadata
    }

    /// A scan of `files` Parquet files of 100 rows each, in row groups of 25 rows.
    async fn scan(&self, files: usize) -> Arc<dyn ExecutionPlan> {
        let schema = Self::schema();
        let mut groups = vec![];
        for file in 0..files {
            let rows = (file * 100) as i64..(file * 100 + 100) as i64;
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from_iter_values(rows.clone())),
                Arc::new(Date32Array::from_iter_values(
                    rows.clone().map(|row| 19_000 + (row % 10) as i32),
                )),
                Arc::new(StringArray::from_iter_values(
                    rows.map(|row| format!("https://example.com/{row}")),
                )),
            ];
            let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
            let mut bytes = vec![];
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(25))
                .build();
            let mut writer =
                ArrowWriter::try_new(&mut bytes, Arc::clone(&schema), Some(properties)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let path = format!("source/part-{file}.parquet");
            let size = bytes.len() as u64;
            self.store
                .put(&Path::from(path.as_str()), PutPayload::from(bytes))
                .await
                .unwrap();
            groups.push(FileGroup::new(vec![PartitionedFile::new(path, size)]));
        }
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::parse("file://").unwrap(),
            Arc::new(ParquetSource::new(schema)),
        )
        .with_file_groups(groups)
        .build();
        DataSourceExec::from_data_source(config)
    }

    /// The bytes of the files that `scan` wrote.
    async fn scan_bytes(&self) -> u64 {
        use futures::TryStreamExt;
        self.store
            .list(Some(&Path::from("source")))
            .map_ok(|meta| meta.size)
            .try_fold(0, |total, size| async move { Ok(total + size) })
            .await
            .unwrap()
    }

    /// A scan of `files` Parquet files of 2,000 ascending `id`s each, in row groups of 1,000,
    /// planned as an Iceberg table's that lists them in descending `id` order, dealt to four
    /// file groups.
    async fn clustered_scan(&self, files: usize) -> Arc<dyn ExecutionPlan> {
        let schema = Self::schema();
        let table = ScanTable {
            table: Arc::from("source"),
            snapshot: 1,
            rows: None,
        };
        let mut groups = vec![vec![]; 4];
        for (index, file) in (0..files as i64).rev().enumerate() {
            let ids = file * 2_000..(file + 1) * 2_000;
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from_iter_values(ids.clone())),
                Arc::new(Date32Array::from_iter_values(
                    ids.clone().map(|id| 19_000 + (id % 10) as i32),
                )),
                Arc::new(StringArray::from_iter_values(
                    ids.map(|id| format!("https://example.com/{id}")),
                )),
            ];
            let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
            let mut bytes = vec![];
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(1_000))
                .build();
            let mut writer =
                ArrowWriter::try_new(&mut bytes, Arc::clone(&schema), Some(properties)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let path = format!("source/clustered-{file}.parquet");
            let size = bytes.len() as u64;
            self.store
                .put(&Path::from(path.as_str()), PutPayload::from(bytes))
                .await
                .unwrap();
            let mut statistics = Statistics::new_unknown(&schema);
            statistics.column_statistics[0] = ColumnStatistics {
                min_value: Precision::Inexact(ScalarValue::Int64(Some(file * 2_000))),
                max_value: Precision::Inexact(ScalarValue::Int64(Some((file + 1) * 2_000 - 1))),
                ..ColumnStatistics::new_unknown()
            };
            groups[index % 4].push(
                PartitionedFile::new(path, size)
                    .with_extension(FileBounds(Arc::new(statistics)))
                    .with_extension(table.clone()),
            );
        }
        let url = ObjectStoreUrl::parse("file://").unwrap();
        let groups = plan_parquet_files(
            groups.into_iter().map(FileGroup::new).collect(),
            &(Arc::clone(&self.store) as Arc<dyn ObjectStore>),
            &file_metadata_cache_for(&self.session.runtime_env().cache_manager, &url),
            None,
            ConfigNonZeroUsize::try_new(4).unwrap(),
            ParquetPlanning::default(),
        )
        .await
        .unwrap();
        let config = FileScanConfigBuilder::new(url, Arc::new(ParquetSource::new(schema)))
            .with_file_groups(groups)
            .build();
        DataSourceExec::from_data_source(config)
    }

    /// The `id`s of each data file written into the table, in the order of its rows.
    async fn written_ids(&self) -> Vec<Vec<i64>> {
        use futures::TryStreamExt;
        let files: Vec<_> = self
            .store
            .list(Some(&Path::from("warehouse/db/t")))
            .try_collect()
            .await
            .unwrap();
        let mut written = vec![];
        for file in files
            .iter()
            .filter(|f| f.location.as_ref().ends_with(".parquet"))
        {
            let bytes = self
                .store
                .get(&file.location)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .build()
                .unwrap();
            let mut ids = vec![];
            for batch in reader {
                let batch = batch.unwrap();
                let column = batch.column(0).as_primitive::<Int64Type>();
                ids.extend(column.values().iter().copied());
            }
            written.push(ids);
        }
        written
    }

    /// The optimized plan of an insert into `metadata`'s table, displayed.
    async fn insert(
        &self,
        input: Arc<dyn ExecutionPlan>,
        metadata: &TableMetadata,
        partition_columns: Vec<CatalogPartitionField>,
    ) -> String {
        let plan = self
            .insert_plan(input, metadata, partition_columns, Default::default())
            .await;
        displayable(plan.as_ref()).indent(true).to_string()
    }

    /// The optimized plan of an insert into `metadata`'s table.
    async fn insert_plan(
        &self,
        input: Arc<dyn ExecutionPlan>,
        metadata: &TableMetadata,
        partition_columns: Vec<CatalogPartitionField>,
        options: IcebergWriterExecOptions,
    ) -> Arc<dyn ExecutionPlan> {
        let table_url = Url::parse(TABLE).unwrap();
        let write_context = prepare_iceberg_write_context(
            &table_url,
            Some(metadata),
            &options,
            &partition_columns,
            &PhysicalSinkMode::Append,
            input.schema().as_ref(),
        )
        .unwrap();
        let config = IcebergTableConfig {
            table_url,
            partition_columns,
            table_exists: true,
            options,
            write_context,
        };
        let plan = IcebergPlanBuilder::new(input, config, PhysicalSinkMode::Append)
            .build(&self.session.state())
            .await
            .unwrap();
        self.optimized(plan)
    }

    fn optimize(&self, plan: Arc<dyn ExecutionPlan>) -> String {
        displayable(self.optimized(plan).as_ref())
            .indent(true)
            .to_string()
    }

    fn optimized(&self, mut plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let state = self.session.state();
        for rule in lakeserve_physical_optimizer::get_physical_optimizers(Default::default()) {
            plan = rule.optimize(plan, state.config_options()).unwrap();
        }
        plan
    }
}

fn by_day() -> (PartitionSpec, Vec<CatalogPartitionField>) {
    (
        PartitionSpec::builder()
            .add_field(2, "event_date_day", Transform::Day)
            .build(),
        vec![CatalogPartitionField {
            column: "event_date".to_string(),
            transform: Some(PartitionTransform::Day),
        }],
    )
}

#[tokio::test]
async fn ordered_ctas_writes_sorted_ranges_by_the_query_key() -> Result<()> {
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::sorts::sort::SortExec;

    use crate::operations::staged::{StagedTable, TableDefinition};

    let fixture = Fixture::new();
    let metadata = fixture
        .table(PartitionSpec::unpartitioned_spec(), false, "2")
        .await;
    let staged = StagedTable::create(TableDefinition {
        location: TABLE.into(),
        schema: metadata.current_schema().unwrap().clone(),
        partition_by: vec![],
        sort_order: SortOrder::unsorted_order(),
        properties: vec![("write.target-file-size-bytes".into(), "1".into())],
    })?;
    let source = fixture.scan(4).await;
    let key = PhysicalSortExpr::new_default(Arc::new(Column::new("id", 0)))
        .desc()
        .nulls_last();
    let input: Arc<dyn ExecutionPlan> =
        Arc::new(SortExec::new(LexOrdering::new([key]).unwrap(), source));
    let options = IcebergWriterExecOptions::default();
    let table_url = Url::parse(TABLE).unwrap();
    let write_context = prepare_iceberg_write_context(
        &table_url,
        Some(&staged.metadata),
        &options,
        &[],
        &PhysicalSinkMode::Append,
        input.schema().as_ref(),
    )?;
    let config = IcebergTableConfig {
        table_url,
        partition_columns: vec![],
        table_exists: true,
        options,
        write_context,
    };
    let plan = IcebergPlanBuilder::new(input, config, PhysicalSinkMode::Append)
        .with_staged_table(staged)
        .build(&fixture.session.state())
        .await?;
    let text = fixture.optimize(plan);
    assert!(
        text.contains("partitioning=Range([id@0 DESC NULLS LAST]"),
        "{text}"
    );
    assert!(
        text.contains("SortExec: expr=[id@0 DESC NULLS LAST], preserve_partitioning=[true]"),
        "{text}"
    );
    Ok(())
}

#[tokio::test]
async fn existing_table_index_is_optional_after_an_external_schema_change() -> Result<()> {
    use futures::TryStreamExt;

    use crate::equality_index::{COLUMN, indexed_field, sidecar_path};

    for (name, text_indexes, field_id) in [
        ("url", false, None),
        ("url", true, Some(3)),
        ("external_old_name", true, None),
    ] {
        let fixture = Fixture::new();
        let mut metadata = fixture
            .table(PartitionSpec::unpartitioned_spec(), false, "2")
            .await;
        metadata.properties.insert(COLUMN.into(), name.into());
        let options = IcebergWriterExecOptions {
            text_indexes,
            ..Default::default()
        };
        let plan = fixture
            .insert_plan(fixture.scan(1).await, &metadata, vec![], options)
            .await;
        let mut writer = &plan;
        while !writer.is::<IcebergWriterExec>() {
            writer = writer.children()[0];
        }
        collect(Arc::clone(writer), fixture.session.task_ctx()).await?;
        let files: Vec<_> = fixture
            .store
            .list(Some(&Path::from("warehouse/db/t/data")))
            .try_collect()
            .await
            .unwrap();
        for data in files
            .iter()
            .filter(|f| f.location.as_ref().ends_with(".parquet"))
        {
            assert_eq!(indexed_field(&data.location), field_id);
            if let Some(companion) = sidecar_path(&data.location) {
                assert!(files.iter().any(|f| f.location == companion));
            }
        }
        assert_eq!(
            fixture
                .written_ids()
                .await
                .iter()
                .map(Vec::len)
                .sum::<usize>(),
            100
        );
    }
    Ok(())
}

/// An unpartitioned insert needs no exchange: each scan partition writes its own files.
#[tokio::test]
async fn unpartitioned_insert_writes_from_every_scan_partition() -> Result<()> {
    let fixture = Fixture::new();
    let metadata = fixture
        .table(PartitionSpec::unpartitioned_spec(), false, "2")
        .await;
    let plan = fixture
        .insert(fixture.scan(4).await, &metadata, vec![])
        .await;
    insta::assert_snapshot!(plan, @r"
        IcebergCommitExec(table_path=file:///warehouse/db/t/)
          CoalescePartitionsExec
            IcebergWriterExec(table_path=file:///warehouse/db/t/, writers=4, fanout)
              DataSourceExec: file_groups={4 groups: [[source/part-0.parquet], [source/part-1.parquet], [source/part-2.parquet], [source/part-3.parquet]]}, projection=[id, event_date, url], file_type=parquet
    ");
    Ok(())
}

/// A small insert coalesces its scan partitions into as many writers as its size calls for.
#[tokio::test]
async fn small_insert_coalesces_writers() -> Result<()> {
    let fixture = Fixture::new();
    let mut metadata = fixture
        .table(PartitionSpec::unpartitioned_spec(), false, "2")
        .await;
    metadata.properties.insert(
        "write.target-file-size-bytes".to_string(),
        "100000".to_string(),
    );
    let plan = fixture
        .insert(fixture.scan(4).await, &metadata, vec![])
        .await;
    insta::assert_snapshot!(plan, @r"
        IcebergCommitExec(table_path=file:///warehouse/db/t/)
          IcebergWriterExec(table_path=file:///warehouse/db/t/, writers=1, fanout)
            CoalescePartitionsExec
              DataSourceExec: file_groups={4 groups: [[source/part-0.parquet], [source/part-1.parquet], [source/part-2.parquet], [source/part-3.parquet]]}, projection=[id, event_date, url], file_type=parquet
    ");
    Ok(())
}

/// A scan that the optimizer splits over every core is coalesced into the writers its size calls
/// for, so that each writer's files reach the target size.
#[tokio::test]
async fn split_scan_coalesces_into_its_writers() -> Result<()> {
    let fixture = Fixture::new();
    fixture
        .session
        .state_ref()
        .write()
        .config_mut()
        .options_mut()
        .optimizer
        .repartition_file_min_size = 0;
    let input = fixture.scan(1).await;
    let size = fixture
        .store
        .head(&Path::from("source/part-0.parquet"))
        .await
        .unwrap()
        .size;
    let mut metadata = fixture
        .table(PartitionSpec::unpartitioned_spec(), false, "2")
        .await;
    metadata.properties.insert(
        "write.target-file-size-bytes".to_string(),
        size.div_ceil(2).to_string(),
    );
    let plan = fixture.insert(input, &metadata, vec![]).await;
    insta::assert_snapshot!(plan, @r"
    IcebergCommitExec(table_path=file:///warehouse/db/t/)
      CoalescePartitionsExec
        IcebergWriterExec(table_path=file:///warehouse/db/t/, writers=2, fanout)
          CoalesceExec: partitions=2
            DataSourceExec: file_groups={4 groups: [[source/part-0.parquet:0..1682], [source/part-0.parquet:1682..3364], [source/part-0.parquet:3364..5046], [source/part-0.parquet:5046..6725]]}, projection=[id, event_date, url], file_type=parquet
    ");
    Ok(())
}

/// A copy of sorted files that its table lists out of key order writes every data file in key
/// order: each writer reads adjacent row groups, those of a file in the file's order.
#[tokio::test]
async fn copy_writes_adjacent_row_groups_in_key_order() -> Result<()> {
    let fixture = Fixture::new();
    let input = fixture.clustered_scan(6).await;
    let mut metadata = fixture
        .table(PartitionSpec::unpartitioned_spec(), false, "2")
        .await;
    let bytes = fixture.scan_bytes().await;
    metadata.properties.insert(
        "write.target-file-size-bytes".to_string(),
        (bytes / 4).to_string(),
    );
    let plan = fixture
        .insert_plan(input, &metadata, vec![], Default::default())
        .await;
    let mut writer = &plan;
    while !writer.is::<IcebergWriterExec>() {
        writer = writer.children()[0];
    }
    assert_eq!(writer.output_partitioning().partition_count(), 4);
    collect(Arc::clone(writer), fixture.session.task_ctx()).await?;
    let written = fixture.written_ids().await;
    assert_eq!(written.iter().map(Vec::len).sum::<usize>(), 12_000);
    for ids in &written {
        assert!(ids.is_sorted(), "{ids:?}");
    }
    Ok(())
}

/// A partitioned insert hashes the day values it projects once to the writers, which keep a
/// file open per day.
#[tokio::test]
async fn partitioned_insert_hashes_transformed_values() -> Result<()> {
    let fixture = Fixture::new();
    let (spec, partition_columns) = by_day();
    let metadata = fixture.table(spec, false, "2").await;
    let plan = fixture
        .insert(fixture.scan(4).await, &metadata, partition_columns)
        .await;
    insta::assert_snapshot!(plan, @r"
        IcebergCommitExec(table_path=file:///warehouse/db/t/)
          CoalescePartitionsExec
            IcebergWriterExec(table_path=file:///warehouse/db/t/, writers=4, fanout)
              RepartitionExec: partitioning=Hash([__iceberg_partition_0@3], 4), input_partitions=4
                DataSourceExec: file_groups={4 groups: [[source/part-0.parquet], [source/part-1.parquet], [source/part-2.parquet], [source/part-3.parquet]]}, projection=[id, event_date, url, days(event_date@1) as __iceberg_partition_0], file_type=parquet
    ");
    Ok(())
}

/// A sorted, partitioned insert sends ranges of the sort key sampled from the scan to every
/// writer, each of which sorts its rows and writes one day at a time.
#[tokio::test]
async fn sorted_insert_ranges_over_every_writer() -> Result<()> {
    let fixture = Fixture::new();
    let (spec, partition_columns) = by_day();
    let metadata = fixture.table(spec, true, "2").await;
    let plan = fixture
        .insert(fixture.scan(4).await, &metadata, partition_columns)
        .await;
    insta::assert_snapshot!(plan, @r"
        IcebergCommitExec(table_path=file:///warehouse/db/t/)
          CoalescePartitionsExec
            IcebergWriterExec(table_path=file:///warehouse/db/t/, writers=4, clustered)
              SortExec: expr=[__iceberg_partition_0@3 ASC, id@0 DESC NULLS LAST], preserve_partitioning=[true]
                RepartitionExec: partitioning=Range([__iceberg_partition_0@3 ASC, id@0 DESC NULLS LAST], [(2022-01-10, 152), (2022-01-12, 4), (2022-01-15, 157)], 4), input_partitions=4
                  DataSourceExec: file_groups={4 groups: [[source/part-0.parquet], [source/part-1.parquet], [source/part-2.parquet], [source/part-3.parquet]]}, projection=[id, event_date, url, days(event_date@1) as __iceberg_partition_0], file_type=parquet
    ");
    Ok(())
}

/// A sorted insert whose input cannot be sampled, large enough for every writer, is still sorted
/// by each writer.
#[tokio::test]
async fn sorted_insert_without_sample_sorts_locally() -> Result<()> {
    use datafusion::datasource::memory::MemorySourceConfig;

    let fixture = Fixture::new();
    let metadata = fixture
        .table(PartitionSpec::unpartitioned_spec(), true, "2")
        .await;
    let schema = Fixture::schema();
    let wide = "b".repeat(64 << 20);
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Date32Array::from(vec![19_000, 19_001])),
            Arc::new(StringArray::from(vec!["a", wide.as_str()])),
        ],
    )?;
    let input =
        MemorySourceConfig::try_new_exec(&[vec![batch.clone()], vec![batch]], schema, None)?;
    let plan = fixture.insert(input, &metadata, vec![]).await;
    insta::assert_snapshot!(plan, @r"
        IcebergCommitExec(table_path=file:///warehouse/db/t/)
          CoalescePartitionsExec
            IcebergWriterExec(table_path=file:///warehouse/db/t/, writers=4, clustered)
              SortExec: expr=[id@0 DESC NULLS LAST], preserve_partitioning=[true]
                ExplicitRepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=2
                  DataSourceExec: partitions=2, partition_sizes=[1, 1]
    ");
    Ok(())
}

/// A sorted insert of rows in memory that fits one file is sorted on every core and merged in
/// order into one writer, which writes one file per partition.
#[tokio::test]
async fn sorted_insert_for_one_writer_sorts_in_parallel() -> Result<()> {
    use datafusion::datasource::memory::MemorySourceConfig;

    let fixture = Fixture::new();
    let (spec, partition_columns) = by_day();
    let mut metadata = fixture.table(spec, true, "2").await;
    metadata.properties.insert(
        "write.target-file-size-bytes".to_string(),
        (512 << 20).to_string(),
    );
    let schema = Fixture::schema();
    let wide = "x".repeat(1 << 20);
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..10)),
            Arc::new(Date32Array::from(vec![19_000; 10])),
            Arc::new(StringArray::from(vec![wide.as_str(); 10])),
        ],
    )?;
    let input = MemorySourceConfig::try_new_exec(
        &[vec![batch.clone(), batch.clone()], vec![batch]],
        schema,
        None,
    )?;
    let plan = fixture.insert(input, &metadata, partition_columns).await;
    let lines: Vec<&str> = plan.lines().map(str::trim).collect();
    assert!(
        lines[1].starts_with("IcebergWriterExec(table_path=file:///warehouse/db/t/, writers=1"),
        "{plan}"
    );
    assert!(lines[2].starts_with("SortPreservingMergeExec"), "{plan}");
    assert!(lines[3].starts_with("SortExec"), "{plan}");
    assert!(lines[3].ends_with("preserve_partitioning=[true]"), "{plan}");
    assert!(lines[4].contains("RoundRobinBatch(4)"), "{plan}");
    assert_eq!(plan.matches("SortExec").count(), 1, "{plan}");
    Ok(())
}

/// Rows decoded from an IPC stream share its buffers. A write of them is sized by what their
/// rows take, not by the shared buffers counted once for every column.
#[tokio::test]
async fn rows_decoded_from_ipc_are_sized_by_their_rows() -> Result<()> {
    use datafusion::arrow::ipc::reader::StreamReader;
    use datafusion::arrow::ipc::writer::StreamWriter;
    use datafusion::datasource::memory::MemorySourceConfig;

    let fixture = Fixture::new();
    let mut metadata = fixture
        .table(PartitionSpec::unpartitioned_spec(), true, "2")
        .await;
    metadata.properties.insert(
        "write.target-file-size-bytes".to_string(),
        (4 << 20).to_string(),
    );
    let schema = Fixture::schema();
    let wide = "x".repeat(1 << 20);
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..10)),
            Arc::new(Date32Array::from(vec![19_000; 10])),
            Arc::new(StringArray::from(vec![wide.as_str(); 10])),
        ],
    )?;
    let mut writer = StreamWriter::try_new(Vec::new(), &schema)?;
    writer.write(&batch)?;
    let encoded = writer.into_inner()?;
    let decoded = StreamReader::try_new(encoded.as_slice(), None)?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let input = MemorySourceConfig::try_new_exec(&[decoded], schema, None)?;
    let plan = fixture.insert(input, &metadata, vec![]).await;
    assert!(plan.contains("writers=1,"), "{plan}");
    Ok(())
}

/// A merge-on-read UPDATE of a partitioned table hashes the deleted rows by their data file
/// and the inserted rows by their day (deletion vectors in v3).
#[tokio::test]
async fn merge_on_read_update_hashes_files_and_days() -> Result<()> {
    use datafusion::arrow::array::{Int32Array, new_null_array};
    use datafusion::datasource::memory::MemorySourceConfig;

    let (spec, partition_columns) = by_day();
    for version in ["2", "3"] {
        let fixture = Fixture::new();
        let metadata = fixture.table(spec.clone(), false, version).await;
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("event_date", DataType::Date32, true),
            Field::new("url", DataType::Utf8, true),
            Field::new(MERGE_FILE_COLUMN, DataType::Utf8, true),
            Field::new(MERGE_ROW_INDEX_COLUMN, DataType::Int64, true),
            Field::new(MERGE_PARTITION_SPEC_ID_COLUMN, DataType::Int32, true),
            Field::new(MERGE_FILE_METADATA_COLUMN, DataType::Utf8, true),
            Field::new(OPERATION_COLUMN, DataType::Int32, false),
            Field::new(MERGE_SOURCE_METRIC_COLUMN, DataType::Int64, true),
        ]));
        let columns = input_schema
            .fields()
            .iter()
            .map(|field| match field.name().as_str() {
                "id" => Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
                OPERATION_COLUMN => Arc::new(Int32Array::from(vec![0, 0])),
                _ => new_null_array(field.data_type(), 2),
            })
            .collect();
        let batch = RecordBatch::try_new(Arc::clone(&input_schema), columns)?;
        let input = MemorySourceConfig::try_new_exec(
            &[vec![batch.clone()], vec![batch]],
            Arc::clone(&input_schema),
            None,
        )?;
        let table_url = Url::parse(TABLE).unwrap();
        let mut options = IcebergWriterExecOptions::default();
        let data_schema = IcebergMergeRowProjection::try_new(input_schema)?.data_schema();
        let write_context = prepare_iceberg_write_context(
            &table_url,
            Some(&metadata),
            &options,
            &partition_columns,
            &PhysicalSinkMode::Append,
            data_schema.as_ref(),
        )?;
        options.requirements = table_write_requirements(
            WriteCommand::PositionDelta(RowLevelCommand::Update),
            &write_context,
            &options,
        )?;
        let writer = IcebergWriterExec::new_merge(
            project_write_input(input, &write_context, &options.requirements)?,
            table_url,
            partition_columns.clone(),
            PhysicalSinkMode::Append,
            true,
            options,
            write_context,
        )?;
        let plan = plan_write_exchange(&fixture.session.state(), writer).await?;
        let plan = fixture.optimize(plan);
        if version == "2" {
            insta::assert_snapshot!(plan, @r"
                IcebergWriterExec(table_path=file:///warehouse/db/t/, row_level_mode=MergeOnRead, writers=4, fanout)
                  RepartitionExec: partitioning=Hash([__lakeserve_iceberg_partition_spec_id@5, __lakeserve_iceberg_file_metadata@6, __iceberg_partition_0@9], 4), input_partitions=2
                    ProjectionExec: expr=[id@0 as id, event_date@1 as event_date, url@2 as url, __lakeserve_file_path@3 as __lakeserve_file_path, __lakeserve_file_row_index@4 as __lakeserve_file_row_index, __lakeserve_iceberg_partition_spec_id@5 as __lakeserve_iceberg_partition_spec_id, __lakeserve_iceberg_file_metadata@6 as __lakeserve_iceberg_file_metadata, __lakeserve_operation_type@7 as __lakeserve_operation_type, __lakeserve_merge_source_metric@8 as __lakeserve_merge_source_metric, days(event_date@1) as __iceberg_partition_0]
                      DataSourceExec: partitions=2, partition_sizes=[1, 1]
            ");
        } else {
            insta::assert_snapshot!(plan, @r"
                IcebergWriterExec(table_path=file:///warehouse/db/t/, row_level_mode=MergeOnRead, writers=4, fanout)
                  RepartitionExec: partitioning=Hash([__lakeserve_file_path@3, CASE WHEN __lakeserve_file_path@3 IS NULL THEN __iceberg_partition_0@9 END], 4), input_partitions=2
                    ProjectionExec: expr=[id@0 as id, event_date@1 as event_date, url@2 as url, __lakeserve_file_path@3 as __lakeserve_file_path, __lakeserve_file_row_index@4 as __lakeserve_file_row_index, __lakeserve_iceberg_partition_spec_id@5 as __lakeserve_iceberg_partition_spec_id, __lakeserve_iceberg_file_metadata@6 as __lakeserve_iceberg_file_metadata, __lakeserve_operation_type@7 as __lakeserve_operation_type, __lakeserve_merge_source_metric@8 as __lakeserve_merge_source_metric, days(event_date@1) as __iceberg_partition_0]
                      DataSourceExec: partitions=2, partition_sizes=[1, 1]
            ");
        }
    }
    Ok(())
}

/// A small sorted insert writes one sorted file.
#[tokio::test]
async fn small_sorted_insert_uses_one_writer() -> Result<()> {
    let fixture = Fixture::new();
    let mut metadata = fixture
        .table(PartitionSpec::unpartitioned_spec(), true, "2")
        .await;
    metadata.properties.insert(
        "write.target-file-size-bytes".to_string(),
        "100000".to_string(),
    );
    let plan = fixture
        .insert(fixture.scan(4).await, &metadata, vec![])
        .await;
    insta::assert_snapshot!(plan, @r"
        IcebergCommitExec(table_path=file:///warehouse/db/t/)
          IcebergWriterExec(table_path=file:///warehouse/db/t/, writers=1, clustered)
            SortExec: expr=[id@0 DESC NULLS LAST], preserve_partitioning=[false]
              CoalescePartitionsExec
                DataSourceExec: file_groups={4 groups: [[source/part-0.parquet], [source/part-1.parquet], [source/part-2.parquet], [source/part-3.parquet]]}, projection=[id, event_date, url], file_type=parquet
    ");
    Ok(())
}

fn by_bucket(buckets: u32) -> (PartitionSpec, Vec<CatalogPartitionField>) {
    (
        PartitionSpec::builder()
            .add_field(1, "id_bucket", Transform::Bucket(buckets))
            .build(),
        vec![CatalogPartitionField {
            column: "id".to_string(),
            transform: Some(PartitionTransform::Bucket(buckets)),
        }],
    )
}

/// An insert of few partitions spreads each over as many writers as it fills with files of the
/// target size: all of them, round-robin, or some, by a random salt hashed with the partition;
/// hashed by partition alone, a partition is written by one writer.
#[tokio::test]
async fn few_partitions_spread_over_writers_as_far_as_files_keep_the_target_size() -> Result<()> {
    let fixture = Fixture::new();
    let (spec, partition_columns) = by_bucket(2);
    let mut metadata = fixture.table(spec, false, "2").await;
    // Files close at one byte: every writer writes both buckets.
    let plan = fixture
        .insert(fixture.scan(4).await, &metadata, partition_columns.clone())
        .await;
    assert!(!plan.contains("Hash("), "{plan}");
    assert!(plan.contains("writers=4"), "{plan}");
    // Files that a bucket fills on two or three of the four writers: each bucket spreads over
    // that many, by a salt.
    let bytes = fixture.scan_bytes().await;
    metadata.properties.insert(
        "write.target-file-size-bytes".to_string(),
        (bytes / 6).to_string(),
    );
    let plan = fixture
        .insert(fixture.scan(4).await, &metadata, partition_columns)
        .await;
    assert!(
        plan.contains("Hash([__iceberg_partition_0@3, CAST(random() * "),
        "{plan}"
    );
    assert!(plan.contains("AS Int64)], 4)"), "{plan}");
    // Four buckets a writer keep every writer busy, hashed.
    let fixture = Fixture::new();
    let (spec, partition_columns) = by_bucket(16);
    let metadata = fixture.table(spec, false, "2").await;
    let plan = fixture
        .insert(fixture.scan(4).await, &metadata, partition_columns)
        .await;
    assert!(!plan.contains("random()"), "{plan}");
    assert!(
        plan.contains("Hash([__iceberg_partition_0@3], 4)"),
        "{plan}"
    );
    Ok(())
}

/// A job runner whose queries run on workers of four cores, three of them.
pub(crate) struct ThreeWorkers;

#[async_trait::async_trait]
impl JobRunner for ThreeWorkers {
    async fn execute(
        &self,
        _: &SessionContext,
        _: Arc<dyn ExecutionPlan>,
    ) -> Result<SendableRecordBatchStream> {
        unimplemented!("the tests only plan")
    }

    fn explain(&self, _: &SessionContext, _: Arc<dyn ExecutionPlan>) -> Result<Option<String>> {
        Ok(None)
    }

    async fn stop(&self) {}

    fn can_place_buffered_write(&self, _: &SessionConfig, _: u64) -> bool {
        true
    }

    fn topology(&self) -> Arc<Topology> {
        Arc::new(Topology::with_workers(
            ProcessResources::with_cores(4),
            vec![ProcessResources::with_cores(4); 3],
        ))
    }

    fn classify(&self, _: &Arc<dyn ExecutionPlan>, _: &SessionConfig) -> Result<Classification> {
        Ok(self.topology().default_classification())
    }
}

/// A write spreads its writers over the cores of all the workers that run it, not those of one;
/// a session that set its partitions writes in that many.
#[tokio::test]
async fn writers_spread_over_every_workers_cores() -> Result<()> {
    for (set, writers) in [(false, 12), (true, 4)] {
        let parallelism = Parallelism::new(false);
        parallelism.record_set(set);
        let fixture = Fixture::with_config(
            SessionConfig::new()
                .with_target_partitions(4)
                .with_extension(Arc::new(JobService::new(Box::new(ThreeWorkers))))
                .with_extension(Arc::new(parallelism)),
        );
        let metadata = fixture
            .table(PartitionSpec::unpartitioned_spec(), false, "2")
            .await;
        let plan = fixture
            .insert(fixture.scan(16).await, &metadata, vec![])
            .await;
        assert!(
            plan.contains(&format!("writers={writers},")),
            "expected {writers} writers:\n{plan}"
        );
    }
    Ok(())
}

fn buffered_rows(dates: Vec<i32>, chunk: usize) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::datasource::memory::MemorySourceConfig;

    let schema = Fixture::schema();
    let rows = dates.len();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..rows as i64)),
            Arc::new(Date32Array::from(dates)),
            Arc::new(StringArray::from(vec!["test"; rows])),
        ],
    )?;
    let batches = (0..rows)
        .step_by(chunk)
        .map(|i| batch.slice(i, chunk.min(rows - i)))
        .collect();
    Ok(MemorySourceConfig::try_new_exec(&[batches], schema, None)?)
}

#[tokio::test]
async fn only_small_buffered_jobs_on_workers_can_defer_the_trial() -> Result<()> {
    use super::write_distribution::plan_memory_write;

    for (workers, buffered, sorted, limit, defer) in [
        (false, true, false, None, false),
        (true, false, false, None, false),
        (true, true, true, None, false),
        (true, true, false, None, true),
        (true, true, false, Some(100), true),
    ] {
        let fixture = if workers {
            Fixture::with_config(
                SessionConfig::new()
                    .with_extension(Arc::new(JobService::new(Box::new(ThreeWorkers)))),
            )
        } else {
            Fixture::new()
        };
        let metadata = fixture
            .table(PartitionSpec::unpartitioned_spec(), sorted, "2")
            .await;
        let input = buffered_rows(vec![19000; 8192], 137)?;
        let mut options = IcebergWriterExecOptions {
            buffered_writer_id: buffered.then(uuid::Uuid::new_v4),
            max_rows: limit,
            target_file_size_bytes: Some(512 << 20),
            ..Default::default()
        };
        let context = prepare_iceberg_write_context(
            &Url::parse(TABLE).unwrap(),
            Some(&metadata),
            &options,
            &[],
            &PhysicalSinkMode::Append,
            input.schema().as_ref(),
        )?;
        options.requirements = table_write_requirements(WriteCommand::Insert, &context, &options)?;
        plan_memory_write(
            &fixture.session.state(),
            &input,
            &context,
            &mut options,
            &[],
        )?;
        assert_eq!(
            options.max_rows,
            if buffered { limit.or(Some(8192)) } else { None }
        );
        let plan = serde_json::to_vec(&options).unwrap();
        let decoded: IcebergWriterExecOptions = serde_json::from_slice(&plan).unwrap();
        assert_eq!(
            decoded.sampled_encoding.and_then(|e| e.deferred_rows),
            defer.then_some(8192)
        );
    }
    Ok(())
}

#[tokio::test]
async fn buffered_inserts_cluster_recurring_days_and_respect_overrides() -> Result<()> {
    let fixture = Fixture::new();
    let (spec, columns) = by_day();
    let mut table = fixture.table(spec, false, "2").await;
    table.properties.insert(
        "write.target-file-size-bytes".into(),
        (128 << 20).to_string(),
    );
    let days: Vec<_> = (0..16384).map(|i| 19000 + i % 64).collect();
    let mut ordered = days.clone();
    ordered.sort_unstable();
    for (values, clustered) in [
        (days.clone(), true),
        (ordered.clone(), false),
        ((0..16384).map(|i| i % 32).collect(), false),
        (
            (0..16384).map(|i| i % 24 + (i / 1024 % 2) * 24).collect(),
            true,
        ),
        (
            (0..16384).map(|i| i % 16 + (i / 4096) * 16).collect(),
            false,
        ),
    ] {
        let plan = fixture
            .insert(buffered_rows(values, 541)?, &table, columns.clone())
            .await;
        assert_eq!(plan.contains("clustered)"), clustered, "{plan}");
        assert_eq!(plan.contains("SortExec:"), clustered, "{plan}");
    }
    for (value, input) in [("true", days), ("false", ordered)] {
        table
            .properties
            .insert("write.spark.fanout.enabled".into(), value.into());
        let plan = fixture
            .insert(buffered_rows(input, 1024)?, &table, columns.clone())
            .await;
        assert_eq!(plan.contains("fanout)"), value == "true", "{plan}");
    }
    Ok(())
}

#[tokio::test]
async fn buffered_inserts_count_transformed_keys_and_write_each_bucket_once() -> Result<()> {
    for buckets in [4, 64] {
        let fixture = Fixture::new();
        let (spec, columns) = by_bucket(buckets);
        let mut table = fixture.table(spec, false, "2").await;
        table.properties.insert(
            "write.target-file-size-bytes".into(),
            (128 << 20).to_string(),
        );
        let plan = fixture
            .insert_plan(
                buffered_rows(vec![19000; 16384], 512)?,
                &table,
                columns,
                Default::default(),
            )
            .await;
        let rendered = displayable(plan.as_ref()).indent(true).to_string();
        assert_eq!(rendered.contains("clustered)"), buckets > 32, "{rendered}");
        collect(plan, fixture.session.task_ctx()).await?;
        let files = fixture.written_ids().await;
        assert_eq!(files.len(), buckets as usize);
        let mut ids = files.into_iter().flatten().collect::<Vec<_>>();
        ids.sort_unstable();
        assert!(ids.into_iter().eq(0..16384));
    }
    Ok(())
}

/// A sorted buffered insert can use range distribution even without a file
/// scan. A row belongs to just one range and retains the table's direction.
#[tokio::test]
async fn buffered_sort_distributes_disjoint_ranges() -> Result<()> {
    use datafusion::datasource::memory::MemorySourceConfig;

    let fixture = Fixture::new();
    let mut table = fixture
        .table(PartitionSpec::unpartitioned_spec(), true, "2")
        .await;
    table.properties.insert(
        "write.target-file-size-bytes".into(),
        (128 << 20).to_string(),
    );
    let schema = Fixture::schema();
    let wide = "x".repeat(1024);
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..32768).map(|i| (i * 31) % 32768),
            )),
            Arc::new(Date32Array::from(vec![19000; 32768])),
            Arc::new(StringArray::from(vec![wide.as_str(); 32768])),
        ],
    )?;
    let (spec, columns) = by_bucket(16);
    let hash_fixture = Fixture::new();
    let mut buckets = hash_fixture.table(spec, false, "2").await;
    buckets.properties.insert(
        "write.target-file-size-bytes".into(),
        (128 << 20).to_string(),
    );
    let input =
        MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], Arc::clone(&schema), None)?;
    let hash = hash_fixture.insert(input, &buckets, columns).await;
    assert!(
        hash.contains("Hash([__iceberg_partition_0@3], 2)"),
        "{hash}"
    );
    // A round-robin before the projection can spread bucket evaluation.
    // The writer itself must receive just the planned hash or range.
    assert_eq!(hash.matches("partitioning=Hash(").count(), 1, "{hash}");
    assert!(hash.contains("writers=2, fanout"), "{hash}");

    let input = MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None)?;
    let plan = fixture
        .insert_plan(input, &table, vec![], Default::default())
        .await;
    let rendered = displayable(plan.as_ref()).indent(true).to_string();
    assert!(rendered.contains("Range([id@0 DESC"), "{rendered}");
    assert!(!rendered.contains("partitioning=Hash("), "{rendered}");
    assert!(rendered.contains("writers=2, clustered"), "{rendered}");
    collect(plan, fixture.session.task_ctx()).await?;
    let mut files = fixture.written_ids().await;
    assert_eq!(files.len(), 2, "{rendered}");
    files.sort_by_key(|rows| std::cmp::Reverse(rows[0]));
    assert!(
        files.into_iter().flatten().eq((0..32768).rev()),
        "{rendered}"
    );

    Ok(())
}

/// A second stride through the sample can see just one of eight interleaved
/// days. Keep whole days when balanced, but still split a single hot day.
#[tokio::test]
async fn buffered_ranges_keep_balanced_partitions_whole() -> Result<()> {
    use datafusion::datasource::memory::MemorySourceConfig;

    const ROWS: i64 = 131_072;
    let schema = Fixture::schema();
    let payload = "x".repeat(256);
    for (days, hash) in [(1, false), (8, false), (8, true)] {
        let fixture = Fixture::new();
        let (spec, columns) = by_day();
        let mut table = fixture.table(spec, true, "2").await;
        table.properties.insert(
            "write.target-file-size-bytes".into(),
            (128 << 20).to_string(),
        );
        if hash {
            table
                .properties
                .insert("write.distribution-mode".into(), "hash".into());
        }
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    (0..ROWS).map(|i| i * 31 % ROWS),
                )),
                Arc::new(Date32Array::from_iter(
                    (0..ROWS).map(|i| (i % days != 0).then_some(19000 + (i % days) as i32)),
                )),
                Arc::new(StringArray::from(vec![payload.as_str(); ROWS as usize])),
            ],
        )?;
        let input = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let plan = fixture
            .insert_plan(input, &table, columns, Default::default())
            .await;
        let rendered = displayable(plan.as_ref()).indent(true).to_string();
        assert!(rendered.contains("writers=2, clustered"), "{rendered}");
        let mut node = &plan;
        while !node.is::<IcebergWriterExec>() {
            node = node.children()[0];
        }
        let writer = node.downcast_ref::<IcebergWriterExec>().unwrap();
        if hash {
            assert!(rendered.contains("partitioning=Hash("), "{rendered}");
        }
        let aligned = days == 8 && !hash;
        assert_eq!(
            rendered.contains("Range([__iceberg_partition_0@3 ASC]"),
            aligned,
            "{rendered}"
        );
        assert_eq!(
            writer.options().range_batch_rows,
            aligned.then(|| fixture.session.state().config().batch_size().div_ceil(2))
        );
        collect(plan, fixture.session.task_ctx()).await?;
        let mut files = fixture.written_ids().await;
        if days == 8 {
            assert_eq!(files.len(), 8, "{rendered}");
            files.sort_by_key(|rows| rows[0] % days);
            for (key, ids) in (0..days).zip(files) {
                assert!(
                    ids.into_iter()
                        .eq((0..ROWS / days).rev().map(|i| i * days + key))
                );
            }
        } else {
            assert!(
                rendered.contains("Range([__iceberg_partition_0@3 ASC, id@0 DESC"),
                "{rendered}"
            );
            assert_eq!(files.len(), 2, "{rendered}");
            files.sort_by_key(|rows| std::cmp::Reverse(rows[0]));
            assert!(files.into_iter().flatten().eq((0..ROWS).rev()));
        }
    }
    Ok(())
}

/// A hash exchange can split a large input into batches too small for a
/// per-file dictionary trial. Check what the resulting Parquet files use.
#[tokio::test]
async fn buffered_dictionary_decision_survives_short_partition_runs() -> Result<()> {
    use datafusion::datasource::memory::MemorySourceConfig;
    use futures::TryStreamExt;

    for repeated in [false, true] {
        let fixture = Fixture::new();
        let (spec, columns) = by_day();
        let mut table = fixture.table(spec, false, "2").await;
        table.properties.insert(
            "write.target-file-size-bytes".into(),
            (128 << 20).to_string(),
        );
        let schema = Fixture::schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(0..16384)),
                Arc::new(Date32Array::from_iter_values(
                    (0..16384).map(|i| 19000 + i % 4),
                )),
                Arc::new(StringArray::from_iter_values((0..16384).map(|i| {
                    let key = if repeated { i % 64 } else { i };
                    format!("https://example.org/{key:016}")
                }))),
            ],
        )?;
        let runs = (0..16).map(|i| batch.slice(i * 1024, 1024)).collect();
        let input = MemorySourceConfig::try_new_exec(&[runs], schema, None)?;
        let plan = fixture
            .insert_plan(input, &table, columns, Default::default())
            .await;
        collect(plan, fixture.session.task_ctx()).await?;
        let mut files = fixture.store.list(Some(&Path::from("warehouse/db/t")));
        let mut checked = 0;
        while let Some(file) = files.try_next().await.unwrap() {
            if file.location.as_ref().ends_with(".parquet") {
                let bytes = fixture
                    .store
                    .get(&file.location)
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap();
                let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
                let column = reader.metadata().row_group(0).column(2);
                assert_eq!(column.dictionary_page_offset().is_some(), repeated);
                checked += 1;
            }
        }
        assert_eq!(checked, 4);
    }
    Ok(())
}
