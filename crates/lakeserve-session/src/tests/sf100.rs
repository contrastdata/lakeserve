//! Iceberg tables with the statistics of the TPC-DS and TPC-H tables at scale factor 100, for
//! planning queries as a server plans them over the real tables, without their data.
//!
//! A fixture (`sf100/tpcds.jsonl`, `sf100/tpch.jsonl`) holds, as `sf100/extract.py` read them
//! from the tables' metadata, a line for each table and then a line for each of its data files.
//! The table's line has its schema with each column's distinct values, its sort order, properties
//! and snapshot summary, the groups of columns whose combinations its statistics count, and the
//! frequent items sketch of each column. A file's line has its rows and bytes, the manifest that
//! lists it, the sizes, null counts and bounds of its columns, and its row groups.
//!
//! [`create_tables`] writes, for each table, the metadata that a table with those statistics has:
//! a snapshot whose manifests list the files with their statistics, and a statistics file whose
//! frequent items sketches count what the real ones count. Each data file is a sparse file of
//! the real file's size that holds only a footer, which lists the real file's row groups. Planning
//! reads all of these as it reads them of the real tables. What it reads of the rows themselves,
//! samples of the columns that filters test by patterns, the rows of small tables that their
//! filters keep, and Bloom filters, it does not find: there are no pages, and the footers list no
//! Bloom filters. Planning goes on without them, as it does when it cannot read them.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;

use datafusion::parquet::arrow::ArrowSchemaConverter;
use datafusion::parquet::basic::{Compression, ZstdLevel};
use datafusion::parquet::file::metadata::{
    ColumnChunkMetaData, FileMetaData, ParquetMetaDataBuilder, ParquetMetaDataWriter,
    RowGroupMetaData,
};
use datafusion::parquet::schema::types::SchemaDescPtr;
use datasketches::frequencies::FrequentItemsSketch;
use lakeserve_function::aggregate::iceberg_frequent_items::{ValueBytes, decode};
use lakeserve_iceberg::datasource::type_converter::iceberg_schema_to_arrow;
use lakeserve_iceberg::operations::statistics_file::{
    BASE_SNAPSHOT_ID, COLUMN_GROUPS, FREQUENT_ITEMS_BLOB, FREQUENT_ITEMS_STRIDE, THETA_SKETCH_BLOB,
    encode_puffin, statistics_file,
};
use lakeserve_iceberg::spec::{
    BlobMetadata, DataContentType, DataFile, DataFileFormat, Datum, FormatVersion, Literal,
    ManifestContentType, ManifestListWriteContext, ManifestListWriter, ManifestMetadata,
    ManifestWriterBuilder, PartitionSpec, Schema, StatisticsFile, Type,
};
use serde::Deserialize;
use serde_json::{Value, json};

use super::tables::{Result, Tables};

/// The snapshot of every table, which added all of its files.
const SNAPSHOT_ID: i64 = 1;

/// The map size of the frequent items sketches that `iceberg_frequent_items` writes.
const FREQUENT_ITEMS_MAP_SIZE: usize = 256;

/// The line of a table in a fixture.
#[derive(Deserialize)]
struct TableLine {
    table: String,
    properties: HashMap<String, String>,
    summary: HashMap<String, String>,
    /// The table's sort order: the field ID, direction and null order of each sort column.
    sort: Vec<(i32, String, String)>,
    columns: Vec<Column>,
    /// Every how many values of a column its frequent items sketch counted one.
    stride: u64,
    /// The groups of columns whose combinations the statistics count, as their property lists
    /// them.
    groups: Option<String>,
    /// The frequent items sketch of each column, by its field ID.
    frequent: BTreeMap<i32, FrequentItems>,
}

/// A column of a table: its field ID, name, Iceberg type, whether it is required, and its
/// distinct values.
type Column = (i32, String, String, bool, Option<u64>);

/// A frequent items sketch: the weight of the values it counted, its error, and the values it
/// counted more often than its error, with their counts. A sketch of nothing but values within its
/// error keeps its heaviest value.
type FrequentItems = (u64, u64, Vec<(Value, u64)>);

/// The line of a data file in a fixture, with the statistics of its columns in the order of its
/// table's columns.
#[derive(Deserialize)]
struct FileLine {
    rows: u64,
    bytes: u64,
    /// The manifest of the table's snapshot that lists the file.
    manifest: usize,
    sizes: Vec<Option<u64>>,
    nulls: Vec<Option<u64>>,
    lower: Vec<Option<Value>>,
    upper: Vec<Option<Value>>,
    /// The rows and compressed bytes of each row group.
    row_groups: Vec<(u64, u64)>,
}

/// Creates in `tables` the tables of `fixture`, each in a directory of its own in `tables.dir`.
pub(super) async fn create_tables(tables: &Tables, fixture: &str) -> Result<()> {
    let mut lines = fixture.lines().peekable();
    while let Some(line) = lines.next() {
        let table: TableLine = serde_json::from_str(line)?;
        let mut files = vec![];
        while let Some(line) = lines.next_if(|line| !line.starts_with("{\"table\"")) {
            files.push(serde_json::from_str::<FileLine>(line)?);
        }
        let location = tables.dir.path().join(&table.table);
        write_table(&location, &table, &files)?;
        tables
            .sql(&format!(
                "CREATE TABLE {} USING iceberg LOCATION '{}'",
                table.table,
                location.display()
            ))
            .await?;
    }
    Ok(())
}

/// Writes at `location` the metadata of `table` and the footers of its `files`.
fn write_table(location: &Path, table: &TableLine, files: &[FileLine]) -> Result<()> {
    fs::create_dir_all(location.join("metadata"))?;
    fs::create_dir_all(location.join("data"))?;
    let url = format!("file://{}", location.canonicalize()?.display());
    let schema: Schema = serde_json::from_value(json!({
        "type": "struct",
        "schema-id": 0,
        "fields": table.columns.iter().map(|(id, name, data_type, required, _)| json!({
            "id": id, "name": name, "type": data_type, "required": required,
        })).collect::<Vec<_>>(),
    }))?;
    let parquet_schema =
        Arc::new(ArrowSchemaConverter::new().convert(&iceberg_schema_to_arrow(&schema)?)?);
    let sort_order_id = i32::from(!table.sort.is_empty());
    let mut manifests = BTreeMap::<usize, Vec<DataFile>>::new();
    for (index, file) in files.iter().enumerate() {
        let path = location.join("data").join(format!("{index:05}.parquet"));
        let split_offsets = write_footer(&path, file, &parquet_schema)?;
        manifests.entry(file.manifest).or_default().push(data_file(
            &schema,
            &table.columns,
            file,
            format!("{url}/data/{index:05}.parquet"),
            split_offsets,
            sort_order_id,
        )?);
    }
    let mut list = ManifestListWriter::new();
    for (index, files) in manifests {
        let metadata = ManifestMetadata::new(
            Arc::new(schema.clone()),
            0,
            PartitionSpec::unpartitioned_spec(),
            FormatVersion::V2,
            ManifestContentType::Data,
        );
        let mut writer = ManifestWriterBuilder::new(Some(SNAPSHOT_ID), None, metadata).build();
        for file in files {
            writer.add(file);
        }
        let bytes = writer.to_avro_bytes_v2()?;
        let path = format!("{url}/metadata/manifest-{index}.avro");
        fs::write(
            location.join(format!("metadata/manifest-{index}.avro")),
            &bytes,
        )?;
        let mut manifest = writer.into_manifest_file(path, 1, SNAPSHOT_ID)?;
        manifest.manifest_length = i64::try_from(bytes.len())?;
        list.append(manifest);
    }
    let bytes = list.to_bytes_with_context(ManifestListWriteContext {
        version: FormatVersion::V2,
        snapshot_id: SNAPSHOT_ID,
        parent_snapshot_id: None,
        sequence_number: 1,
        first_row_id: None,
    })?;
    fs::write(location.join("metadata/snap-1.avro"), bytes)?;

    let blobs = statistics_blobs(&schema, table)?;
    let (puffin, footer_size) = encode_puffin(&blobs)?;
    fs::write(location.join("metadata/stats-1.puffin"), &puffin)?;
    let statistics = statistics_file(
        SNAPSHOT_ID,
        format!("{url}/metadata/stats-1.puffin"),
        puffin.len(),
        footer_size,
        blobs,
    );
    let metadata = table_metadata(&url, &schema, table, &statistics, sort_order_id);
    fs::write(
        location.join("metadata/v1.metadata.json"),
        serde_json::to_vec(&metadata)?,
    )?;
    Ok(())
}

/// The metadata of `table` at `url`: one snapshot, whose manifest list and statistics file are
/// those `write_table` writes, and the sort order `sort_order_id` if the table has one.
fn table_metadata(
    url: &str,
    schema: &Schema,
    table: &TableLine,
    statistics: &StatisticsFile,
    sort_order_id: i32,
) -> Value {
    let sort_fields = table
        .sort
        .iter()
        .map(|(source, direction, nulls)| {
            json!({"source-id": source, "transform": "identity", "direction": direction,
                "null-order": nulls})
        })
        .collect::<Vec<_>>();
    let mut sort_orders = vec![json!({"order-id": 0, "fields": []})];
    if !sort_fields.is_empty() {
        sort_orders.push(json!({"order-id": 1, "fields": sort_fields}));
    }
    json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-4000-8000-000000000001",
        "location": url,
        "last-sequence-number": 1,
        "last-updated-ms": 0,
        "last-column-id": schema.fields().iter().map(|field| field.id).max(),
        "current-schema-id": 0,
        "schemas": [schema],
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "default-spec-id": 0,
        "last-partition-id": 999,
        "properties": table.properties,
        "current-snapshot-id": SNAPSHOT_ID,
        "snapshots": [{
            "snapshot-id": SNAPSHOT_ID,
            "sequence-number": 1,
            "timestamp-ms": 0,
            "manifest-list": format!("{url}/metadata/snap-1.avro"),
            "summary": table.summary,
            "schema-id": 0,
        }],
        "sort-orders": sort_orders,
        "default-sort-order-id": sort_order_id,
        "refs": {"main": {"snapshot-id": SNAPSHOT_ID, "type": "branch"}},
        "statistics": [statistics],
        "snapshot-log": [],
        "metadata-log": [],
    })
}

/// The entry of `file`, at `path`, in its table's manifest: the statistics of each of `columns`.
fn data_file(
    schema: &Schema,
    columns: &[Column],
    file: &FileLine,
    path: String,
    split_offsets: Vec<i64>,
    sort_order_id: i32,
) -> Result<DataFile> {
    let mut data_file = DataFile {
        content: DataContentType::Data,
        file_path: path,
        file_format: DataFileFormat::Parquet,
        partition: vec![],
        record_count: file.rows,
        file_size_in_bytes: file.bytes,
        column_sizes: HashMap::new(),
        value_counts: HashMap::new(),
        null_value_counts: HashMap::new(),
        nan_value_counts: HashMap::new(),
        lower_bounds: HashMap::new(),
        upper_bounds: HashMap::new(),
        block_size_in_bytes: None,
        key_metadata: None,
        split_offsets,
        equality_ids: vec![],
        sort_order_id: Some(sort_order_id),
        first_row_id: None,
        partition_spec_id: 0,
        referenced_data_file: None,
        content_offset: None,
        content_size_in_bytes: None,
        text_index: None,
    };
    for (index, (id, ..)) in columns.iter().enumerate() {
        data_file.value_counts.insert(*id, file.rows);
        if let Some(size) = file.sizes[index] {
            data_file.column_sizes.insert(*id, size);
        }
        if let Some(nulls) = file.nulls[index] {
            data_file.null_value_counts.insert(*id, nulls);
        }
        if let Some(lower) = &file.lower[index] {
            data_file
                .lower_bounds
                .insert(*id, datum(schema, *id, lower)?);
        }
        if let Some(upper) = &file.upper[index] {
            data_file
                .upper_bounds
                .insert(*id, datum(schema, *id, upper)?);
        }
    }
    Ok(data_file)
}

/// The value of field `id` of `schema` whose Iceberg JSON serialization is `value`.
fn datum(schema: &Schema, id: i32, value: &Value) -> Result<Datum> {
    let field = schema.field_by_id(id).ok_or("no such field")?;
    let Type::Primitive(primitive) = field.field_type.as_ref() else {
        return Err(format!("{} is not of a primitive type", field.name).into());
    };
    match Literal::try_from_json(value.clone(), &field.field_type)? {
        Some(Literal::Primitive(literal)) => Ok(Datum::new(primitive.clone(), literal)),
        other => Err(format!("{value} of {} is {other:?}", field.name).into()),
    }
}

/// Writes at `path` a sparse file of `file`'s size, of nothing but a footer that lists its row
/// groups in `schema`, the sizes of their column chunks in proportion to those of the file's
/// columns. Returns where its row groups start.
fn write_footer(path: &Path, file: &FileLine, schema: &SchemaDescPtr) -> Result<Vec<i64>> {
    let file_bytes: u64 = file.row_groups.iter().map(|(_, bytes)| bytes).sum();
    let mut offset = 4_i64;
    let mut row_groups = Vec::with_capacity(file.row_groups.len());
    let mut split_offsets = Vec::with_capacity(file.row_groups.len());
    for (ordinal, &(rows, bytes)) in file.row_groups.iter().enumerate() {
        split_offsets.push(offset);
        let start = offset;
        let mut columns = Vec::with_capacity(schema.num_columns());
        for (index, size) in file.sizes.iter().enumerate() {
            let size = i64::try_from(size.unwrap_or(0) * bytes / file_bytes.max(1))?;
            columns.push(
                ColumnChunkMetaData::builder(schema.column(index))
                    .set_compression(Compression::ZSTD(ZstdLevel::default()))
                    .set_num_values(i64::try_from(rows)?)
                    .set_total_compressed_size(size)
                    .set_total_uncompressed_size(size)
                    .set_data_page_offset(offset)
                    .build()?,
            );
            offset += size;
        }
        row_groups.push(
            RowGroupMetaData::builder(Arc::clone(schema))
                .set_num_rows(i64::try_from(rows)?)
                .set_total_byte_size(offset - start)
                .set_file_offset(start)
                .set_ordinal(i32::try_from(ordinal)?)
                .set_column_metadata(columns)
                .build()?,
        );
    }
    let metadata = ParquetMetaDataBuilder::new(FileMetaData::new(
        2,
        i64::try_from(file.rows)?,
        None,
        None,
        Arc::clone(schema),
        None,
    ))
    .set_row_groups(row_groups)
    .build();
    let mut footer = vec![];
    ParquetMetaDataWriter::new(&mut footer, &metadata).finish()?;
    let footer_start = file
        .bytes
        .checked_sub(u64::try_from(footer.len())?)
        .ok_or("the footer is larger than the file")?;
    let mut data = File::create(path)?;
    data.set_len(file.bytes)?;
    data.write_all(b"PAR1")?;
    data.seek(SeekFrom::Start(footer_start))?;
    data.write_all(&footer)?;
    Ok(split_offsets)
}

/// The blobs of the statistics file of `table`: the theta sketch of each column, empty, whose
/// distinct values the table's metadata tells, and the frequent items sketch of each.
fn statistics_blobs(schema: &Schema, table: &TableLine) -> Result<Vec<(BlobMetadata, Vec<u8>)>> {
    let blob = |r#type: &str, id: i32, properties| BlobMetadata {
        r#type: r#type.to_string(),
        snapshot_id: SNAPSHOT_ID,
        sequence_number: 1,
        fields: vec![id],
        properties,
    };
    let mut blobs = vec![];
    for (id, .., ndv) in &table.columns {
        let Some(ndv) = ndv else { continue };
        let mut properties = HashMap::from([
            ("ndv".to_string(), ndv.to_string()),
            (FREQUENT_ITEMS_STRIDE.to_string(), table.stride.to_string()),
            (BASE_SNAPSHOT_ID.to_string(), SNAPSHOT_ID.to_string()),
        ]);
        if blobs.is_empty()
            && let Some(groups) = &table.groups
        {
            properties.insert(COLUMN_GROUPS.to_string(), groups.clone());
        }
        blobs.push((blob(THETA_SKETCH_BLOB, *id, properties), vec![]));
    }
    for (id, (weight, error, items)) in &table.frequent {
        let mut sketch = FrequentItemsSketch::new(FREQUENT_ITEMS_MAP_SIZE)?;
        for (value, count) in items {
            sketch.update_with_count(ValueBytes(datum(schema, *id, value)?.to_bytes()?), *count);
        }
        let mut bytes = sketch.serialize();
        // A sketch that counted values keeps, at bytes 16 and 24 of its preamble, the weight of
        // all it counted and its error, which purging the values left out of it accumulated.
        if !items.is_empty() {
            bytes[16..24].copy_from_slice(&weight.to_le_bytes());
            bytes[24..32].copy_from_slice(&error.to_le_bytes());
        }
        let decoded = decode(&bytes)?;
        if (decoded.total_weight(), decoded.maximum_error()) != (*weight, *error) {
            return Err(format!("the sketch of field {id} of {} differs", table.table).into());
        }
        let properties = HashMap::from([("stride".to_string(), table.stride.to_string())]);
        blobs.push((blob(FREQUENT_ITEMS_BLOB, *id, properties), bytes));
    }
    Ok(blobs)
}

/// The tables of TPC-DS at scale factor 100.
pub(super) const TPCDS: &str = include_str!("sf100/tpcds.jsonl");

/// The tables of TPC-H at scale factor 100.
pub(super) const TPCH: &str = include_str!("sf100/tpch.jsonl");
