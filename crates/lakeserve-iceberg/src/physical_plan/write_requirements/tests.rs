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

use super::*;
use crate::spec::{PartitionSpec, SortField};

const ID: i32 = 1;
const TS: i32 = 2;

fn field(source_id: i32, transform: Transform) -> WriteKey {
    WriteKey::Field {
        source_id,
        transform,
    }
}

fn asc(key: WriteKey) -> WriteSortKey {
    WriteSortKey::ascending(key)
}

fn by_day() -> PartitionSpec {
    PartitionSpec::builder()
        .add_field(TS, "ts_day", Transform::Day)
        .build()
}

fn sorted_by_id() -> SortOrder {
    SortOrder {
        order_id: 1,
        fields: vec![SortField {
            source_id: ID,
            source_ids: vec![],
            transform: Transform::Identity,
            direction: SortDirection::Descending,
            null_order: NullOrder::Last,
        }],
    }
}

fn id_desc() -> WriteSortKey {
    WriteSortKey {
        key: field(ID, Transform::Identity),
        descending: true,
        nulls_first: false,
    }
}

fn position_deletes() -> Vec<WriteSortKey> {
    [
        WriteKey::SpecId,
        WriteKey::Partition,
        WriteKey::File,
        WriteKey::Position,
    ]
    .into_iter()
    .map(asc)
    .collect()
}

struct Table {
    spec: PartitionSpec,
    sort_order: SortOrder,
    properties: HashMap<String, String>,
    deletion_vectors: bool,
}

impl Table {
    fn new(spec: PartitionSpec, sort_order: SortOrder) -> Self {
        Self {
            spec,
            sort_order,
            properties: HashMap::new(),
            deletion_vectors: false,
        }
    }

    fn with(mut self, key: &str, value: &str) -> Self {
        self.properties.insert(key.to_string(), value.to_string());
        self
    }

    fn layout(&self) -> WriteLayout<'_> {
        WriteLayout {
            spec: &self.spec,
            sort_order: &self.sort_order,
            properties: &self.properties,
            distribution_mode: None,
            fanout_enabled: None,
            deletion_vectors: self.deletion_vectors,
        }
    }

    fn mode(&self, command: WriteCommand) -> DistributionMode {
        self.layout().distribution_mode(command).unwrap()
    }

    fn planned(&self, command: WriteCommand) -> WriteRequirements {
        let layout = self.layout();
        layout
            .requirements(command, layout.distribution_mode(command).unwrap())
            .unwrap()
    }
}

fn unpartitioned() -> Table {
    Table::new(
        PartitionSpec::unpartitioned_spec(),
        SortOrder::unsorted_order(),
    )
}

const DELETE: WriteCommand = WriteCommand::CopyOnWrite(RowLevelCommand::Delete);
const UPDATE: WriteCommand = WriteCommand::CopyOnWrite(RowLevelCommand::Update);
const MERGE: WriteCommand = WriteCommand::CopyOnWrite(RowLevelCommand::Merge);
const MOR_DELETE: WriteCommand = WriteCommand::PositionDelta(RowLevelCommand::Delete);
const MOR_UPDATE: WriteCommand = WriteCommand::PositionDelta(RowLevelCommand::Update);
const MOR_MERGE: WriteCommand = WriteCommand::PositionDelta(RowLevelCommand::Merge);

/// `SparkWriteConf.distributionMode` and its `defaultWriteDistributionMode`.
#[test]
fn insert_mode_defaults_to_the_table_layout() {
    use DistributionMode::*;
    assert_eq!(unpartitioned().mode(WriteCommand::Insert), None);
    let partitioned = Table::new(by_day(), SortOrder::unsorted_order());
    assert_eq!(partitioned.mode(WriteCommand::Insert), Hash);
    let sorted = Table::new(PartitionSpec::unpartitioned_spec(), sorted_by_id());
    assert_eq!(sorted.mode(WriteCommand::Insert), Range);
    assert_eq!(
        Table::new(by_day(), sorted_by_id()).mode(WriteCommand::Insert),
        Range
    );
}

/// `SparkWriteConf.adjustWriteDistributionMode`.
#[test]
fn configured_insert_mode_is_adjusted_to_the_layout() {
    use DistributionMode::*;
    let table = unpartitioned().with(WRITE_DISTRIBUTION_MODE, "hash");
    assert_eq!(table.mode(WriteCommand::Insert), None);
    let table = unpartitioned().with(WRITE_DISTRIBUTION_MODE, "range");
    assert_eq!(table.mode(WriteCommand::Insert), None);
    let table =
        Table::new(by_day(), SortOrder::unsorted_order()).with(WRITE_DISTRIBUTION_MODE, "none");
    assert_eq!(table.mode(WriteCommand::Insert), None);
    let table = Table::new(by_day(), sorted_by_id()).with(WRITE_DISTRIBUTION_MODE, "HASH");
    assert_eq!(table.mode(WriteCommand::Insert), Hash);
    let mut layout = table.layout();
    layout.distribution_mode = Some("range");
    assert_eq!(
        layout.distribution_mode(WriteCommand::Insert).unwrap(),
        Range
    );
    let table = unpartitioned().with(WRITE_DISTRIBUTION_MODE, "spread");
    assert!(
        table
            .layout()
            .distribution_mode(WriteCommand::Insert)
            .is_err()
    );
}

/// `deleteDistributionMode`, `updateDistributionMode` and the merge modes: row-level
/// commands default to hash and ignore `write.distribution-mode`, except copy-on-write MERGE
/// into an unpartitioned table.
#[test]
fn row_level_modes_default_to_hash() {
    use DistributionMode::*;
    let table = unpartitioned().with(WRITE_DISTRIBUTION_MODE, "range");
    for command in [DELETE, UPDATE, MOR_DELETE, MOR_UPDATE, MOR_MERGE] {
        assert_eq!(table.mode(command), Hash, "{command:?}");
    }
    assert_eq!(table.mode(MERGE), None);
    let sorted = Table::new(PartitionSpec::unpartitioned_spec(), sorted_by_id());
    assert_eq!(sorted.mode(MERGE), Range);
    let partitioned = Table::new(by_day(), sorted_by_id()).with(WRITE_DISTRIBUTION_MODE, "none");
    assert_eq!(partitioned.mode(MERGE), Hash);
    let table = unpartitioned()
        .with(DELETE_DISTRIBUTION_MODE, "none")
        .with(UPDATE_DISTRIBUTION_MODE, "range")
        .with(MERGE_DISTRIBUTION_MODE, "hash");
    assert_eq!(table.mode(DELETE), None);
    assert_eq!(table.mode(MOR_DELETE), None);
    assert_eq!(table.mode(UPDATE), Range);
    assert_eq!(table.mode(MOR_MERGE), Hash);
    // Only copy-on-write MERGE adjusts the configured mode to the layout.
    assert_eq!(table.mode(MERGE), None);
}

/// `SparkWriteUtil.writeRequirements` with fanout enabled by default.
#[test]
fn insert_requirements() {
    assert_eq!(
        unpartitioned().planned(WriteCommand::Insert),
        WriteRequirements::default()
    );
    let partitioned = Table::new(by_day(), SortOrder::unsorted_order());
    assert_eq!(
        partitioned.planned(WriteCommand::Insert),
        WriteRequirements {
            distribution: WriteDistribution::Clustered(vec![field(TS, Transform::Day)]),
            ordering: vec![],
            fanout: true,
        }
    );
    let sorted = Table::new(by_day(), sorted_by_id());
    let ordering = vec![asc(field(TS, Transform::Day)), id_desc()];
    assert_eq!(
        sorted.planned(WriteCommand::Insert),
        WriteRequirements {
            distribution: WriteDistribution::Ordered(ordering.clone()),
            ordering,
            fanout: false,
        }
    );
}

/// Without fanout, `writeOrdering` sorts partitioned tables by their transforms, and the
/// writer is clustered.
#[test]
fn disabled_fanout_orders_by_partition() {
    let table = Table::new(by_day(), SortOrder::unsorted_order()).with(FANOUT_ENABLED, "false");
    let planned = table.planned(WriteCommand::Insert);
    assert_eq!(planned.ordering, vec![asc(field(TS, Transform::Day))]);
    assert!(!planned.fanout);
    let mut layout = table.layout();
    layout.fanout_enabled = Some(true);
    let planned = layout
        .requirements(WriteCommand::Insert, DistributionMode::Hash)
        .unwrap();
    assert!(planned.ordering.is_empty());
    assert!(planned.fanout);
}

/// `SortOrderUtil.buildSortOrder`: partition transforms the sort order already clusters by
/// are not repeated, and a finer transform of the same column covers a coarser one.
#[test]
fn ordering_prefixes_unclustered_partition_transforms() {
    let spec = PartitionSpec::builder()
        .add_field(TS, "ts_day", Transform::Day)
        .add_field(ID, "id_bucket", Transform::Bucket(8))
        .build();
    let sort_order = |transform| SortOrder {
        order_id: 1,
        fields: vec![SortField {
            source_id: TS,
            source_ids: vec![],
            transform,
            direction: SortDirection::Ascending,
            null_order: NullOrder::First,
        }],
    };
    let table = Table::new(spec.clone(), sort_order(Transform::Hour));
    assert_eq!(
        table.layout().ordering(),
        vec![
            asc(field(ID, Transform::Bucket(8))),
            asc(field(TS, Transform::Hour))
        ]
    );
    let table = Table::new(spec, sort_order(Transform::Day));
    assert_eq!(
        table.layout().ordering(),
        vec![
            asc(field(ID, Transform::Bucket(8))),
            asc(field(TS, Transform::Day))
        ]
    );
    let spec = PartitionSpec::builder()
        .add_field(TS, "ts_day", Transform::Day)
        .add_field(TS, "ts_hour", Transform::Hour)
        .build();
    let table = Table::new(spec, SortOrder::unsorted_order());
    assert_eq!(
        table.layout().ordering(),
        vec![asc(field(TS, Transform::Hour))]
    );
}

/// `SparkWriteUtil.copyOnWriteDeleteUpdateDistribution`.
#[test]
fn copy_on_write_delete_and_update_requirements() {
    for command in [DELETE, UPDATE] {
        let planned = unpartitioned().planned(command);
        assert_eq!(
            planned.distribution,
            WriteDistribution::Clustered(vec![WriteKey::File])
        );
        let table = unpartitioned().with(DELETE_DISTRIBUTION_MODE, "range");
        let layout = table.layout();
        assert_eq!(
            layout
                .requirements(command, DistributionMode::Range)
                .unwrap()
                .distribution,
            WriteDistribution::Ordered(vec![asc(WriteKey::File), asc(WriteKey::Position)])
        );
        let partitioned = Table::new(by_day(), sorted_by_id());
        let planned = partitioned.planned(command);
        assert_eq!(
            planned.distribution,
            WriteDistribution::Clustered(vec![field(TS, Transform::Day)])
        );
        assert_eq!(
            planned.ordering,
            vec![asc(field(TS, Transform::Day)), id_desc()]
        );
        assert!(!planned.fanout);
    }
}

/// `SparkWriteUtil.positionDeltaRequirements`.
#[test]
fn position_delta_requirements() {
    let file_partition = vec![WriteKey::SpecId, WriteKey::Partition, WriteKey::File];
    assert_eq!(
        unpartitioned().planned(MOR_DELETE),
        WriteRequirements {
            distribution: WriteDistribution::Clustered(file_partition.clone()),
            ordering: vec![],
            fanout: true,
        }
    );
    let partitioned = Table::new(by_day(), SortOrder::unsorted_order());
    assert_eq!(
        partitioned.planned(MOR_DELETE).distribution,
        WriteDistribution::Clustered(vec![WriteKey::SpecId, WriteKey::Partition])
    );
    assert_eq!(
        partitioned.planned(MOR_UPDATE),
        WriteRequirements {
            distribution: WriteDistribution::Clustered(vec![
                WriteKey::SpecId,
                WriteKey::Partition,
                field(TS, Transform::Day)
            ]),
            ordering: vec![],
            fanout: true,
        }
    );
    let sorted = Table::new(PartitionSpec::unpartitioned_spec(), sorted_by_id());
    let planned = sorted.planned(MOR_MERGE);
    assert_eq!(
        planned.distribution,
        WriteDistribution::Clustered([file_partition, vec![]].concat())
    );
    assert_eq!(
        planned.ordering,
        [position_deletes(), vec![id_desc()]].concat()
    );
    let table = unpartitioned().with(FANOUT_ENABLED, "false");
    assert_eq!(table.planned(MOR_DELETE).ordering, position_deletes());
}

/// One data file's deletes stay with one writer: a range is clustered on its keys, and
/// deletion vectors keep the clustering when no distribution is configured.
#[test]
fn position_deltas_keep_files_whole() {
    let partitioned = Table::new(by_day(), SortOrder::unsorted_order());
    let layout = partitioned.layout();
    let clustered = layout
        .requirements(MOR_UPDATE, DistributionMode::Hash)
        .unwrap();
    let ranged = layout
        .requirements(MOR_UPDATE, DistributionMode::Range)
        .unwrap();
    assert_eq!(ranged, clustered);
    assert_eq!(
        layout
            .requirements(MOR_UPDATE, DistributionMode::None)
            .unwrap()
            .distribution,
        WriteDistribution::Unspecified
    );
    let mut table = Table::new(by_day(), SortOrder::unsorted_order());
    table.deletion_vectors = true;
    let layout = table.layout();
    assert_eq!(
        layout
            .requirements(MOR_UPDATE, DistributionMode::None)
            .unwrap(),
        clustered
    );
}

#[test]
fn transforms_satisfy_the_order_of_coarser_ones() {
    use Transform::*;
    assert!(Identity.satisfies_order_of(&Day));
    assert!(!Identity.satisfies_order_of(&Bucket(4)));
    assert!(Hour.satisfies_order_of(&Day));
    assert!(Day.satisfies_order_of(&Year));
    assert!(!Month.satisfies_order_of(&Day));
    assert!(Truncate(10).satisfies_order_of(&Truncate(4)));
    assert!(!Truncate(4).satisfies_order_of(&Truncate(10)));
    assert!(Bucket(4).satisfies_order_of(&Bucket(4)));
    assert!(!Bucket(4).satisfies_order_of(&Bucket(8)));
}

fn schema() -> crate::spec::Schema {
    use crate::spec::{NestedField, PrimitiveType, Type};
    let field = |id, name, ty| Arc::new(NestedField::optional(id, name, Type::Primitive(ty)));
    crate::spec::Schema::builder()
        .with_fields(vec![
            field(ID, "id", PrimitiveType::Long),
            field(TS, "ts", PrimitiveType::Timestamp),
        ])
        .build()
        .unwrap()
}

fn file_order(table: &Table, command: WriteCommand) -> DataFileOrder {
    let planned = table.planned(command);
    DataFileOrder::of(&planned.ordering, &table.spec, &table.sort_order, &schema())
}

#[test]
fn data_files_declare_the_order_their_rows_are_written_in() {
    let sorted = DataFileOrder {
        sort_order_id: Some(1),
        sorted_by: vec![("id".to_string(), true, false)],
    };
    // An insert sorts each file's rows by the table's order, after the partition transforms,
    // which hold one value in each file.
    for table in [
        Table::new(PartitionSpec::unpartitioned_spec(), sorted_by_id()),
        Table::new(by_day(), sorted_by_id()),
    ] {
        assert_eq!(file_order(&table, WriteCommand::Insert), sorted);
        assert_eq!(
            file_order(&table, WriteCommand::CopyOnWrite(RowLevelCommand::Update)),
            sorted
        );
    }
    // A merge-on-read update writes new rows in the order of the rows they replace.
    let table = Table::new(by_day(), sorted_by_id());
    assert_eq!(
        file_order(&table, WriteCommand::PositionDelta(RowLevelCommand::Update)),
        DataFileOrder::default()
    );
    // A table without an order writes files of the unsorted order, which declare none.
    assert_eq!(
        file_order(&unpartitioned(), WriteCommand::Insert),
        DataFileOrder {
            sort_order_id: Some(0),
            sorted_by: vec![],
        }
    );
    // An order by a transform sorts by no column.
    let by_day_of_ts = SortOrder {
        order_id: 2,
        fields: vec![SortField {
            source_id: TS,
            source_ids: vec![],
            transform: Transform::Day,
            direction: SortDirection::Ascending,
            null_order: NullOrder::First,
        }],
    };
    let table = Table::new(PartitionSpec::unpartitioned_spec(), by_day_of_ts);
    assert_eq!(
        file_order(&table, WriteCommand::Insert),
        DataFileOrder {
            sort_order_id: Some(2),
            sorted_by: vec![],
        }
    );
}
