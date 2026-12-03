//! Scans of tables whose files are bucketed by some of their columns, read one bucket per file
//! group so that joins and aggregations on the columns need no shuffle.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{KeyGroupedPartitioning, Partitioning, PhysicalExpr};

/// The buckets of a data file, for each column that the file's partitioning buckets: planning
/// attaches them so that a scan can be read one bucket per file group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileBuckets(pub Vec<FileBucket>);

/// The bucket of a data file's rows by one column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileBucket {
    /// The bucketed top-level column of the table.
    pub column: String,
    /// The function that buckets the column's values, apart from the bucket count, such as
    /// `iceberg.bucket(long)`: equal values of two columns of the same function fall in
    /// equal buckets of equal counts.
    pub function: String,
    /// The number of buckets.
    pub count: u32,
    /// The bucket of the file's rows, or `None` if their values of the column are NULL.
    pub bucket: Option<u32>,
}

/// How every file of a scan buckets one of its columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanBucketing {
    pub column: String,
    pub function: String,
    /// The greatest common divisor of the files' bucket counts. When a count m divides a count
    /// n, bucket b of n buckets holds values of bucket b mod m of m buckets, so the scan can be
    /// read in any number of groups that divides this one.
    pub count: u32,
}

impl ScanBucketing {
    /// The scheme of key groups of [`Self::function`] into `count` buckets.
    pub fn scheme(&self, count: u32) -> Arc<str> {
        Arc::from(format!("{}[{count}]", self.function))
    }
}

/// The bucketings of the columns that every file of `scan` buckets alike, in column order;
/// none for a scan without files.
pub fn scan_bucketings(scan: &FileScanConfig) -> Vec<ScanBucketing> {
    let mut files = scan.file_groups.iter().flat_map(FileGroup::iter);
    let Some(first) = files.next() else {
        return vec![];
    };
    let Some(FileBuckets(buckets)) = first.extensions.get::<FileBuckets>() else {
        return vec![];
    };
    let mut bucketings: BTreeMap<&str, ScanBucketing> = buckets
        .iter()
        .map(|bucket| {
            (
                bucket.column.as_str(),
                ScanBucketing {
                    column: bucket.column.clone(),
                    function: bucket.function.clone(),
                    count: bucket.count,
                },
            )
        })
        .collect();
    for file in files {
        let buckets = file
            .extensions
            .get::<FileBuckets>()
            .map(|buckets| buckets.0.as_slice())
            .unwrap_or_default();
        bucketings.retain(|column, bucketing| {
            match buckets.iter().find(|bucket| bucket.column == *column) {
                Some(bucket) if bucket.function == bucketing.function => {
                    bucketing.count = gcd(bucketing.count, bucket.count);
                    true
                }
                _ => false,
            }
        });
    }
    bucketings
        .into_values()
        .filter(|bucketing| bucketing.count > 0)
        .collect()
}

/// `scan` reading its files in `count` file groups by their buckets of `bucketing`'s column,
/// group `i` holding the files of the buckets congruent to `i` modulo `count` and group 0
/// also the files of NULLs, and declaring that grouping; `None` if `count` does not divide
/// the bucketing's count, or if the scan reads its files in an order or under a limit.
pub fn group_by_bucket(
    scan: &FileScanConfig,
    bucketing: &ScanBucketing,
    count: u32,
) -> Option<FileScanConfig> {
    if count == 0
        || !bucketing.count.is_multiple_of(count)
        || scan.preserve_order
        || scan.limit.is_some()
        || !scan.output_ordering.is_empty()
    {
        return None;
    }
    let schema = scan.file_source.table_schema().table_schema();
    let index = schema.index_of(&bucketing.column).ok()?;
    let mut groups: Vec<Vec<PartitionedFile>> = vec![vec![]; count as usize];
    for file in scan.file_groups.iter().flat_map(FileGroup::iter) {
        let bucket = file
            .extensions
            .get::<FileBuckets>()?
            .0
            .iter()
            .find(|bucket| {
                bucket.column == bucketing.column
                    && bucket.function == bucketing.function
                    && bucket.count % count == 0
            })?;
        let group = bucket.bucket.map_or(0, |bucket| bucket % count);
        groups[group as usize].push(file.clone());
    }
    for group in &mut groups {
        group.sort_by(|a, b| {
            (
                a.object_meta.location.as_ref(),
                a.range.as_ref().map(|r| r.start),
            )
                .cmp(&(
                    b.object_meta.location.as_ref(),
                    b.range.as_ref().map(|r| r.start),
                ))
        });
    }
    let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new(&bucketing.column, index));
    let partitioning =
        KeyGroupedPartitioning::try_new(vec![key], vec![bucketing.scheme(count)], count as usize)
            .ok()?;
    Some(
        FileScanConfigBuilder::from(scan.clone())
            .with_file_groups(groups.into_iter().map(FileGroup::new).collect())
            .with_output_partitioning(Some(Partitioning::KeyGrouped(partitioning)))
            .build(),
    )
}

/// The greatest common divisor of `a` and `b`.
pub fn gcd(mut a: u32, mut b: u32) -> u32 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::physical_plan::ParquetSource;
    use datafusion::execution::object_store::ObjectStoreUrl;

    use super::*;

    const LONG: &str = "iceberg.bucket(long)";

    /// A file whose rows the `id` column buckets into bucket `bucket` of `count`.
    fn file(path: &str, buckets: &[(&str, &str, u32, Option<u32>)]) -> PartitionedFile {
        let mut file = PartitionedFile::new(path, 100);
        file.extensions.insert(FileBuckets(
            buckets
                .iter()
                .map(|(column, function, count, bucket)| FileBucket {
                    column: column.to_string(),
                    function: function.to_string(),
                    count: *count,
                    bucket: *bucket,
                })
                .collect(),
        ));
        file
    }

    fn scan(groups: Vec<Vec<PartitionedFile>>) -> FileScanConfig {
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("id", DataType::Int64, true),
        ]));
        FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema)),
        )
        .with_file_groups(groups.into_iter().map(FileGroup::new).collect())
        .build()
    }

    fn paths(scan: &FileScanConfig) -> Vec<Vec<String>> {
        scan.file_groups
            .iter()
            .map(|group| {
                group
                    .iter()
                    .map(|file| file.object_meta.location.to_string())
                    .collect()
            })
            .collect()
    }

    #[test]
    fn scans_are_bucketed_by_the_columns_every_file_buckets_alike_in_the_gcd_of_counts() {
        let scan = scan(vec![
            vec![
                file(
                    "a",
                    &[
                        ("id", LONG, 16, Some(3)),
                        ("name", "iceberg.bucket(string)", 4, Some(1)),
                    ],
                ),
                file(
                    "b",
                    &[
                        ("id", LONG, 8, None),
                        ("name", "iceberg.bucket(string)", 4, Some(2)),
                    ],
                ),
            ],
            // A file of a spec that buckets `name` otherwise.
            vec![file(
                "c",
                &[("id", LONG, 12, Some(0)), ("name", "other", 4, Some(2))],
            )],
        ]);
        assert_eq!(
            scan_bucketings(&scan),
            [ScanBucketing {
                column: "id".to_string(),
                function: LONG.to_string(),
                count: 4,
            }]
        );
        // A file of a spec without the bucket, such as one written before it was added.
        let unbucketed = PartitionedFile::new("d", 100);
        let mut groups = vec![
            vec![file("a", &[("id", LONG, 16, Some(3))])],
            vec![unbucketed],
        ];
        assert!(scan_bucketings(&self::scan(groups.clone())).is_empty());
        groups.reverse();
        assert!(scan_bucketings(&self::scan(groups)).is_empty());
        assert!(scan_bucketings(&self::scan(vec![])).is_empty());
    }

    #[test]
    fn files_are_grouped_by_their_buckets_modulo_the_count() {
        let scan = scan(vec![
            vec![
                file("b9", &[("id", LONG, 16, Some(9))]),
                file("b1", &[("id", LONG, 8, Some(1))]),
                file("null", &[("id", LONG, 16, None)]),
            ],
            vec![
                file("b6", &[("id", LONG, 16, Some(6))]),
                file("b5", &[("id", LONG, 8, Some(5))]),
            ],
        ]);
        let bucketing = &scan_bucketings(&scan)[0];
        assert_eq!(bucketing.count, 8);
        let grouped = group_by_bucket(&scan, bucketing, 4).unwrap();
        // NULLs go with bucket 0; empty groups stay, so that group `i` is bucket `i`.
        assert_eq!(
            paths(&grouped),
            [vec!["null"], vec!["b1", "b5", "b9"], vec!["b6"], vec![]]
        );
        let Some(Partitioning::KeyGrouped(partitioning)) = &grouped.output_partitioning else {
            panic!("the grouped scan declares its groups");
        };
        assert_eq!(partitioning.partition_count(), 4);
        assert_eq!(
            partitioning.schemes(),
            [Arc::from("iceberg.bucket(long)[4]")]
        );
        let key = partitioning.exprs()[0].downcast_ref::<Column>().unwrap();
        assert_eq!((key.name(), key.index()), ("id", 1));
        assert_eq!(
            paths(&group_by_bucket(&scan, bucketing, 8).unwrap()).len(),
            8
        );
        // Counts that do not divide every file's count.
        assert!(group_by_bucket(&scan, bucketing, 3).is_none());
        assert!(group_by_bucket(&scan, bucketing, 16).is_none());
        assert!(group_by_bucket(&scan, bucketing, 0).is_none());
    }

    #[test]
    fn scans_under_a_limit_or_in_an_order_are_not_grouped() {
        let files = vec![vec![file("b1", &[("id", LONG, 4, Some(1))])]];
        let bucketing = &scan_bucketings(&scan(files.clone()))[0];
        let limited = FileScanConfigBuilder::from(scan(files.clone()))
            .with_limit(Some(1))
            .build();
        assert!(group_by_bucket(&limited, bucketing, 4).is_none());
        let mut ordered = scan(files);
        ordered.preserve_order = true;
        assert!(group_by_bucket(&ordered, bucketing, 4).is_none());
    }

    #[test]
    fn gcd_of_counts() {
        assert_eq!(gcd(16, 12), 4);
        assert_eq!(gcd(7, 0), 7);
        assert_eq!(gcd(5, 3), 1);
    }
}
