//! An [`Action`] as the SQL that carries it out: one `CALL` of an Iceberg procedure.

use datafusion::arrow::temporal_conversions::{date32_to_datetime, timestamp_us_to_datetime};
use lakeserve_maintenance::{
    Action, Argument, ColumnPredicate, PartitionValue, Predicate, ProcedureCall, TableId,
};

use super::state::{ColumnKind, ColumnKinds, quoted};

const MICROS_PER_DAY: i64 = 86_400_000_000;

/// A string literal.
fn text(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// A partition value as a literal that compares with a column of `kind`, if it has one.
fn value(value: &PartitionValue, kind: ColumnKind) -> Option<String> {
    match (value, kind) {
        (PartitionValue::Boolean(value), ColumnKind::Plain) => Some(value.to_string()),
        (PartitionValue::Int(value), ColumnKind::Plain) => Some(value.to_string()),
        (PartitionValue::String(value), ColumnKind::Plain) => Some(text(value)),
        (PartitionValue::Date(days), ColumnKind::Date) => {
            let day = date32_to_datetime(*days)?;
            Some(format!("DATE '{}'", day.format("%Y-%m-%d")))
        }
        (PartitionValue::Date(days), ColumnKind::Timestamp) => {
            let day = date32_to_datetime(*days)?;
            Some(format!(
                "TIMESTAMP_NTZ '{}'",
                day.format("%Y-%m-%d 00:00:00")
            ))
        }
        (PartitionValue::Date(days), ColumnKind::TimestampTz) => {
            let micros = i64::from(*days).checked_mul(MICROS_PER_DAY)?;
            Some(format!("timestamp_micros({micros})"))
        }
        (PartitionValue::Timestamp(micros), ColumnKind::Timestamp) => {
            let time = timestamp_us_to_datetime(*micros)?;
            Some(format!(
                "TIMESTAMP_NTZ '{}'",
                time.format("%Y-%m-%d %H:%M:%S%.6f")
            ))
        }
        (PartitionValue::Timestamp(micros), ColumnKind::TimestampTz) => {
            Some(format!("timestamp_micros({micros})"))
        }
        _ => None,
    }
}

/// One comparison, if its values can be spelled for its column.
fn term(term: &ColumnPredicate, kinds: &ColumnKinds) -> Option<String> {
    match term {
        ColumnPredicate::IsNull { column } => kinds
            .contains_key(column)
            .then(|| format!("{column} IS NULL")),
        ColumnPredicate::Equals { column, value: is } => {
            let kind = *kinds.get(column)?;
            Some(format!("{column} = {}", value(is, kind)?))
        }
        ColumnPredicate::Range {
            column,
            lower,
            upper,
        } => {
            let kind = *kinds.get(column)?;
            Some(format!(
                "{column} >= {} AND {column} < {}",
                value(lower, kind)?,
                value(upper, kind)?
            ))
        }
    }
}

/// The filter of a rewrite. A comparison that cannot be spelled is left out, which selects
/// more partitions and never fewer. `None` when nothing is left.
fn filter(predicate: &Predicate, kinds: &ColumnKinds) -> Option<String> {
    let terms: Vec<String> = predicate
        .terms
        .iter()
        .filter_map(|comparison| term(comparison, kinds))
        .collect();
    (!terms.is_empty()).then(|| terms.join(" AND "))
}

/// The name of `table` as the `table` argument takes it.
fn table_name(table: &TableId) -> String {
    let mut parts = vec![quoted(&table.catalog)];
    parts.extend(table.namespace.iter().map(|part| quoted(part)));
    parts.push(quoted(&table.table));
    parts.join(".")
}

fn argument(value: &Argument, kinds: &ColumnKinds) -> Option<String> {
    match value {
        Argument::Text(value) => Some(text(value)),
        Argument::Int(value) => Some(value.to_string()),
        Argument::TimestampMillis(millis) => Some(format!("timestamp_millis({millis})")),
        Argument::Map(entries) => {
            let entries: Vec<String> = entries
                .iter()
                .flat_map(|(key, value)| [text(key), text(value)])
                .collect();
            Some(format!("map({})", entries.join(", ")))
        }
        Argument::Predicate(predicate) => filter(predicate, kinds).map(|sql| text(&sql)),
    }
}

/// The statement that runs `call` on `table`, whose partition columns are of `kinds`.
pub(crate) fn call_statement(table: &TableId, call: &ProcedureCall, kinds: &ColumnKinds) -> String {
    let mut arguments = vec![format!("table => {}", text(&table_name(table)))];
    for (name, value) in &call.arguments {
        if let Some(value) = argument(value, kinds) {
            arguments.push(format!("{name} => {value}"));
        }
    }
    format!(
        "CALL {}.system.{}({})",
        quoted(&table.catalog),
        call.procedure,
        arguments.join(", ")
    )
}

/// The statement that carries out `action` on `table`.
pub(crate) fn statement(table: &TableId, action: &Action, kinds: &ColumnKinds) -> String {
    call_statement(table, &action.procedure_call(), kinds)
}

#[cfg(test)]
mod tests {
    use lakeserve_maintenance::{
        DeleteThresholds, ExpireSnapshots, PartitionField, PartitionFilter, PartitionKey,
        RewriteDataFiles, RewriteStrategy, SizeRange, Transform,
    };

    use super::*;

    fn table() -> TableId {
        TableId::new("local", ["default"], "it's")
    }

    fn rewrite(partition: PartitionFilter) -> Action {
        Action::RewriteDataFiles(RewriteDataFiles {
            partition,
            input_size: SizeRange { min: 0, max: 1024 },
            min_input_files: 2,
            target_file_size_bytes: 4096,
            max_group_bytes: 8192,
            strategy: RewriteStrategy::Binpack,
            deletes: None,
        })
    }

    fn field(column: &str, transform: Transform) -> PartitionField {
        PartitionField {
            name: column.to_string(),
            source_column: quoted(column),
            transform,
        }
    }

    #[test]
    fn an_unpartitioned_rewrite_names_its_table_and_options() {
        let action = rewrite(PartitionFilter {
            key: PartitionKey::unpartitioned(),
            fields: vec![],
        });
        assert_eq!(
            statement(&table(), &action, &ColumnKinds::new()),
            "CALL `local`.system.rewrite_data_files(table => '`local`.`default`.`it\\'s`', \
             strategy => 'binpack', options => map('target-file-size-bytes', '4096', \
             'min-input-files', '2', 'max-file-group-size-bytes', '8192', \
             'min-file-size-bytes', '1024', 'lakeserve.input-max-file-size-bytes', '1024'))"
        );
    }

    #[test]
    fn a_partition_is_a_filter_over_its_columns() {
        let kinds = ColumnKinds::from([
            (quoted("ts"), ColumnKind::TimestampTz),
            (quoted("day"), ColumnKind::Date),
            (quoted("at"), ColumnKind::Timestamp),
            (quoted("who"), ColumnKind::Plain),
        ]);
        let action = rewrite(PartitionFilter {
            key: PartitionKey {
                spec_id: 0,
                values: vec![
                    PartitionValue::Date(20_000),
                    PartitionValue::Date(20_000),
                    PartitionValue::Int(480_000),
                    PartitionValue::String("o'brien".to_string()),
                    PartitionValue::Int(3),
                ],
            },
            fields: vec![
                field("ts", Transform::Day),
                field("day", Transform::Identity),
                field("at", Transform::Hour),
                field("who", Transform::Identity),
                field("who", Transform::Bucket(8)),
            ],
        });
        let sql = statement(&table(), &action, &kinds);
        let expected = "where => '`ts` >= timestamp_micros(1728000000000000) AND \
            `ts` < timestamp_micros(1728086400000000) AND `day` = DATE \\'2024-10-04\\' AND \
            `at` >= TIMESTAMP_NTZ \\'2024-10-04 00:00:00.000000\\' AND \
            `at` < TIMESTAMP_NTZ \\'2024-10-04 01:00:00.000000\\' AND \
            `who` = \\'o\\\\\\'brien\\'')";
        assert!(sql.ends_with(expected), "{sql}");
    }

    #[test]
    fn a_value_that_cannot_be_spelled_widens_the_filter() {
        let kinds = ColumnKinds::from([(quoted("who"), ColumnKind::Plain)]);
        let action = rewrite(PartitionFilter {
            key: PartitionKey {
                spec_id: 0,
                values: vec![
                    PartitionValue::Other {
                        type_name: "who".to_string(),
                        text: "?".to_string(),
                    },
                    PartitionValue::Null,
                ],
            },
            fields: vec![
                field("who", Transform::Identity),
                field("unknown", Transform::Identity),
            ],
        });
        let sql = statement(&table(), &action, &kinds);
        assert!(!sql.contains("where"), "{sql}");
    }

    #[test]
    fn expiry_and_deletes_are_spelled() {
        let action = Action::ExpireSnapshots(ExpireSnapshots {
            older_than_ms: 1_700_000_000_123,
            retain_last: 1,
        });
        assert_eq!(
            statement(&table(), &action, &ColumnKinds::new()),
            "CALL `local`.system.expire_snapshots(table => '`local`.`default`.`it\\'s`', \
             older_than => timestamp_millis(1700000000123), retain_last => 1)"
        );
        assert_eq!(
            statement(&table(), &Action::RewriteManifests, &ColumnKinds::new()),
            "CALL `local`.system.rewrite_manifests(table => '`local`.`default`.`it\\'s`')"
        );
        let Action::RewriteDataFiles(mut deletes) = rewrite(PartitionFilter {
            key: PartitionKey::unpartitioned(),
            fields: vec![],
        }) else {
            return;
        };
        deletes.deletes = Some(DeleteThresholds {
            ratio_percent: 30,
            delete_files: 8,
        });
        let sql = statement(
            &table(),
            &Action::RewriteDataFiles(deletes),
            &ColumnKinds::new(),
        );
        assert!(sql.contains("'delete-ratio-threshold', '0.30'"), "{sql}");
    }
}
