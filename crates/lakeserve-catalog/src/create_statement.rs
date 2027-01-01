//! `SHOW CREATE TABLE`: the statement that creates a table or a view as it is now.

use std::fmt::Write;

use lakeserve_common_datafusion::catalog::{
    CatalogPartitionField, PartitionTransform, TableColumnStatus, TableKind, TableStatus,
};
use lakeserve_common_datafusion::type_name::{spark_sql_type, string_literal};

use crate::error::{CatalogError, CatalogResult};
use crate::utils::{quote_name_if_needed, quote_names_if_needed};

/// Properties that say what a table holds now rather than how it was created.
const STATE_PROPERTIES: [&str; 8] = [
    "current-snapshot-id",
    "format",
    "sort-order",
    "identifier-fields",
    "metadata-location",
    "metadata_location",
    "previous_metadata_location",
    "table_type",
];

/// The statement that creates a table or a view with `properties_of_table`, in the layout of Spark's.
pub fn create_statement<'a>(
    status: &TableStatus,
    properties_of_table: impl IntoIterator<Item = (&'a String, &'a String)>,
) -> CatalogResult<String> {
    let mut name = status.database.clone();
    name.extend(std::iter::once(status.name.clone()));
    let (mut options, mut properties) = (vec![], vec![]);
    for (key, value) in properties_of_table {
        if STATE_PROPERTIES.iter().any(|x| key.eq_ignore_ascii_case(x)) {
            continue;
        }
        let setting = |key| format!("  {} = {}", string_literal(key), string_literal(value));
        match key.strip_prefix("option.") {
            Some(key) => options.push(setting(key)),
            None => properties.push(setting(key)),
        }
    }
    options.sort();
    properties.sort();
    let mut output = String::new();
    match &status.kind {
        TableKind::Table {
            columns,
            comment,
            location,
            format,
            partition_by,
            sort_by,
            bucket_by,
            ..
        } => {
            name.splice(0..0, status.catalog.clone());
            let columns = columns.iter().map(table_column).collect::<Vec<_>>();
            line(
                &mut output,
                format_args!("CREATE TABLE {} (", quote_names_if_needed(&name)),
            );
            line(&mut output, format_args!("{})", columns.join(",\n")));
            line(&mut output, format_args!("USING {format}"));
            if !options.is_empty() {
                line(
                    &mut output,
                    format_args!("OPTIONS (\n{})", options.join(",\n")),
                );
            }
            if !partition_by.is_empty() {
                let fields = partition_by.iter().map(partition_field).collect::<Vec<_>>();
                line(
                    &mut output,
                    format_args!("PARTITIONED BY ({})", fields.join(", ")),
                );
            }
            if let Some(bucket_by) = bucket_by {
                let columns = names(&bucket_by.columns);
                let mut sorted = String::new();
                if !sort_by.is_empty() {
                    let columns = sort_by.iter().map(|sort| {
                        let direction = if sort.ascending { "" } else { " DESC" };
                        format!("{}{direction}", quote_name_if_needed(&sort.column))
                    });
                    sorted = format!(" SORTED BY ({})", columns.collect::<Vec<_>>().join(", "));
                }
                line(
                    &mut output,
                    format_args!(
                        "CLUSTERED BY ({columns}){sorted} INTO {} BUCKETS",
                        bucket_by.num_buckets
                    ),
                );
            }
            if let Some(location) = location {
                line(
                    &mut output,
                    format_args!("LOCATION {}", string_literal(location)),
                );
            }
            comment_and_properties(&mut output, comment.as_deref(), &properties);
        }
        TableKind::View {
            definition,
            columns,
            comment,
            origin,
            ..
        } => {
            let columns: Vec<_> = columns
                .iter()
                .map(|column| {
                    let name = quote_name_if_needed(&column.name);
                    format!("  {name}{}", column_comment(column))
                })
                .collect();
            line(
                &mut output,
                format_args!("CREATE VIEW {} (", quote_names_if_needed(&name)),
            );
            line(&mut output, format_args!("{})", columns.join(",\n")));
            comment_and_properties(&mut output, comment.as_deref(), &properties);
            let mode = origin.schema_mode.name();
            line(&mut output, format_args!("WITH SCHEMA {mode}"));
            line(&mut output, format_args!("AS {}", definition.trim_end()));
        }
        TableKind::TemporaryView { .. } | TableKind::GlobalTemporaryView { .. } => {
            return Err(CatalogError::InvalidArgument(format!(
                "[EXPECT_PERMANENT_VIEW_NOT_TEMP] 'SHOW CREATE TABLE' expects a permanent view but {} is a temp view.",
                quote_names_if_needed(&name)
            )));
        }
    }
    Ok(output)
}

fn line(output: &mut String, text: std::fmt::Arguments) {
    // Writing to a string does not fail.
    let _ = writeln!(output, "{text}");
}

fn comment_and_properties(output: &mut String, comment: Option<&str>, properties: &[String]) {
    if let Some(comment) = comment {
        line(output, format_args!("COMMENT {}", string_literal(comment)));
    }
    if !properties.is_empty() {
        line(
            output,
            format_args!("TBLPROPERTIES (\n{})", properties.join(",\n")),
        );
    }
}

fn table_column(column: &TableColumnStatus) -> String {
    let mut output = format!(
        "  {} {}",
        quote_name_if_needed(&column.name),
        spark_sql_type(&column.field())
    );
    if !column.nullable {
        output.push_str(" NOT NULL");
    }
    if let Some(default) = &column.default {
        let _ = write!(output, " DEFAULT {default}");
    }
    if let Some(expression) = &column.generated_always_as {
        let _ = write!(output, " GENERATED ALWAYS AS ({expression})");
    }
    if let Some(identity) = &column.identity {
        let when = if identity.allow_explicit_insert {
            "BY DEFAULT"
        } else {
            "ALWAYS"
        };
        let _ = write!(
            output,
            " GENERATED {when} AS IDENTITY (START WITH {} INCREMENT BY {})",
            identity.start, identity.step
        );
    }
    output + &column_comment(column)
}

fn column_comment(column: &TableColumnStatus) -> String {
    let comment = column.comment.as_deref().map(string_literal);
    comment.map_or_else(String::new, |comment| format!(" COMMENT {comment}"))
}

/// What a table is partitioned by, as `PARTITIONED BY` has it.
pub(crate) fn partition_field(field: &CatalogPartitionField) -> String {
    let column = quote_name_if_needed(&field.column);
    match field.transform {
        None | Some(PartitionTransform::Identity) => column,
        Some(PartitionTransform::Year) => format!("years({column})"),
        Some(PartitionTransform::Month) => format!("months({column})"),
        Some(PartitionTransform::Day) => format!("days({column})"),
        Some(PartitionTransform::Hour) => format!("hours({column})"),
        Some(PartitionTransform::Bucket(buckets)) => format!("bucket({buckets}, {column})"),
        Some(PartitionTransform::Truncate(width)) => format!("truncate({width}, {column})"),
    }
}

fn names(names: &[String]) -> String {
    let names = names.iter().map(|name| quote_name_if_needed(name));
    names.collect::<Vec<_>>().join(", ")
}
