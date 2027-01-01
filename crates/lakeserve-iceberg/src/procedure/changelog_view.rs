//! Iceberg's `create_changelog_view`: a temporary view of the rows that changed, without those
//! that a write only copied from one file to another.

use datafusion::catalog::Session;
use datafusion::common::{Result, plan_err};
use lakeserve_source::datasource::SourceInfo;
use lakeserve_source::lakeprocedure::{
    LakeProcedureCall, LakeProcedureTableTarget, LakeProcedureView,
};

use super::arguments::{optional_bool, optional_string, optional_string_list, optional_string_map};
use crate::lake_source::{IcebergReadPurpose, load_iceberg_read_table};
use crate::spec::types::{NestedField, PrimitiveType, Type};

const CHANGE_COLUMNS: &str = "_change_type, _change_ordinal, _commit_snapshot_id";

pub(super) async fn plan_changelog_view(
    session: &dyn Session,
    info: SourceInfo,
    call: &LakeProcedureCall,
) -> Result<LakeProcedureView> {
    let invocation = &call.invocation;
    let Some(LakeProcedureTableTarget::Table { binding }) = &call.target else {
        return plan_err!("Iceberg system procedures require a table target");
    };
    let name = match optional_string(invocation, "changelog_view")? {
        Some(name) if name.is_empty() => return plan_err!("Invalid view name: {name}."),
        Some(name) => name,
        None => {
            let table = binding.catalog_table.last().map_or("", String::as_str);
            quoted(&format!("{table}_changes"))
        }
    };
    let (table, _) = load_iceberg_read_table(session, info, IcebergReadPurpose::Changes).await?;
    let Some(schema) = table.metadata().current_schema() else {
        return plan_err!("the Iceberg table has no current schema");
    };
    let named = optional_string_list(invocation, "identifier_columns")?;
    let computes_updates = optional_bool(invocation, "compute_updates")?.unwrap_or(named.is_some());
    let identifiers = match named {
        Some(columns) => columns,
        None => (schema.identifier_field_ids())
            .filter_map(|id| schema.name_by_field_id(id).map(str::to_string))
            .collect(),
    };
    let net_changes = optional_bool(invocation, "net_changes")?.unwrap_or(false);

    let changes = Changes {
        columns: list(schema.fields().iter().map(|field| field.name.as_str())),
        keys: schema
            .fields()
            .iter()
            .map(|field| key(field))
            .collect::<Vec<_>>()
            .join(", "),
        source: source(
            &binding.catalog_table,
            &optional_string_map(invocation, "options")?.unwrap_or_default(),
        ),
    };
    let query = match (computes_updates, net_changes) {
        (true, true) => return plan_err!("Not support net changes with update images"),
        (true, false) if identifiers.is_empty() => {
            return plan_err!(
                "Cannot compute the update images because identifier columns are not set"
            );
        }
        (true, false) => changes.updates(&identifiers),
        (false, true) => changes.net(),
        (false, false) => changes.of_each_snapshot(),
    };
    Ok(LakeProcedureView { name, query })
}

fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn list<'a>(names: impl Iterator<Item = &'a str>) -> String {
    names.map(quoted).collect::<Vec<_>>().join(", ")
}

/// What is equal in equal values of a column. Maps and variants cannot be compared, but a row that
/// is copied keeps the order of their entries, and so their text.
fn key(column: &NestedField) -> String {
    let name = quoted(&column.name);
    match has_order(&column.field_type) {
        true => name,
        false => format!("to_json(struct({name}))"),
    }
}

fn has_order(data_type: &Type) -> bool {
    match data_type {
        Type::Primitive(primitive) => *primitive != PrimitiveType::Variant,
        Type::Struct(fields) => fields
            .fields()
            .iter()
            .all(|field| has_order(&field.field_type)),
        Type::List(list) => has_order(&list.element_field.field_type),
        Type::Map(_) => false,
    }
}

/// The table's `changes`, read with `options`.
fn source<'a>(
    table: &[String],
    options: impl IntoIterator<Item = (&'a String, &'a String)>,
) -> String {
    let literal = |text: &str| format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"));
    let options = options
        .into_iter()
        .map(|(key, value)| format!("{} = {}", literal(key), literal(value)))
        .collect::<Vec<_>>();
    let table = table.iter().map(|part| quoted(part)).collect::<Vec<_>>();
    let changes = format!("{}.changes", table.join("."));
    match options.as_slice() {
        [] => changes,
        options => format!("{changes} WITH ({})", options.join(", ")),
    }
}

/// The rows of `source` with the number of deletes and inserts that a snapshot has of the same
/// `keys`, and the row's own number among those of its kind.
fn counted(keys: &str, source: &str) -> String {
    let count = |kind| {
        format!(
            "count(if(_change_type = '{kind}', 1, NULL)) OVER (PARTITION BY {keys}, _change_ordinal)"
        )
    };
    let (deletes, inserts) = (count("DELETE"), count("INSERT"));
    format!(
        "SELECT *, {deletes} AS `__deletes`, {inserts} AS `__inserts`,
            row_number() OVER (PARTITION BY {keys}, _change_ordinal, _change_type
                ORDER BY _commit_snapshot_id) AS `__number`
        FROM {source}"
    )
}

/// Writes the queries of views, in SQL.
struct Changes {
    /// The columns of the table.
    columns: String,
    /// What rows that are equal have in common.
    keys: String,
    source: String,
}

impl Changes {
    /// The changes of each snapshot. A row that a snapshot deletes and inserts again was only
    /// copied, so as many of its deletes as of its inserts are left out.
    fn of_each_snapshot(&self) -> String {
        let Self {
            columns,
            keys,
            source,
        } = self;
        let counted = counted(keys, source);
        format!(
            "SELECT {columns}, {CHANGE_COLUMNS} FROM ({counted}) WHERE `__number` > least(`__deletes`, `__inserts`)"
        )
    }

    /// The same, where a row that a snapshot deletes and one that it inserts with the same
    /// `identifiers` are the two sides of an update.
    fn updates(&self, identifiers: &[String]) -> String {
        let columns = &self.columns;
        let keys = list(identifiers.iter().map(String::as_str));
        let counted = counted(&keys, &format!("({})", self.of_each_snapshot()));
        let names = identifiers
            .join(",")
            .replace('\\', "\\\\")
            .replace('\'', "\\'");
        format!(
            "SELECT {columns},
                CASE
                    WHEN `__deletes` > 1 THEN raise_error('Cannot compute updates because there \
             are multiple rows with the same identifier fields([{names}]). Please make sure the \
             rows are unique.')
                    WHEN `__deletes` = 1 AND `__inserts` > 0 AND `__number` = 1
                        THEN if(_change_type = 'DELETE', 'UPDATE_BEFORE', 'UPDATE_AFTER')
                    ELSE _change_type
                END AS _change_type,
                _change_ordinal, _commit_snapshot_id
            FROM ({counted})"
        )
    }

    /// What is left of all changes: a later delete of a row takes back an insert of it, and the
    /// other way round. Equal rows that are left have the place of the first since there were as
    /// many deletes as inserts, as in Iceberg.
    fn net(&self) -> String {
        let Self {
            columns,
            keys,
            source,
        } = self;
        let ordered = format!("PARTITION BY {keys} ORDER BY _change_ordinal, _change_type");
        format!(
            "SELECT {columns}, {CHANGE_COLUMNS} FROM (
                SELECT *,
                    max(if(`__sum` = 0, `__number`, 0)) OVER (PARTITION BY {keys})
                        AS `__settled`
                FROM (
                    SELECT *,
                        row_number() OVER ({ordered}) AS `__number`,
                        sum(if(_change_type = 'INSERT', 1, -1)) OVER ({ordered}
                            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS `__sum`,
                        sum(if(_change_type = 'INSERT', 1, -1)) OVER (PARTITION BY {keys})
                            AS `__total`
                    FROM {source}
                )
            ) LATERAL VIEW explode(sequence(1L, abs(`__total`))) `__copies` AS `__copy`
            WHERE `__number` = `__settled` + 1"
        )
    }
}
