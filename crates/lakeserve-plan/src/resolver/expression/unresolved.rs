//! The errors of names that no column, or more than one, has.

use std::collections::BTreeSet;

use arrow::datatypes::Fields;
use datafusion_common::utils::datafusion_strsim::levenshtein;
use datafusion_common::{Column, DFSchema, DataFusionError, SchemaError, TableReference};
use lakeserve_common::error_condition::quoted_name;
use lakeserve_common::spec;

use crate::error::PlanError;
use crate::resolver::state::PlanResolverState;

/// The names that an error proposes at most.
const PROPOSALS: usize = 5;

fn column_parts(qualifier: Option<&TableReference>, name: &str) -> Vec<String> {
    let qualifier = qualifier.map(TableReference::to_vec).unwrap_or_default();
    qualifier.into_iter().chain([name.to_string()]).collect()
}

/// The error of a `name` that nothing in `schema` has. It proposes the columns with the most
/// similar names.
pub(in crate::resolver) fn unresolved_column(
    name: &spec::ObjectName,
    schema: &DFSchema,
    state: &PlanResolverState,
) -> PlanError {
    let columns = schema.iter().filter_map(|(qualifier, field)| {
        let info = state.get_field_info(field.name()).ok()?;
        (!info.is_hidden()).then(|| column_parts(qualifier, info.name()))
    });
    not_among(name.parts(), columns.collect())
}

/// The error of a `name` that none of `columns` has.
fn not_among<T: AsRef<str>>(name: &[T], columns: Vec<Vec<String>>) -> PlanError {
    let object_name = quoted_name(name);
    let proposals = proposals(name.len(), &object_name, columns);
    if proposals.is_empty() {
        PlanError::condition(
            "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
            &[("objectName", &object_name)],
        )
    } else {
        PlanError::condition(
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
            &[
                ("objectName", &object_name),
                ("proposal", &proposals.join(", ")),
            ],
        )
    }
}

/// `error` with the names of the query for the columns that it is about. Plans have generated
/// names for them, which say nothing to the user.
pub(in crate::resolver) fn with_column_names(
    error: PlanError,
    state: &PlanResolverState,
) -> PlanError {
    let PlanError::DataFusionError(inner) = &error else {
        return error;
    };
    let DataFusionError::SchemaError(schema_error, _) = inner.find_root() else {
        return error;
    };
    let SchemaError::FieldNotFound {
        field,
        valid_fields,
    } = schema_error.as_ref()
    else {
        return error;
    };
    let name = |column: &Column| {
        let info = state.get_field_info(column.name()).ok()?;
        (!info.is_hidden()).then(|| info.name().to_string())
    };
    match name(field) {
        Some(field) => {
            let columns = valid_fields.iter().filter_map(name);
            not_among(&[field], columns.map(|name| vec![name]).collect())
        }
        None => error,
    }
}

/// The error of the `column` of a `USING` clause that one `side` of the join, which has `schema`,
/// does not have.
pub(in crate::resolver) fn unresolved_using_column(
    column: &str,
    side: &str,
    schema: &DFSchema,
    state: &PlanResolverState,
) -> PlanError {
    let names = visible_names(schema, state).map(|name| quoted_name(&[name]));
    PlanError::condition(
        "UNRESOLVED_USING_COLUMN_FOR_JOIN",
        &[
            ("colName", &quoted_name(&[column])),
            ("side", side),
            ("suggestion", &names.collect::<Vec<_>>().join(", ")),
        ],
    )
}

/// The error of `target.*` that nothing in `schema` is.
pub(in crate::resolver) fn unresolved_star<T: AsRef<str>>(
    target: &[T],
    schema: &DFSchema,
    state: &PlanResolverState,
) -> PlanError {
    let names = visible_names(schema, state).map(|name| quoted_name(&[name]));
    PlanError::condition(
        "CANNOT_RESOLVE_STAR_EXPAND",
        &[
            ("targetString", &quoted_name(target)),
            ("columns", &names.collect::<Vec<_>>().join(", ")),
        ],
    )
}

fn visible_names<'a>(
    schema: &'a DFSchema,
    state: &'a PlanResolverState,
) -> impl Iterator<Item = &'a str> {
    schema.fields().iter().filter_map(|field| {
        let info = state.get_field_info(field.name()).ok()?;
        (!info.is_hidden()).then(|| info.name())
    })
}

/// The error of `position` in an `ORDER BY` or `GROUP BY` of a query with so many `columns`.
pub(in crate::resolver) fn position_out_of_range(
    clause: &str,
    position: impl ToString,
    columns: usize,
) -> PlanError {
    PlanError::condition(
        &format!("{clause}_POS_OUT_OF_RANGE"),
        &[
            ("index", &position.to_string()),
            ("size", &columns.to_string()),
        ],
    )
}

/// The error of a `name` that no column has, or with a `path` no field of the struct there. It
/// proposes `names`, the most similar ones first.
pub(in crate::resolver) fn unresolved_field(
    name: &str,
    path: &[String],
    names: Vec<Vec<String>>,
) -> PlanError {
    let name = quoted_name(&[name.to_string()]);
    let column = quoted_name(path);
    let proposal = proposals(1, &name, names).join(", ");
    let (condition, named) = match path {
        [] => ("UNRESOLVED_COLUMN", ("objectName", name.as_str())),
        _ => ("UNRESOLVED_FIELD", ("fieldName", name.as_str())),
    };
    let suggestion = match proposal.is_empty() {
        true => "WITHOUT_SUGGESTION",
        false => "WITH_SUGGESTION",
    };
    PlanError::condition(
        &format!("{condition}.{suggestion}"),
        &[named, ("columnPath", &column), ("proposal", &proposal)],
    )
}

/// The `columns` to propose for a name of so many `parts`, the most similar ones first. As Spark
/// does, it leaves out the qualifiers that all of them have, but not the table for a qualified
/// name.
fn proposals(parts: usize, name: &str, columns: Vec<Vec<String>>) -> Vec<String> {
    let same_before = |last: usize| {
        let prefix = |column: &Vec<String>| column[..column.len().saturating_sub(last)].to_vec();
        let prefixes = columns.iter().map(prefix).collect::<BTreeSet<_>>();
        prefixes.len() == 1
    };
    let kept = match parts {
        1 if same_before(1) => 1,
        1 | 2 if same_before(2) => 2,
        _ => usize::MAX,
    };
    let columns = columns
        .iter()
        .map(|column| quoted_name(&column[column.len().saturating_sub(kept)..]));
    let mut columns = columns
        .map(|column| (levenshtein(&column, name), column))
        .collect::<Vec<_>>();
    columns.sort_by_key(|(distance, _)| *distance);
    let columns = columns.into_iter().map(|(_, column)| column);
    columns.take(PROPOSALS).collect()
}

/// The error of a `name` that none of the `fields` of a struct has.
pub(super) fn no_such_field(name: &str, fields: &Fields) -> PlanError {
    let names = fields.iter().map(|field| quoted_name(&[field.name()]));
    PlanError::condition(
        "FIELD_NOT_FOUND",
        &[
            ("fieldName", &quoted_name(&[name])),
            ("fields", &names.collect::<Vec<_>>().join(", ")),
        ],
    )
}

/// The error of a `name` that several columns have: `candidates`, by their qualifiers and names.
pub(super) fn ambiguous_reference<'a>(
    name: &spec::ObjectName,
    candidates: impl IntoIterator<Item = (Option<&'a TableReference>, &'a str)>,
) -> PlanError {
    let candidates = candidates
        .into_iter()
        .map(|(qualifier, name)| quoted_name(&column_parts(qualifier, name)))
        .collect::<Vec<_>>();
    PlanError::condition(
        "AMBIGUOUS_REFERENCE",
        &[
            ("name", &quoted_name(name.parts())),
            ("referenceNames", &format!("[{}]", candidates.join(", "))),
        ],
    )
}

/// The text of an expression that is a name in an error, as Spark quotes it.
pub(super) fn quoted_sql(name: &spec::ObjectName) -> String {
    let parts = name.parts().iter().map(AsRef::as_ref);
    format!("\"{}\"", parts.collect::<Vec<&str>>().join("."))
}

/// The error of a column of a DataFrame that the input does not have. `name` is quoted.
pub(super) fn unresolved_dataframe_column(name: &str) -> PlanError {
    PlanError::condition("CANNOT_RESOLVE_DATAFRAME_COLUMN", &[("name", name)])
}

/// The error of a column of a DataFrame that several inputs have. `name` is quoted.
pub(super) fn ambiguous_dataframe_column(name: &str) -> PlanError {
    PlanError::condition("AMBIGUOUS_COLUMN_REFERENCE", &[("name", name)])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn similar_columns_are_proposed_without_the_qualifiers_they_share() {
        let columns = |names: &[&[&str]]| {
            let parts = |name: &&[&str]| name.iter().map(|part| part.to_string()).collect();
            names.iter().map(parts).collect::<Vec<Vec<_>>>()
        };
        for (parts, name, names, expected) in [
            (
                1,
                "`idd`",
                columns(&[&["t", "name"], &["t", "id"]]),
                "`id`, `name`",
            ),
            (
                2,
                "`u`.`id`",
                columns(&[&["t", "name"], &["t", "id"]]),
                "`t`.`id`, `t`.`name`",
            ),
            (
                1,
                "`x`",
                columns(&[&["t", "a"], &["u", "b"]]),
                "`t`.`a`, `u`.`b`",
            ),
            (1, "`x`", columns(&[]), ""),
            (
                1,
                "`a7`",
                columns(&[
                    &["a1"],
                    &["a2"],
                    &["a3"],
                    &["a4"],
                    &["a5"],
                    &["a6"],
                    &["a7x"],
                ]),
                "`a1`, `a2`, `a3`, `a4`, `a5`",
            ),
        ] {
            assert_eq!(proposals(parts, name, names).join(", "), expected, "{name}");
        }
    }
}
