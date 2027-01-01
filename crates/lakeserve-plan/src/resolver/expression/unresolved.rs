//! The errors of names that no column, or more than one, has.

use std::collections::BTreeSet;

use datafusion_common::utils::datafusion_strsim::levenshtein;
use datafusion_common::{DFSchema, TableReference};
use lakeserve_common::error_condition::{condition_message, quoted_name};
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
pub(super) fn unresolved_column(
    name: &spec::ObjectName,
    schema: &DFSchema,
    state: &PlanResolverState,
) -> PlanError {
    let object_name = quoted_name(name.parts());
    let columns = schema.iter().filter_map(|(qualifier, field)| {
        let info = state.get_field_info(field.name()).ok()?;
        (!info.is_hidden()).then(|| column_parts(qualifier, info.name()))
    });
    let proposals = proposals(name.parts().len(), &object_name, columns.collect());
    PlanError::analysis(if proposals.is_empty() {
        condition_message(
            "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
            &[("objectName", &object_name)],
        )
    } else {
        condition_message(
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
            &[
                ("objectName", &object_name),
                ("proposal", &proposals.join(", ")),
            ],
        )
    })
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

/// The error of a `name` that several columns have: `candidates`, by their qualifiers and names.
pub(super) fn ambiguous_reference<'a>(
    name: &spec::ObjectName,
    candidates: impl IntoIterator<Item = (Option<&'a TableReference>, &'a str)>,
) -> PlanError {
    let candidates = candidates
        .into_iter()
        .map(|(qualifier, name)| quoted_name(&column_parts(qualifier, name)))
        .collect::<Vec<_>>();
    PlanError::analysis(condition_message(
        "AMBIGUOUS_REFERENCE",
        &[
            ("name", &quoted_name(name.parts())),
            ("referenceNames", &format!("[{}]", candidates.join(", "))),
        ],
    ))
}

/// The text of an expression that is a name in an error, as Spark quotes it.
pub(super) fn quoted_sql(name: &spec::ObjectName) -> String {
    let parts = name.parts().iter().map(AsRef::as_ref);
    format!("\"{}\"", parts.collect::<Vec<&str>>().join("."))
}

/// The error of a column of a DataFrame that the input does not have. `name` is quoted.
pub(super) fn unresolved_dataframe_column(name: &str) -> PlanError {
    PlanError::analysis(condition_message(
        "CANNOT_RESOLVE_DATAFRAME_COLUMN",
        &[("name", name)],
    ))
}

/// The error of a column of a DataFrame that several inputs have. `name` is quoted.
pub(super) fn ambiguous_dataframe_column(name: &str) -> PlanError {
    PlanError::analysis(condition_message(
        "AMBIGUOUS_COLUMN_REFERENCE",
        &[("name", name)],
    ))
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
