//! The message of a name that no column has, which proposes those with similar names.

use std::collections::BTreeSet;

use datafusion_common::utils::datafusion_strsim::levenshtein;
use lakeserve_common::error_condition::{condition_message, quoted_name};

/// The names that a message proposes at most.
const PROPOSALS: usize = 5;

/// The message of a `name` that none of `columns`, by their qualifiers and names, has.
pub fn unresolved_column_message<T: AsRef<str>>(name: &[T], columns: Vec<Vec<String>>) -> String {
    let object_name = quoted_name(name);
    let proposals = proposals(name.len(), &object_name, columns);
    if proposals.is_empty() {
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
    }
}

/// The `columns` to propose for a name of so many `parts`, the most similar ones first. As Spark
/// does, it leaves out the qualifiers that all of them have, but not the table for a qualified
/// name.
pub fn proposals(parts: usize, name: &str, columns: Vec<Vec<String>>) -> Vec<String> {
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
