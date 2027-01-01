//! The errors of wrong statements: `error_conditions.txt` has statements, the condition of the error
//! that Spark 4.1.1 raises for each of them and, where the message has the same values, those of its
//! parameters.

use lakeserve_common::error_condition::ErrorDescription;

use super::tables::{Result, Tables, on_server_stack};

const EXPECTED: &str = include_str!("error_conditions.txt");

#[test]
fn wrong_statements_raise_the_conditions_of_spark() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let mut different = vec![];
        let mut lines = EXPECTED.lines().peekable();
        while let Some(statement) = lines.next() {
            let mut expected = vec![];
            while let Some(line) = lines.next_if(|line| line.starts_with("  ")) {
                expected.push(line.trim_start());
            }
            let Some((condition, parameters)) = expected.split_first() else {
                return Err(format!("no condition: {statement}").into());
            };
            let Err(error) = tables.sql(statement).await else {
                different.push(format!("{statement}\n  no error"));
                continue;
            };
            let message = error.to_string();
            let error = ErrorDescription::of(&message);
            let is_same = error.is_some_and(|error| {
                let actual = error.parameters.iter();
                let actual = actual.map(|(name, value)| format!("{name}={value}"));
                error.condition == *condition
                    && (parameters.is_empty() || actual.eq(parameters.iter().copied()))
            });
            if !is_same {
                different.push(format!("{statement}\n  {message}"));
            }
        }
        assert!(different.is_empty(), "{}", different.join("\n"));
        Ok(())
    })
}
