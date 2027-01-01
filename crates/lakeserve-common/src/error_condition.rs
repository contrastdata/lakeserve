//! Spark's error conditions: the names that its errors start with, as in
//! `[DIVIDE_BY_ZERO] Division by zero. ...`, with the SQLSTATE and the text of each.
//!
//! Errors carry their condition in the message, so that it gets through every layer that only
//! passes text on. What a client asks of an error besides is read from the message here.

use std::collections::{BTreeMap, HashMap};
use std::sync::LazyLock;

/// The conditions of Spark 4.1 and 4.2 in the order of their names. A line has the name, the
/// SQLSTATE and the text, separated by tabs. A line that starts with a dot is a condition under the
/// last one without: it has no SQLSTATE of its own, and its text follows that of the other.
const CONDITIONS: &str = include_str!("../data/error_conditions.tsv");

static BY_NAME: LazyLock<HashMap<&'static str, Entry>> = LazyLock::new(|| {
    let mut conditions = HashMap::<_, Entry>::new();
    let mut main = None;
    for line in CONDITIONS.lines() {
        let Some((name, rest)) = line.split_once('\t') else {
            continue;
        };
        if let Some(name) = name.strip_prefix('.') {
            if let Some(main) = main.and_then(|main| conditions.get_mut(main)) {
                main.nested.insert(name, rest);
            }
        } else if let Some((sql_state, text)) = rest.split_once('\t') {
            let nested = HashMap::new();
            let entry = Entry {
                sql_state,
                text,
                nested,
            };
            conditions.insert(name, entry);
            main = Some(name);
        }
    }
    conditions
});

struct Entry {
    sql_state: &'static str,
    text: &'static str,
    nested: HashMap<&'static str, &'static str>,
}

/// The name of the condition that `message` starts with, as in `[CONDITION.NESTED] text`, also
/// after the `kind: ` prefixes that wrapping errors put in front of it.
pub fn condition_name(message: &str) -> Option<&str> {
    Some(split_condition(message)?.0)
}

/// The name of the condition of `message`, and the text after it.
fn split_condition(message: &str) -> Option<(&str, &str)> {
    std::iter::once(message)
        .chain(message.match_indices(": [").map(|(i, _)| &message[i + 2..]))
        .find_map(|message| {
            let (name, text) = message.strip_prefix('[')?.split_once(']')?;
            let valid = name.starts_with(|c: char| c.is_ascii_uppercase())
                && name
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_' || c == '.');
            valid.then_some((name, text))
        })
}

/// A condition of Spark's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorCondition {
    pub sql_state: &'static str,
    /// The text of the condition, and that of the nested one if it is one. Parameters are in angle
    /// brackets: `The table or view <relationName> cannot be found.`
    text: [&'static str; 2],
}

impl ErrorCondition {
    /// The condition of a name such as `DIVIDE_BY_ZERO` or `UNRESOLVED_COLUMN.WITH_SUGGESTION`, if
    /// it is one of Spark's.
    pub fn named(name: &str) -> Option<Self> {
        let (main, nested) = match name.split_once('.') {
            Some((main, nested)) => (main, Some(nested)),
            None => (name, None),
        };
        let entry = BY_NAME.get(main)?;
        let nested = match nested {
            Some(nested) => entry.nested.get(nested)?,
            None => "",
        };
        Some(Self {
            sql_state: entry.sql_state,
            text: [entry.text, nested],
        })
    }

    /// The literal parts of the text and the names of the parameters that follow them.
    fn parts(&self) -> Vec<(String, Option<&'static str>)> {
        let mut parts = vec![];
        let mut literal = String::new();
        for (index, mut text) in self.text.into_iter().enumerate() {
            if index > 0 && !text.is_empty() {
                literal.push(' ');
            }
            while let Some(start) = text.find('<') {
                let name = text[start + 1..].split_once('>').map(|(name, _)| name);
                let name = name.filter(|name| name.chars().all(|c| c.is_ascii_alphanumeric()));
                let Some(name) = name.filter(|name| !name.is_empty()) else {
                    literal.push_str(&text[..=start]);
                    text = &text[start + 1..];
                    continue;
                };
                literal.push_str(&text[..start]);
                parts.push((std::mem::take(&mut literal), Some(name)));
                text = &text[start + name.len() + 2..];
            }
            literal.push_str(text);
        }
        parts.push((literal, None));
        parts
    }
}

/// What is known of an error besides its message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorDescription<'a> {
    /// The name of its condition.
    pub condition: &'a str,
    /// The SQLSTATE of the condition, if it is one of Spark's.
    pub sql_state: Option<&'static str>,
    /// The values that the message gives for the parameters of the condition's text. None if the
    /// message has another text.
    pub parameters: BTreeMap<&'static str, String>,
}

impl<'a> ErrorDescription<'a> {
    /// What the condition in `message` tells of the error, if it names one.
    pub fn of(message: &'a str) -> Option<Self> {
        let (name, text) = split_condition(message)?;
        let condition = ErrorCondition::named(name);
        Some(Self {
            condition: name,
            sql_state: condition.map(|condition| condition.sql_state),
            parameters: condition
                .and_then(|condition| parameters(&condition, text))
                .unwrap_or_default(),
        })
    }
}

/// The parameters with which the text of `condition` is the beginning of `text`.
fn parameters(condition: &ErrorCondition, text: &str) -> Option<BTreeMap<&'static str, String>> {
    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let parts = condition.parts();
    let mut parts = parts.iter();
    let (first, name) = parts.next()?;
    let mut rest = text.strip_prefix(first.as_str())?;
    let mut names = Vec::from_iter(*name);
    let mut parameters = BTreeMap::new();
    for (literal, next) in parts {
        // Nothing tells where the value of a parameter ends that another follows at once: it has
        // the values of both.
        if literal.is_empty() && next.is_some() {
            names.extend(*next);
            continue;
        }
        let end = match literal.as_str() {
            "" => rest.rfind(" SQLSTATE: ").unwrap_or(rest.len()),
            // The last part of the text ends a sentence: a value may have its full stop too, as
            // in `` `a`.`b` ``.
            literal if next.is_none() => {
                let ends = |end: &usize| {
                    let after = rest[end + literal.len()..].chars().next();
                    after.is_none_or(char::is_whitespace)
                };
                rest.match_indices(literal).map(|(end, _)| end).find(ends)?
            }
            literal => rest.find(literal)?,
        };
        let value = std::iter::once(&rest[..end]).chain(std::iter::repeat(""));
        let values = names.drain(..).zip(value.map(str::to_string));
        parameters.extend(values);
        names.extend(*next);
        rest = &rest[end + literal.len()..];
    }
    Some(parameters)
}

/// The message of an error of the condition `name` with Spark's text for it, in which `parameters`
/// replace the parameters of their names.
///
/// The name and the parameters are constants of the code that raises the error. Tests find a wrong
/// one: its name stays in the message.
pub fn condition_message(name: &str, parameters: &[(&str, &str)]) -> String {
    let mut message = format!("[{name}] ");
    let Some(condition) = ErrorCondition::named(name) else {
        debug_assert!(false, "no such condition: {name}");
        return message;
    };
    for (literal, parameter) in condition.parts() {
        message.push_str(&literal);
        let Some(parameter) = parameter else {
            continue;
        };
        match parameters.iter().find(|(name, _)| *name == parameter) {
            Some((_, value)) => message.push_str(value),
            None => {
                debug_assert!(false, "{name} needs {parameter}");
                message.push_str(parameter);
            }
        }
    }
    message
}

/// A name as the messages write it: with every part quoted.
pub fn quoted_name<T: AsRef<str>>(parts: &[T]) -> String {
    let parts = parts.iter().map(|part| part.as_ref().replace('`', "``"));
    let parts = parts.map(|part| format!("`{part}`"));
    parts.collect::<Vec<_>>().join(".")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_names_its_condition() {
        for (message, expected) in [
            ("[A_B.C1] text", Some("A_B.C1")),
            (
                "error in DataFusion: Error during planning: [A_B] text",
                Some("A_B"),
            ),
            ("[1] not a condition", None),
            ("values: [1, 2] differ", None),
            ("Table already exists: t", None),
        ] {
            assert_eq!(condition_name(message), expected, "{message}");
        }
    }

    #[test]
    fn a_message_tells_the_parameters_of_its_condition() {
        // The messages, SQLSTATEs and parameters are those of Spark.
        for (message, sql_state, parameters) in [
            (
                "[DIVIDE_BY_ZERO] Division by zero. Use `try_divide` to tolerate divisor being 0 and \
                 return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to \
                 bypass this error. SQLSTATE: 22012",
                "22012",
                vec![("config", "\"spark.sql.ansi.enabled\"")],
            ),
            (
                "Error during planning: [UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or \
                 function parameter with name `nope` cannot be resolved. Did you mean one of the \
                 following? [`id`, `v`]. SQLSTATE: 42703",
                "42703",
                vec![("objectName", "`nope`"), ("proposal", "`id`, `v`")],
            ),
            (
                "[PARSE_SYNTAX_ERROR] Syntax error at or near 'selec'. SQLSTATE: 42601 (line 1, pos 0)",
                "42601",
                vec![("error", "'selec'"), ("hint", "")],
            ),
            (
                "[USER_RAISED_EXCEPTION] hey SQLSTATE: P0001",
                "P0001",
                vec![("errorMessage", "hey")],
            ),
            (
                "[USER_RAISED_EXCEPTION] hey",
                "P0001",
                vec![("errorMessage", "hey")],
            ),
            // The text is not Spark's.
            ("[TABLE_OR_VIEW_NOT_FOUND] no t", "42P01", vec![]),
        ] {
            let error = ErrorDescription::of(message);
            let found = error.as_ref().and_then(|error| error.sql_state);
            assert_eq!(found, Some(sql_state), "{message}");
            let found = error.iter().flat_map(|error| &error.parameters);
            let found = found.map(|(name, value)| (*name, value.as_str()));
            assert_eq!(found.collect::<Vec<_>>(), parameters, "{message}");
        }
        let unknown = ErrorDescription::of("[NOT_ONE_OF_SPARK] text");
        assert_eq!(unknown.map(|error| error.sql_state), Some(None));
        assert_eq!(ErrorDescription::of("text"), None);
    }

    #[test]
    fn a_message_has_the_text_of_its_condition() {
        assert_eq!(
            condition_message(
                "UNRESOLVED_COLUMN.WITH_SUGGESTION",
                &[("objectName", "`a`"), ("proposal", "`b`")]
            ),
            "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with \
             name `a` cannot be resolved. Did you mean one of the following? [`b`]."
        );
        assert_eq!(
            condition_message(
                "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
                &[("objectName", "`a`")]
            ),
            "[UNRESOLVED_COLUMN.WITHOUT_SUGGESTION] A column, variable, or function parameter with \
             name `a` cannot be resolved."
        );
    }

    #[test]
    fn every_condition_has_an_sql_state() {
        assert!(BY_NAME.len() > 700, "{}", BY_NAME.len());
        for (name, condition) in BY_NAME.iter() {
            assert_eq!(condition.sql_state.len(), 5, "{name}");
        }
    }
}
