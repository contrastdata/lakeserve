//! Spark's substitution of variables in the text of a statement.
//! <https://github.com/apache/spark/blob/v4.1.1/common/utils/src/main/scala/org/apache/spark/internal/config/ConfigReader.scala>

use std::borrow::Cow;
use std::sync::LazyLock;

use regex::Regex;

use crate::error::SqlError;

/// `${name}` or `${prefix:name}`, without white space.
#[expect(clippy::expect_used)]
static REFERENCE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\$\{(?:((?-u:\w)+?):)?([^ \t\n\x0B\x0C\r]+?)\}").expect("a valid pattern")
});

/// What can stand before the name of a setting. Spark also takes `env` and `system`, which would show
/// a client the environment of the server.
const PREFIXES: [&str; 4] = ["spark", "sparkconf", "hivevar", "hiveconf"];

/// Settings that repeat each other can stand for a text of any length, which these limits end.
const MAX_REFERENCES: usize = 100_000;
const MAX_LENGTH: usize = 64 << 20;

/// `text` with the setting `name` in place of each `${name}`, wherever it is: in a string or a
/// comment too. The setting can hold references itself. `setting` gives the value of a setting, and
/// one that is not set is empty.
pub fn substitute_variables<E: From<SqlError>>(
    text: &str,
    setting: impl Fn(&str) -> Result<Option<String>, E>,
) -> Result<Cow<'_, str>, E> {
    Substitution {
        setting,
        within: vec![],
        references: 0,
    }
    .substitute(text)
}

struct Substitution<F> {
    setting: F,
    /// The names that the text is the value of, from the outermost.
    within: Vec<String>,
    /// How many references were replaced.
    references: usize,
}

impl<E: From<SqlError>, F: Fn(&str) -> Result<Option<String>, E>> Substitution<F> {
    fn substitute<'a>(&mut self, text: &'a str) -> Result<Cow<'a, str>, E> {
        if !text.contains("${") {
            return Ok(Cow::Borrowed(text));
        }
        let mut output = String::with_capacity(text.len());
        let mut end = 0;
        for reference in REFERENCE.captures_iter(text) {
            let (Some(all), Some(name)) = (reference.get(0), reference.get(2)) else {
                continue;
            };
            if (reference.get(1)).is_some_and(|prefix| !PREFIXES.contains(&prefix.as_str())) {
                continue;
            }
            let name = name.as_str();
            if self.within.iter().any(|other| other == name) {
                return Err(E::from(SqlError::invalid(format!(
                    "Circular reference in {text}: {name}"
                ))));
            }
            let value = (self.setting)(name)?.unwrap_or_default();
            self.within.push(name.to_string());
            let value = self.substitute(&value)?;
            self.within.pop();
            self.references += 1;
            if self.references > MAX_REFERENCES || output.len() + value.len() > MAX_LENGTH {
                return Err(E::from(SqlError::invalid(
                    "the statement is too long with the values of its variables",
                )));
            }
            output.push_str(&text[end..all.start()]);
            output.push_str(&value);
            end = all.end();
        }
        output.push_str(&text[end..]);
        Ok(Cow::Owned(output))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::SqlResult;

    fn setting(name: &str) -> SqlResult<Option<String>> {
        let value = match name {
            "my.x" => "5",
            "my.y" => "${my.x}0",
            "loop" => "a ${other}",
            "other" => "${loop}",
            "money" => "$1",
            _ => return Ok(None),
        };
        Ok(Some(value.to_string()))
    }

    /// The results are Spark 4.1.1's.
    #[test]
    fn settings_replace_their_names() -> SqlResult<()> {
        for (text, expected) in [
            ("SELECT ${my.x} + 1", "SELECT 5 + 1"),
            ("SELECT '${my.x}', \"${my.x}\"", "SELECT '5', \"5\""),
            (
                "${hiveconf:my.x}${hivevar:my.x}${spark:my.x}${sparkconf:my.x}",
                "5555",
            ),
            ("'${nope}' ${MY.X}", "'' "),
            (
                "'$my.x', '${my.x', '$ {my.x}'",
                "'$my.x', '${my.x', '$ {my.x}'",
            ),
            ("'\\${my.x}'", "'\\5'"),
            ("1 -- ${my.x}", "1 -- 5"),
            ("${my.y}", "50"),
            ("'${my.${my.x}}'", "'}'"),
            ("${money}", "$1"),
            (
                "${env:HOME} ${system:user.dir} ${other:my.x}",
                "${env:HOME} ${system:user.dir} ${other:my.x}",
            ),
            ("é${my.x}é", "é5é"),
        ] {
            assert_eq!(substitute_variables(text, setting)?, expected, "{text}");
        }
        Ok(())
    }

    #[test]
    fn a_setting_cannot_refer_to_itself() {
        let error = substitute_variables("${loop}", setting).err();
        let error = error.map(|error| error.to_string()).unwrap_or_default();
        assert!(error.contains("Circular reference in"), "{error}");
    }

    #[test]
    fn a_text_cannot_grow_without_bound() {
        let result = substitute_variables("${v0}", |name| {
            let level: usize = name[1..].parse().unwrap_or_default();
            SqlResult::Ok(Some(match level {
                30 => "x".to_string(),
                _ => format!("${{v{}}}${{v{}}}", level + 1, level + 1),
            }))
        });
        let error = result.err().map(|error| error.to_string());
        assert!(error.unwrap_or_default().contains("too long"));
    }
}
