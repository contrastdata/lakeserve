//! The directories that tables of files have for their partitions, as Hive and Spark name them.

/// The value of a partition whose column is NULL, or an empty string.
pub const DEFAULT_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

/// The name of the directory for the partitions that have the text `value` in `column`. The
/// characters that cannot stand in such a name are encoded as Spark encodes them.
pub fn directory_name(column: &str, value: Option<&str>) -> String {
    let mut name = String::with_capacity(column.len() + value.map_or(0, str::len) + 1);
    escape(column, &mut name);
    name.push('=');
    match value {
        Some(value) if !value.is_empty() => escape(value, &mut name),
        _ => name.push_str(DEFAULT_PARTITION),
    }
    name
}

fn escape(text: &str, to: &mut String) {
    for c in text.chars() {
        if matches!(
            c,
            '\u{1}'
                ..='\u{1f}'
                    | '"'
                    | '#'
                    | '%'
                    | '\''
                    | '*'
                    | '/'
                    | ':'
                    | '='
                    | '?'
                    | '\\'
                    | '\u{7f}'
                    | '{'
                    | '['
                    | ']'
                    | '^'
        ) {
            to.push_str(&format!("%{:02X}", u32::from(c)));
        } else {
            to.push(c);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directories_are_named_as_in_spark() {
        for (value, expected) in [
            (Some("a b"), "p=a b"),
            (Some("x/y"), "p=x%2Fy"),
            (Some("é:=%"), "p=é%3A%3D%25"),
            (Some("2024-01-02 03:04:05"), "p=2024-01-02 03%3A04%3A05"),
            (Some("\n"), "p=%0A"),
            (Some(""), "p=__HIVE_DEFAULT_PARTITION__"),
            (None, "p=__HIVE_DEFAULT_PARTITION__"),
        ] {
            assert_eq!(directory_name("p", value), expected);
        }
        assert_eq!(directory_name("a/b", Some("1")), "a%2Fb=1");
    }
}
