//! Files of text formats that tests read with options.

use std::fs;

use super::tables::{Result, Tables, rows_of};

pub(super) struct TextFiles {
    pub(super) tables: Tables,
    format: &'static str,
}

impl TextFiles {
    pub(super) fn new(format: &'static str, files: &[(&str, impl AsRef<[u8]>)]) -> Result<Self> {
        let tables = Tables::new()?;
        for (name, text) in files {
            let path = tables.dir.path().join(name);
            fs::create_dir_all(path.parent().unwrap_or(&path))?;
            fs::write(path, text)?;
        }
        Ok(Self { tables, format })
    }

    /// The path of a file or folder.
    pub(super) fn path(&self, name: &str) -> String {
        self.tables.dir.path().join(name).display().to_string()
    }

    /// The rows of `select` from a file or folder that is read with `options`.
    pub(super) async fn rows(
        &self,
        select: &str,
        name: &str,
        options: &str,
    ) -> Result<Vec<String>> {
        let (format, path) = (self.format, self.path(name));
        let comma = if options.is_empty() { "" } else { ", " };
        let sql = format!(
            "SELECT {select} FROM read_files('{path}', format => '{format}'{comma}{options})"
        );
        rows_of(&self.tables.sql(&sql).await?)
    }
}

#[tokio::test]
async fn lines_end_with_any_separator() -> Result<()> {
    let files = TextFiles::new(
        "text",
        &[
            ("lines.txt", &b"a\r\nb\rc\n\nd"[..]),
            ("bars.txt", b"a||b|c||\n||d||"),
            ("accents.txt", "aéébéé".as_bytes()),
            // The two halves of a character, and a byte that no character has.
            ("invalid.txt", b"x\xc3\n\xa9y\n\xff\nz"),
            ("marked.txt", b"\xef\xbb\xbfmark\nq\n"),
            ("empty.txt", b""),
        ],
    )?;
    for (name, options, expected) in [
        ("lines.txt", "", &["a", "b", "c", "", "d"][..]),
        ("lines.txt", r"lineSep => '\r\n'", &["a", "b\rc\n\nd"]),
        ("lines.txt", r"lineSep => '\n'", &["a\r", "b\rc", "", "d"]),
        ("bars.txt", "lineSep => '||'", &["a", "b|c", "\n", "d"]),
        (
            "bars.txt",
            "lineSep => '|'",
            &["a", "", "b", "c", "", "\n", "", "d", ""],
        ),
        ("accents.txt", "lineSep => 'éé'", &["a", "b"]),
        (
            "invalid.txt",
            "",
            &["x\u{fffd}", "\u{fffd}y", "\u{fffd}", "z"],
        ),
        ("marked.txt", "", &["mark", "q"]),
        ("marked.txt", "wholeText => true", &["\u{feff}mark\nq\n"]),
        ("empty.txt", "", &[]),
        ("empty.txt", "wholeText => true", &[]),
    ] {
        let rows = files.rows("value", name, options).await?;
        assert_eq!(rows, expected, "{name} {options}");
    }
    Ok(())
}

/// A file is read in pieces, which can divide a line end.
#[tokio::test]
async fn line_ends_between_pieces_of_a_file_end_one_line() -> Result<()> {
    let lines = (0..40_000).map(|i| "x".repeat(i % 7)).collect::<Vec<_>>();
    for line_end in ["\r\n", "||", "<end>"] {
        let text = lines.join(line_end) + line_end;
        let files = TextFiles::new("text", &[("lines.txt", text)])?;
        let options = match line_end {
            "\r\n" => String::new(),
            line_end => format!("lineSep => '{line_end}'"),
        };
        let select = "count(*) || ' ' || sum(length(value))";
        let length = lines.iter().map(String::len).sum::<usize>();
        assert_eq!(
            files.rows(select, "lines.txt", &options).await?,
            [format!("{} {length}", lines.len())],
            "{line_end:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn csv_and_json_lines_end_with_any_separator() -> Result<()> {
    let json = TextFiles::new(
        "json",
        &[
            ("a.json", "{\"a\":1}||{\"a\":2}||{\"a\":\n3}"),
            ("b.json", "\u{feff}{\"a\":1}\n{\"a\":2}"),
            ("c.json", "\u{feff}[{\"a\":1},{\"a\":2}]"),
        ],
    )?;
    for (name, options, expected) in [
        ("a.json", "lineSep => '||'", &["1", "2", "3"][..]),
        ("b.json", r"lineSep => '\n'", &["1", "2"]),
        ("c.json", "multiLine => true", &["1", "2"]),
    ] {
        let rows = json.rows("a", name, options).await?;
        assert_eq!(rows, expected, "{name}");
    }
    let csv = TextFiles::new("csv", &[("a.csv", "a,b||1,x\r\n||3,y||")])?;
    let rows = csv.rows("a, b", "a.csv", "header => true, lineSep => '||'");
    assert_eq!(rows.await?, ["1|x\r\n", "3|y"]);
    let rows = csv.rows("*", "a.csv", "lineSep => '|||'").await;
    assert!(rows.is_err());
    Ok(())
}
