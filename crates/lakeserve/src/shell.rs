//! What `lakeserve client` and `lakeserve local` share: how statements are read, from `--query`
//! or a file and from standard input with a prompt on a terminal, how a failure ends or does not
//! end them, and how results look on a terminal. Each runs its statements on a [`Runner`] of its
//! own: a server's HTTP endpoint, or a session in its own process.

use std::error::Error;
use std::io::{BufRead, IsTerminal, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use comfy_table::presets::UTF8_FULL_CONDENSED;
use comfy_table::{CellAlignment, Table};
use lakeserve_sql_analyzer::parser::ScriptStatement;
use rustyline::DefaultEditor;
use rustyline::config::{Behavior, Config};
use rustyline::error::ReadlineError;

/// Runs statements, one at a time, and writes their results.
pub(crate) trait Runner {
    async fn run(&mut self, statement: String) -> Result<(), Box<dyn Error>>;
}

/// Standard output closed by whatever reads it, as `| head` does once it has its lines. The
/// command stops there, without an error, as command-line tools do.
#[derive(Debug)]
pub(crate) struct OutputClosed;

impl std::fmt::Display for OutputClosed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("standard output was closed")
    }
}

impl Error for OutputClosed {}

/// Whether `error`, or an error that caused it, is a write to a pipe that its reader closed.
pub(crate) fn is_broken_pipe(error: &(dyn Error + 'static)) -> bool {
    let mut cause = Some(error);
    while let Some(error) = cause {
        if error
            .downcast_ref::<std::io::Error>()
            .is_some_and(|e| e.kind() == std::io::ErrorKind::BrokenPipe)
        {
            return true;
        }
        cause = error.source();
    }
    false
}

/// `error`, or [`OutputClosed`] if a write to a closed standard output caused it.
pub(crate) fn output_closed(error: Box<dyn Error>) -> Box<dyn Error> {
    if is_broken_pipe(&*error) {
        Box::new(OutputClosed)
    } else {
        error
    }
}

/// Runs the statements of `sql`, separated by `;`, one after another, and stops at the first
/// that fails.
pub(crate) async fn run_script(runner: &mut impl Runner, sql: &str) -> Result<(), Box<dyn Error>> {
    for statement in split_statements(sql) {
        runner.run(statement.text).await.map_err(output_closed)?;
    }
    Ok(())
}

/// Runs the statements of standard input, each ended by a `;` at the end of a line, until it
/// ends or a line holds only `exit` or `quit`. On a terminal, a [`Prompt`] reads them, and a
/// failed statement prints its error and the session goes on; otherwise the first failure ends
/// it.
pub(crate) async fn run_standard_input(runner: &mut impl Runner) -> Result<(), Box<dyn Error>> {
    let interactive = std::io::stdin().is_terminal();
    let mut lines = match interactive {
        true => Lines::Prompt(Box::new(Prompt::new()?)),
        false => Lines::Plain(std::io::stdin().lock().lines()),
    };
    let mut statement = String::new();
    loop {
        let line = match lines.next(!statement.is_empty())? {
            Some(Line::Text(line)) => line,
            Some(Line::Cancelled) => {
                statement.clear();
                continue;
            }
            None => break,
        };
        if statement.is_empty() && matches!(line.trim(), "exit" | "quit") {
            return Ok(());
        }
        statement.push_str(&line);
        statement.push('\n');
        if !statement.trim_end().ends_with(';') {
            continue;
        }
        let complete = std::mem::take(&mut statement);
        lines.remember(&complete);
        for complete in split_statements(&complete) {
            match runner.run(complete.text).await.map_err(output_closed) {
                Err(e) if interactive && !e.is::<OutputClosed>() => eprintln!("error: {e}"),
                result => result?,
            }
        }
    }
    run_script(runner, &statement).await
}

/// A line of statements as [`Lines`] reads it.
enum Line {
    Text(String),
    /// The person at the prompt dropped what they were typing, with Ctrl-C.
    Cancelled,
}

/// Where the lines of statements come from: a prompt on a terminal, or standard input as it is.
enum Lines<'a> {
    Prompt(Box<Prompt>),
    Plain(std::io::Lines<std::io::StdinLock<'a>>),
}

impl Lines<'_> {
    /// The next line, of a statement begun before if `continued`; `None` at the end.
    fn next(&mut self, continued: bool) -> Result<Option<Line>, Box<dyn Error>> {
        match self {
            Self::Prompt(prompt) => prompt.read(continued),
            Self::Plain(lines) => Ok(lines.next().transpose()?.map(Line::Text)),
        }
    }

    /// Keeps `statement`, which the session runs next, in the prompt's history.
    fn remember(&mut self, statement: &str) {
        if let Self::Prompt(prompt) = self {
            prompt.remember(statement);
        }
    }
}

/// The file in the home directory that keeps the statements typed at a prompt.
const HISTORY_FILE: &str = ".lakeserve_history";

/// The most statements the history keeps.
const HISTORY_SIZE: usize = 10_000;

/// A prompt with line editing and a history of statements, kept in [`HISTORY_FILE`] across
/// sessions of `lakeserve client` and `lakeserve local`. Up and Down recall statements, Ctrl-R
/// searches them, Ctrl-C drops what is typed, and Ctrl-D ends the session. A statement typed
/// after a space is not kept, as in shells.
struct Prompt {
    editor: DefaultEditor,
    history: Option<PathBuf>,
}

impl Prompt {
    fn new() -> Result<Self, Box<dyn Error>> {
        let config = Config::builder()
            // The prompt is the terminal's even when results go to a file.
            .behavior(Behavior::PreferTerm)
            .max_history_size(HISTORY_SIZE)?
            .history_ignore_dups(true)?
            .history_ignore_space(true)
            .auto_add_history(false)
            .build();
        let mut editor = DefaultEditor::with_config(config)?;
        let history = std::env::var_os("HOME").map(|home| PathBuf::from(home).join(HISTORY_FILE));
        if let Some(path) = history.as_deref().filter(|path| path.exists())
            && let Err(e) = editor.load_history(path)
        {
            log::warn!("cannot read the history in {}: {e}", path.display());
        }
        Ok(Self { editor, history })
    }

    fn read(&mut self, continued: bool) -> Result<Option<Line>, Box<dyn Error>> {
        let prompt = if continued {
            "        -> "
        } else {
            "lakeserve> "
        };
        match self.editor.readline(prompt) {
            Ok(line) => Ok(Some(Line::Text(line))),
            Err(ReadlineError::Interrupted) => Ok(Some(Line::Cancelled)),
            Err(ReadlineError::Eof) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Adds `statement` to the history, and to its file, which other sessions add to as well.
    fn remember(&mut self, statement: &str) {
        let statement = statement.trim_end();
        if !matches!(self.editor.add_history_entry(statement), Ok(true)) {
            return;
        }
        let Some(path) = &self.history else {
            return;
        };
        if let Err(e) = append_history(&mut self.editor, path) {
            log::warn!("cannot keep the history in {}: {e}", path.display());
        }
    }
}

/// Appends the statements added to `editor`'s history to the file at `path`, which is created
/// readable by its owner only: statements may hold credentials.
fn append_history(editor: &mut DefaultEditor, path: &Path) -> Result<(), Box<dyn Error>> {
    if !path.exists() {
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(path)?;
    }
    editor.append_history(path)?;
    Ok(())
}

/// The statements of `sql`, split at each `;` as the SQL parser lexes it: a `;` in a string or a
/// comment does not end one.
pub(crate) fn split_statements(sql: &str) -> Vec<ScriptStatement> {
    lakeserve_sql_analyzer::parser::split_statements(sql)
}

/// A column of a result as a terminal shows it: its name, and whether it holds numbers, which
/// are aligned to the right.
pub(crate) struct Column {
    pub name: String,
    pub numeric: bool,
}

/// Prints `rows`, each a value per column as text, as a table under `columns`.
pub(crate) fn print_table(
    columns: &[Column],
    rows: impl IntoIterator<Item = Vec<String>>,
) -> std::io::Result<()> {
    let mut table = Table::new();
    table.load_style(UTF8_FULL_CONDENSED.with_rounded_corners());
    table.set_header(columns.iter().map(|column| column.name.clone()));
    for row in rows {
        table.add_row(row);
    }
    for (index, column) in columns.iter().enumerate() {
        if let (true, Some(cell)) = (column.numeric, table.column_mut(index)) {
            cell.set_cell_alignment(CellAlignment::Right);
        }
    }
    writeln!(std::io::stdout().lock(), "{table}")
}

/// Tells, on standard error, how many rows a statement returned and how long it took.
pub(crate) fn report_rows(rows: usize, truncated: bool, elapsed: Duration) {
    eprintln!(
        "{rows} row{}{} in {:.3} s",
        if rows == 1 { "" } else { "s" },
        if truncated {
            " (the first rows only)"
        } else {
            ""
        },
        elapsed.as_secs_f64()
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Wrapping(std::io::Error);

    impl std::fmt::Display for Wrapping {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "writing failed: {}", self.0)
        }
    }

    impl Error for Wrapping {
        fn source(&self) -> Option<&(dyn Error + 'static)> {
            Some(&self.0)
        }
    }

    #[test]
    fn a_closed_standard_output_is_told_from_other_failures() {
        let pipe = || std::io::Error::from(std::io::ErrorKind::BrokenPipe);
        assert!(output_closed(Box::new(pipe())).is::<OutputClosed>());
        assert!(output_closed(Box::new(Wrapping(pipe()))).is::<OutputClosed>());
        let other: Box<dyn Error> = Box::new(std::io::Error::from(std::io::ErrorKind::NotFound));
        assert!(!output_closed(other).is::<OutputClosed>());
        assert!(!output_closed("no such table".into()).is::<OutputClosed>());
    }
}
