//! `lakeserve local`: SQL in this process, without a server, for a shell or a script. It runs a
//! coordinator without workers or listeners, as `lakeserve start` does, in one session: over
//! files (`SELECT * FROM 'trips.parquet'`), data piped to standard input as the table `stdin`,
//! and Iceberg tables, in a warehouse that lasts until the command ends unless `--data-dir` names
//! one. Results go to standard output as a table on a terminal, and as tab-separated rows, CSV,
//! JSON lines or Parquet otherwise.

use std::collections::BTreeMap;
use std::error::Error;
use std::io::{IsTerminal, Read, Write};
use std::path::Path;
use std::time::Instant;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::json::LineDelimitedWriter;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::parquet::arrow::ArrowWriter;
use lakeserve_common::config::CatalogType;
use lakeserve_spark_connect::local::LocalServer;

use crate::cli::{InputFormat, LocalArgs, OutputFormat};
use crate::config::Config;
use crate::coordinator::{CleanupWait, Engine, EngineOptions, run_engine};
use crate::shell::{self, Column, Runner};
use crate::start;

/// The table that statements read standard input as.
const STDIN_TABLE: &str = "stdin";

pub(crate) fn run(
    file: Option<&Path>,
    memory: u64,
    args: LocalArgs,
    server: crate::Server,
) -> Result<(), Box<dyn Error>> {
    quiet_logs();
    let statements = match (&args.query, &args.file) {
        (Some(query), _) => Some(query.clone()),
        (None, Some(path)) => Some(
            std::fs::read_to_string(path)
                .map_err(|e| format!("cannot read {}: {e}", path.display()))?,
        ),
        (None, None) => None,
    };
    let format = match args.format {
        Some(OutputFormat::Parquet) if std::io::stdout().is_terminal() => {
            return Err("--format parquet writes binary data: redirect standard output".into());
        }
        Some(format) => format,
        None if std::io::stdout().is_terminal() => OutputFormat::Table,
        None => OutputFormat::Tsv,
    };
    // What lasts only as long as the command: the warehouse without `--data-dir`, and standard
    // input's data.
    let scratch = tempfile::Builder::new()
        .prefix("lakeserve-local-")
        .tempdir()?;
    let data = args
        .data_dir
        .clone()
        .unwrap_or_else(|| scratch.path().to_path_buf());
    let warehouse = start::create_warehouse(&data)?;
    let [list, default] = start::local_catalog(&warehouse)?;
    // Statements run as the user who runs the command, who may as well fetch any URL.
    let defaults = [
        list,
        default,
        ("runtime.read_http_urls", "true".to_string()),
    ];
    let mut config = Config::load(file, &defaults)?;
    attach_catalogs(&mut config, &args)?;
    // The engine of a coordinator without workers, as `lakeserve start` runs, but for its
    // endpoints: the statements run in its own session.
    let options = EngineOptions {
        extensions: server.extensions,
        codecs: server.codecs,
        metrics_address: None,
        mesh: None,
        cleanups: CleanupWait::Running,
    };
    run_engine(config, memory, options, async |engine: Engine| {
        let server = LocalServer::try_new(engine.app, engine.services)?;
        let mut session = Session {
            server: &server,
            format,
            input_format: args.input_format,
            scratch: scratch.path(),
            timing: std::io::stderr().is_terminal(),
            wrote_parquet: false,
        };
        let result = match statements {
            Some(statements) => session.script(&statements).await,
            None => shell::run_standard_input(&mut session).await,
        };
        let shutdown = server.shutdown().await;
        match (result, shutdown) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(e), Ok(())) => Err(e),
            (Ok(()), Err(e)) => Err(e),
            (Err(stmt_err), Err(shutdown_err)) => Err(format!(
                "{stmt_err}; also failed to commit buffered inserts at exit: {shutdown_err}"
            )
            .into()),
        }
    })
}

/// Adds the Iceberg REST catalogs of `--rest-catalog` to `config`, with the options that
/// `--catalog-option` gives them, and makes `--default-catalog` the catalog of names without one.
/// Each entry is read and checked as an entry of `catalog.list` in a configuration file is.
fn attach_catalogs(config: &mut Config, args: &LocalArgs) -> Result<(), Box<dyn Error>> {
    let catalogs = &mut config.app.catalog.list;
    let mut entries: Vec<(String, BTreeMap<String, String>)> = Vec::new();
    for spec in &args.rest_catalog {
        let Some((name, uri)) = spec.split_once('=') else {
            return Err(format!(
                "--rest-catalog takes NAME=URI, such as lake=https://catalog.example.com, not {spec}"
            )
            .into());
        };
        if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(format!(
                "--rest-catalog {spec}: a catalog's name has only letters, digits and '_'"
            )
            .into());
        }
        let taken = name.eq_ignore_ascii_case("system")
            || catalogs.iter().any(|c| c.name().eq_ignore_ascii_case(name))
            || entries.iter().any(|(n, _)| n.eq_ignore_ascii_case(name));
        if taken {
            return Err(format!("--rest-catalog {spec}: a catalog is named {name} already").into());
        }
        let entry = BTreeMap::from([
            ("type".to_string(), "iceberg_rest".to_string()),
            ("name".to_string(), name.to_string()),
            ("uri".to_string(), uri.to_string()),
        ]);
        entries.push((name.to_string(), entry));
    }
    for option in &args.catalog_option {
        let parsed = option
            .split_once('=')
            .and_then(|(key, value)| key.split_once('.').map(|(name, key)| (name, key, value)));
        let Some((name, key, value)) = parsed else {
            return Err(format!(
                "--catalog-option takes NAME.KEY=VALUE, such as lake.warehouse=analytics, not \
                 {option}"
            )
            .into());
        };
        let Some((_, entry)) = entries
            .iter_mut()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
        else {
            return Err(format!(
                "--catalog-option {option}: no --rest-catalog attaches a catalog named {name}"
            )
            .into());
        };
        if matches!(key, "type" | "name" | "uri") {
            return Err(format!(
                "--catalog-option {option}: --rest-catalog gives a catalog its {key}"
            )
            .into());
        }
        entry.insert(key.to_string(), value.to_string());
    }
    for (name, entry) in entries {
        let entry: serde_json::Map<String, serde_json::Value> = entry
            .into_iter()
            .map(|(key, value)| {
                let value = option_value(&key, value);
                (key, value)
            })
            .collect();
        let catalog: CatalogType = serde_json::from_value(serde_json::Value::Object(entry))
            .map_err(|e| format!("catalog {name}: {e}"))?;
        catalog
            .validate()
            .map_err(|e| format!("catalog {name}: {e}"))?;
        catalogs.push(catalog);
    }
    if let Some(name) = &args.default_catalog {
        let Some(catalog) = catalogs
            .iter()
            .find(|c| c.name().eq_ignore_ascii_case(name))
        else {
            let names: Vec<&str> = catalogs.iter().map(CatalogType::name).collect();
            return Err(format!(
                "--default-catalog {name}: there is no such catalog; there are {}",
                names.join(", ")
            )
            .into());
        };
        config.app.catalog.default_catalog = Some(catalog.name().to_string());
    }
    Ok(())
}

/// The keys of an `iceberg_rest` entry whose values are text, even when they look like numbers.
const TEXT_CATALOG_OPTIONS: [&str; 12] = [
    "type",
    "name",
    "uri",
    "warehouse",
    "prefix",
    "namespace_separator",
    "oauth_access_token",
    "bearer_access_token",
    "bearer_access_token_file",
    "sigv4_region",
    "sigv4_service",
    "warehouse_location",
];

/// The value of the option `key` of a catalog, given as `text`: a number or a boolean where text
/// reads as one, as the cache sizes and time limits are, and text otherwise.
fn option_value(key: &str, text: String) -> serde_json::Value {
    if TEXT_CATALOG_OPTIONS.contains(&key) {
        return serde_json::Value::String(text);
    }
    if let Ok(number) = text.parse::<u64>() {
        return number.into();
    }
    match text.as_str() {
        "true" => true.into(),
        "false" => false.into(),
        _ => serde_json::Value::String(text),
    }
}

/// Logs only errors unless `RUST_LOG` says otherwise. A server's warnings are about the host it
/// serves from, logged once as it starts: the huge pages a kernel grants, a host without a time
/// zone, the tasks a stopping session drops. A command would print them before its results on
/// every run, and a statement's own failure is the command's error, not a log line.
fn quiet_logs() {
    if std::env::var_os("RUST_LOG").is_none() {
        // SAFETY: the process has a single thread yet: nothing reads the environment at the same
        // time.
        unsafe { std::env::set_var("RUST_LOG", "error") };
    }
}

struct Session<'a> {
    server: &'a LocalServer,
    format: OutputFormat,
    input_format: Option<InputFormat>,
    scratch: &'a Path,
    /// Whether to tell how many rows each statement returned, and how long it took.
    timing: bool,
    /// Whether a statement wrote its rows as Parquet, which takes one result.
    wrote_parquet: bool,
}

impl Runner for Session<'_> {
    async fn run(&mut self, statement: String) -> Result<(), Box<dyn Error>> {
        self.run_statement(statement).await
    }
}

impl Session<'_> {
    /// Runs the statements of `sql`, and stops at the first that fails. Standard input is data,
    /// which is read only if a statement names [`STDIN_TABLE`].
    async fn script(&mut self, sql: &str) -> Result<(), Box<dyn Error>> {
        if shell::split_statements(sql)
            .iter()
            .any(|statement| statement.names(STDIN_TABLE))
        {
            self.attach_stdin().await?;
        }
        shell::run_script(self, sql).await
    }

    /// Runs `statement`, writing its rows to standard output as they arrive.
    async fn run_statement(&mut self, statement: String) -> Result<(), Box<dyn Error>> {
        let started = Instant::now();
        let mut output = Output::new(self.format);
        // A write that fails ends the statement as a message; whether standard output was
        // closed is kept beside it.
        let mut closed = false;
        let run = self.server.run(statement, |batch| {
            output.write(&batch).map_err(|e| {
                closed |= shell::is_broken_pipe(&*e);
                e.to_string()
            })
        });
        let result = tokio::select! {
            result = run => result.map_err(Into::into),
            _ = tokio::signal::ctrl_c() => Err::<(), Box<dyn Error>>("interrupted".into()),
        };
        if closed {
            return Err(Box::new(shell::OutputClosed));
        }
        result?;
        if output.has_parquet_rows() {
            if self.wrote_parquet {
                return Err("--format parquet writes the result of one statement".into());
            }
            self.wrote_parquet = true;
        }
        let rows = output.finish()?;
        if self.timing {
            shell::report_rows(rows, false, started.elapsed());
        }
        Ok(())
    }

    /// Copies standard input to a file of its own and makes it the temporary view
    /// [`STDIN_TABLE`], in the format that `--input-format` names or the data shows.
    async fn attach_stdin(&mut self) -> Result<(), Box<dyn Error>> {
        if std::io::stdin().is_terminal() {
            return Err(format!(
                "a statement reads `{STDIN_TABLE}`, but nothing is piped to standard input"
            )
            .into());
        }
        let path = self.scratch.join("stdin");
        {
            let mut file = std::fs::File::create(&path)?;
            std::io::copy(&mut std::io::stdin().lock(), &mut file)?;
            file.sync_all()?;
        }
        if std::fs::metadata(&path)?.len() == 0 {
            return Err(
                format!("a statement reads `{STDIN_TABLE}`, but standard input is empty").into(),
            );
        }
        let format = match self.input_format {
            Some(format) => format,
            None => sniff(&path)?,
        };
        let read = match format {
            InputFormat::Csv => "format => 'csv'",
            InputFormat::Tsv => "format => 'csv', sep => '\\t'",
            InputFormat::Json => "format => 'json'",
            InputFormat::Parquet => "format => 'parquet'",
        };
        let view = format!(
            "CREATE OR REPLACE TEMPORARY VIEW {STDIN_TABLE} AS SELECT * FROM read_files({}, {read})",
            sql_string(&path)?
        );
        self.server
            .run(view, |_| Ok(()))
            .await
            .map_err(|e| format!("cannot read standard input as {format:?}: {e}"))?;
        Ok(())
    }
}

/// The format of the data in `path`: Parquet by its magic number, newline-delimited JSON when its
/// first character opens an object, tab-separated values when its first line has tabs and no
/// commas, and comma-separated values otherwise.
fn sniff(path: &Path) -> Result<InputFormat, Box<dyn Error>> {
    let mut head = Vec::with_capacity(4096);
    std::fs::File::open(path)?
        .take(4096)
        .read_to_end(&mut head)?;
    if head.starts_with(b"PAR1") {
        return Ok(InputFormat::Parquet);
    }
    let text = String::from_utf8_lossy(&head);
    let text = text.trim_start_matches('\u{feff}').trim_start();
    if text.starts_with('{') {
        return Ok(InputFormat::Json);
    }
    if text.starts_with('[') {
        return Err("JSON on standard input must be newline-delimited: one object per line".into());
    }
    let first_line = text.lines().next().unwrap_or_default();
    if first_line.contains('\t') && !first_line.contains(',') {
        return Ok(InputFormat::Tsv);
    }
    Ok(InputFormat::Csv)
}

/// `path` as a SQL string literal.
fn sql_string(path: &Path) -> Result<String, Box<dyn Error>> {
    let path = start::path_string(path)?;
    Ok(format!(
        "'{}'",
        path.replace('\\', "\\\\").replace('\'', "\\'")
    ))
}

/// Where the rows of one statement go, in the session's format.
enum Output {
    /// Rows kept until the end, to size the table's columns.
    Table(Vec<RecordBatch>),
    Tsv(usize),
    Csv {
        rows: usize,
        header: bool,
    },
    Json(usize, Option<LineDelimitedWriter<std::io::Stdout>>),
    Parquet(usize, Option<ArrowWriter<std::io::Stdout>>),
}

impl Output {
    fn new(format: OutputFormat) -> Self {
        match format {
            OutputFormat::Table => Self::Table(Vec::new()),
            OutputFormat::Tsv => Self::Tsv(0),
            OutputFormat::Csv => Self::Csv {
                rows: 0,
                header: false,
            },
            OutputFormat::Json => Self::Json(0, None),
            OutputFormat::Parquet => Self::Parquet(0, None),
        }
    }

    fn write(&mut self, batch: &RecordBatch) -> Result<(), Box<dyn Error>> {
        match self {
            Self::Table(batches) => batches.push(batch.clone()),
            Self::Tsv(rows) => {
                *rows += write_text(batch, tsv_escape, '\t')?;
            }
            Self::Csv { rows, header } => {
                if !*header {
                    let names: Vec<String> = batch
                        .schema()
                        .fields()
                        .iter()
                        .map(|field| csv_quote(field.name()))
                        .collect();
                    writeln!(std::io::stdout().lock(), "{}", names.join(","))?;
                    *header = true;
                }
                *rows += write_text(batch, |value, out| out.push_str(&csv_quote(value)), ',')?;
            }
            Self::Json(rows, writer) => {
                let writer =
                    writer.get_or_insert_with(|| LineDelimitedWriter::new(std::io::stdout()));
                writer.write(batch)?;
                *rows += batch.num_rows();
            }
            Self::Parquet(rows, writer) => {
                if writer.is_none() {
                    *writer = Some(ArrowWriter::try_new(
                        std::io::stdout(),
                        batch.schema(),
                        None,
                    )?);
                }
                if let Some(writer) = writer {
                    writer.write(batch)?;
                }
                *rows += batch.num_rows();
            }
        }
        Ok(())
    }

    fn has_parquet_rows(&self) -> bool {
        matches!(self, Self::Parquet(_, Some(_)))
    }

    /// Ends the output of the statement, and returns how many rows it had.
    fn finish(self) -> Result<usize, Box<dyn Error>> {
        Ok(match self {
            Self::Table(batches) => print_table(&batches)?,
            Self::Tsv(rows) | Self::Csv { rows, .. } => rows,
            Self::Json(rows, writer) => {
                if let Some(mut writer) = writer {
                    writer.finish()?;
                }
                rows
            }
            Self::Parquet(rows, writer) => {
                if let Some(writer) = writer {
                    writer.close()?;
                }
                rows
            }
        })
    }
}

/// Writes the rows of `batch` as lines of values, each made text by `escape` and separated by
/// `separator`, with `NULL` for nulls; returns how many.
fn write_text(
    batch: &RecordBatch,
    escape: impl Fn(&str, &mut String),
    separator: char,
) -> Result<usize, Box<dyn Error>> {
    let options = FormatOptions::default();
    let formatters = batch
        .columns()
        .iter()
        .map(|column| ArrayFormatter::try_new(column.as_ref(), &options))
        .collect::<Result<Vec<_>, _>>()?;
    let mut out = std::io::stdout().lock();
    let mut line = String::new();
    let mut value = String::new();
    for row in 0..batch.num_rows() {
        line.clear();
        for (index, (column, formatter)) in batch.columns().iter().zip(&formatters).enumerate() {
            if index > 0 {
                line.push(separator);
            }
            if column.is_null(row) {
                line.push_str("NULL");
            } else {
                value.clear();
                std::fmt::write(&mut value, format_args!("{}", formatter.value(row)))?;
                escape(&value, &mut line);
            }
        }
        line.push('\n');
        out.write_all(line.as_bytes())?;
    }
    Ok(batch.num_rows())
}

/// Appends `value` to `out` with backslash, tab, newline and carriage return escaped, as
/// tab-separated values escape them.
fn tsv_escape(value: &str, out: &mut String) {
    for c in value.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c => out.push(c),
        }
    }
}

/// `value` as a CSV field: quoted when it holds a comma, a quote or a line break.
fn csv_quote(value: &str) -> String {
    if value.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", value.replace('"', "\"\""))
    } else {
        value.to_string()
    }
}

/// Prints `batches` as one table, as `lakeserve client` does, and returns how many rows it has.
fn print_table(batches: &[RecordBatch]) -> Result<usize, Box<dyn Error>> {
    let Some(first) = batches.first() else {
        return Ok(0);
    };
    let columns: Vec<Column> = first
        .schema()
        .fields()
        .iter()
        .map(|field| Column {
            name: field.name().clone(),
            numeric: field.data_type().is_numeric()
                || matches!(
                    field.data_type(),
                    DataType::Decimal128(..) | DataType::Decimal256(..)
                ),
        })
        .collect();
    let options = FormatOptions::default().with_null("NULL");
    let mut rows = Vec::new();
    for batch in batches {
        let formatters = batch
            .columns()
            .iter()
            .map(|column| ArrayFormatter::try_new(column.as_ref(), &options))
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            rows.push(
                formatters
                    .iter()
                    .map(|f| f.value(row).to_string())
                    .collect(),
            );
        }
    }
    let count = rows.len();
    shell::print_table(&columns, rows)?;
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_options_are_numbers_where_they_read_as_numbers() {
        use serde_json::json;
        assert_eq!(option_value("request_timeout_secs", "30".into()), json!(30));
        assert_eq!(option_value("table_cache_size", "1000".into()), json!(1000));
        assert_eq!(option_value("something", "true".into()), json!(true));
        assert_eq!(option_value("warehouse", "1234".into()), json!("1234"));
        assert_eq!(option_value("sigv4_region", "true".into()), json!("true"));
        assert_eq!(
            option_value("table_cache_type", "global".into()),
            json!("global")
        );
    }

    #[test]
    fn values_are_escaped_for_their_format() {
        let mut out = String::new();
        tsv_escape("a\tb\nc\\d", &mut out);
        assert_eq!(out, "a\\tb\\nc\\\\d");
        assert_eq!(csv_quote("plain"), "plain");
        assert_eq!(csv_quote("a,b"), "\"a,b\"");
        assert_eq!(csv_quote("say \"hi\""), "\"say \"\"hi\"\"\"");
    }

    #[test]
    fn standard_input_formats_are_told_from_the_data() -> Result<(), Box<dyn Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("data");
        for (data, format) in [
            (&b"PAR1\x00\x00"[..], InputFormat::Parquet),
            (&b"{\"a\": 1}\n{\"a\": 2}\n"[..], InputFormat::Json),
            (&b"a\tb\n1\t2\n"[..], InputFormat::Tsv),
            (&b"a,b\n1,2\n"[..], InputFormat::Csv),
            (&b"name\tnote\nx\ty,z\n"[..], InputFormat::Tsv),
        ] {
            std::fs::write(&path, data)?;
            assert_eq!(sniff(&path)?, format, "{}", String::from_utf8_lossy(data));
        }
        std::fs::write(&path, b"[{\"a\": 1}]")?;
        assert!(sniff(&path).is_err());
        Ok(())
    }
}
