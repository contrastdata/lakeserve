//! The command line: the role, its addresses and identity, and the configuration file. Everything
//! else is configuration (`crate::config::Config`).

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::{Parser, Subcommand};
use lakeserve_spark_connect::http::allowed_host;

#[derive(Parser)]
#[command(
    version,
    name = "lakeserve",
    about = "Low-latency SQL serving over Iceberg tables"
)]
pub(crate) struct Cli {
    /// A TOML file of configuration, which environment variables override.
    #[arg(long, global = true)]
    pub config: Option<PathBuf>,
    #[command(subcommand)]
    pub role: Role,
}

#[derive(Subcommand)]
pub(crate) enum Role {
    /// Run the coordinator, which serves Spark Connect clients.
    Coordinator(CoordinatorArgs),
    /// Run a worker, which runs stage tasks for its coordinators.
    Worker(WorkerArgs),
    /// Run a coordinator without workers as a local database, with its data in one directory, and
    /// serve the web UI.
    Start(StartArgs),
    /// Run `lakeserve start` as a service of the current user, now and at every login: a launchd
    /// agent on macOS, a systemd user unit on Linux.
    Install(StartArgs),
    /// Stop the service that `lakeserve install` set up, and remove it.
    Uninstall,
    /// Run SQL against a server's HTTP endpoint: the statements of standard input, one per `;`,
    /// or `--query`. Prints tables to a terminal and tab-separated rows otherwise.
    Client(ClientArgs),
    /// Run SQL in this process, without a server, and exit: over files, such as
    /// `SELECT * FROM 'data/*.parquet'`, data piped to standard input as the table `stdin`, and
    /// Iceberg tables.
    Local(LocalArgs),
    /// Write a password file for `coordinator --password-file`, with the password of
    /// `LAKESERVE_PASSWORD` or one asked for on the terminal.
    Password(PasswordArgs),
}

#[derive(clap::Args)]
pub(crate) struct CoordinatorArgs {
    /// Where the Spark Connect endpoint listens.
    #[arg(long, default_value = "127.0.0.1:15002")]
    pub address: SocketAddr,
    /// Serve Prometheus metrics at `/metrics` on this address.
    #[arg(long)]
    pub metrics_address: Option<SocketAddr>,
    /// Where workers connect to the coordinator. Workers are used only with a mesh secret.
    #[arg(long, default_value = "0.0.0.0:15010")]
    pub mesh_address: SocketAddr,
    /// A file holding the secret that the coordinator and its workers share.
    #[arg(long)]
    pub mesh_secret_file: Option<PathBuf>,
    /// Serve the web UI and the HTTP query endpoint (`POST /v1/query`) on this address.
    #[arg(long)]
    pub http_address: Option<SocketAddr>,
    /// A host name that HTTP requests may give in `Host` besides IP addresses and `localhost`,
    /// such as the DNS name that reaches the server; repeat it for several, or give `*` for any.
    #[arg(long, value_name = "NAME", value_parser = allowed_host)]
    pub http_allowed_host: Vec<String>,
    /// A file holding the password that clients must present, as `lakeserve password` writes it.
    /// Required when `--address` or `--http-address` is not a loopback address, unless
    /// `--no-password` is given.
    #[arg(long)]
    pub password_file: Option<PathBuf>,
    /// Accept clients without a password on addresses beyond this host; use only behind an
    /// authenticating proxy or on a trusted network.
    #[arg(long, conflicts_with = "password_file")]
    pub no_password: bool,
    /// Serve the PostgreSQL endpoint on this address, for `psql`, PostgreSQL drivers and BI
    /// tools.
    #[arg(long)]
    pub pg_address: Option<SocketAddr>,
    #[command(flatten)]
    pub pg_tls: PgTlsArgs,
}

/// TLS for the PostgreSQL endpoint, which clients ask for with `sslmode`.
#[derive(clap::Args, Clone, Default)]
pub(crate) struct PgTlsArgs {
    /// A PEM file of the certificate chain that the PostgreSQL endpoint offers for TLS.
    #[arg(long, requires = "pg_tls_key", value_name = "FILE")]
    pub pg_tls_cert: Option<PathBuf>,
    /// A PEM file of the private key of `--pg-tls-cert`.
    #[arg(long, requires = "pg_tls_cert", value_name = "FILE")]
    pub pg_tls_key: Option<PathBuf>,
}

#[derive(clap::Args)]
pub(crate) struct PasswordArgs {
    /// The file to write, which must not exist yet.
    #[arg(long)]
    pub file: PathBuf,
}

#[derive(clap::Args)]
pub(crate) struct ClientArgs {
    /// The address of the server's HTTP endpoint.
    #[arg(long, default_value = "127.0.0.1:15080")]
    pub host: String,
    /// Run this statement and exit.
    #[arg(long, short)]
    pub query: Option<String>,
}

#[derive(clap::Args)]
pub(crate) struct LocalArgs {
    /// Run these statements, separated by `;`. Standard input is then data, which statements
    /// read as the table `stdin`.
    #[arg(long, short)]
    pub query: Option<String>,
    /// Run the statements of this file. Standard input is then data, as with `--query`.
    #[arg(long, short, conflicts_with = "query")]
    pub file: Option<PathBuf>,
    /// How results are written. Defaults to a table on a terminal and tab-separated rows
    /// otherwise.
    #[arg(long, value_enum)]
    pub format: Option<OutputFormat>,
    /// The format of the data on standard input. Defaults to what the data looks like: Parquet,
    /// newline-delimited JSON, tab-separated or comma-separated values with a header.
    #[arg(long, value_enum)]
    pub input_format: Option<InputFormat>,
    /// Keep tables in the warehouse of this directory, as `lakeserve start --data-dir` does, such
    /// as `~/.lakeserve`. Without it, the tables that statements create last until the command
    /// ends.
    #[arg(long)]
    pub data_dir: Option<PathBuf>,
    /// Attach the Iceberg REST catalog at URI as the catalog NAME, whose tables statements name
    /// `NAME.namespace.table`; repeat it for several.
    #[arg(long, value_name = "NAME=URI")]
    pub rest_catalog: Vec<String>,
    /// Set an option of a catalog that `--rest-catalog` attaches, such as `lake.warehouse=analytics`
    /// or `lake.bearer_access_token_file=/path/to/token`: the keys of an `iceberg_rest` entry in
    /// `catalog.list`. Repeat it for several.
    #[arg(long, value_name = "NAME.KEY=VALUE")]
    pub catalog_option: Vec<String>,
    /// The catalog of table names without one, such as a catalog that `--rest-catalog` attaches.
    /// Defaults to `local`.
    #[arg(long, value_name = "NAME")]
    pub default_catalog: Option<String>,
}

/// How `lakeserve local` writes results.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub(crate) enum OutputFormat {
    /// A table with a header, for a terminal.
    Table,
    /// Tab-separated values without a header; tabs, newlines and backslashes in values are
    /// escaped with a backslash.
    Tsv,
    /// Comma-separated values with a header.
    Csv,
    /// One JSON object per row and line.
    Json,
    /// A Parquet file, of one statement's result.
    Parquet,
}

/// The format of the data that `lakeserve local` reads from standard input.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub(crate) enum InputFormat {
    /// Comma-separated values with a header.
    Csv,
    /// Tab-separated values with a header.
    Tsv,
    /// Newline-delimited JSON.
    Json,
    Parquet,
}

#[derive(clap::Args)]
pub(crate) struct StartArgs {
    /// The directory of the server's data: the block cache, spill files and the password.
    /// Defaults to `~/.lakeserve`. Listening beyond this host needs a password, which the server
    /// asks for once (or takes from `LAKESERVE_PASSWORD`) and keeps in `password` there.
    #[arg(long)]
    pub data_dir: Option<PathBuf>,
    /// Where the Spark Connect endpoint listens.
    #[arg(long, default_value = "127.0.0.1:15002")]
    pub address: SocketAddr,
    /// Where the web UI and the HTTP query endpoint listen.
    #[arg(long, default_value = "127.0.0.1:15080")]
    pub http_address: SocketAddr,
    /// Where the PostgreSQL endpoint listens.
    #[arg(long, default_value = "127.0.0.1:15432")]
    pub pg_address: SocketAddr,
    #[command(flatten)]
    pub pg_tls: PgTlsArgs,
    /// A host name that HTTP requests may give in `Host` besides IP addresses and `localhost`,
    /// such as the DNS name that reaches the server; repeat it for several, or give `*` for any.
    #[arg(long, value_name = "NAME", value_parser = allowed_host)]
    pub http_allowed_host: Vec<String>,
    /// Serve Prometheus metrics at `/metrics` on this address.
    #[arg(long)]
    pub metrics_address: Option<SocketAddr>,
}

#[derive(clap::Args)]
pub(crate) struct WorkerArgs {
    /// The mesh address of a coordinator; repeat it, or separate addresses with commas, to serve
    /// several coordinators.
    #[arg(long, required = true, value_delimiter = ',')]
    pub coordinator: Vec<String>,
    /// A file holding the secret that the coordinator and its workers share.
    #[arg(long)]
    pub mesh_secret_file: PathBuf,
    /// The worker's name, unique in the cluster. Defaults to the host name.
    #[arg(long)]
    pub id: Option<String>,
    /// Where other workers connect to this one to read the exchanges it produces.
    #[arg(long, default_value = "0.0.0.0:15011")]
    pub mesh_address: SocketAddr,
    /// Serve Prometheus metrics at `/metrics` on this address.
    #[arg(long)]
    pub metrics_address: Option<SocketAddr>,
}

#[cfg(test)]
#[expect(clippy::panic)]
mod tests {
    use super::*;

    fn allowed_hosts(args: &[&str]) -> Result<Vec<String>, String> {
        let cli = Cli::try_parse_from(args).map_err(|e| e.to_string())?;
        match cli.role {
            Role::Coordinator(args) => Ok(args.http_allowed_host),
            Role::Start(args) | Role::Install(args) => Ok(args.http_allowed_host),
            _ => panic!("not a command that serves HTTP"),
        }
    }

    #[test]
    fn allowed_hosts_are_host_names_compared_in_lower_case() {
        assert_eq!(
            allowed_hosts(&[
                "lakeserve",
                "coordinator",
                "--http-allowed-host",
                "Lakeserve.Example.com.",
                "--http-allowed-host",
                "*",
            ]),
            Ok(vec!["lakeserve.example.com".to_string(), "*".to_string()])
        );
        for command in ["coordinator", "start", "install"] {
            let Err(error) = allowed_hosts(&[
                "lakeserve",
                command,
                "--http-allowed-host",
                "https://lakeserve.example.com",
            ]) else {
                panic!("{command} accepted a URL as a host");
            };
            assert!(
                error.contains("https://lakeserve.example.com is not a host name"),
                "{command}: {error}"
            );
        }
    }
}
