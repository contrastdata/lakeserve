//! `lakeserve start`: a coordinator without workers as a local database, with its data in one
//! directory, its tables in Iceberg there, and the web UI on a local address.

use std::error::Error;
use std::io::IsTerminal;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use lakeserve_spark_connect::auth::{Password, write_password_files};

use crate::cli::{CoordinatorArgs, StartArgs};
use crate::config::Config;
use crate::{coordinator, os};

/// The size of the block cache of a local database, which caches objects of S3 tables only: a
/// laptop's disk is shared with everything else on it.
const LOCAL_BLOCK_CACHE_BYTES: u64 = 10 << 30;

/// The share of the machine's memory that a local database uses: half, where a server takes
/// most of its node, as a laptop's memory is shared with everything else on it.
const LOCAL_MEMORY_FRACTION: &str = "0.5";

/// The catalog of a local database: Iceberg tables in `warehouse` under the data directory.
const CATALOG: &str = "local";

/// The table property that new tables of the local catalog set, so that the server maintains
/// them.
const MAINTAINED: &str = lakeserve_maintenance::MAINTAINED_PROPERTY;

/// The database that sessions start in, which exists from the first start.
const DEFAULT_DATABASE: &str = "default";

/// The variable that gives the password non-interactively.
pub(crate) const PASSWORD_VARIABLE: &str = "LAKESERVE_PASSWORD";

pub(crate) fn run(
    file: Option<&Path>,
    memory: u64,
    args: StartArgs,
    server: crate::Server,
) -> Result<(), Box<dyn Error>> {
    let data = data_dir(args.data_dir.clone())?;
    let cache = data.join("cache");
    let warehouse = create_warehouse(&data)?;
    std::fs::create_dir_all(&cache)?;
    let password_file = ensure_password(&data, &args)?;
    let [list, default] = local_catalog(&warehouse)?;
    // Only clients on this host may make the server fetch URLs, as they could themselves.
    let local_only = listens_locally(&args);
    let defaults = [
        ("block_cache.disk.path", path_string(&cache)?),
        ("block_cache.disk.size", LOCAL_BLOCK_CACHE_BYTES.to_string()),
        ("memory.fraction", LOCAL_MEMORY_FRACTION.to_string()),
        ("maintenance.enabled", true.to_string()),
        list,
        default,
        ("runtime.read_http_urls", local_only.to_string()),
    ];
    let config = Config::load(file, &defaults)?;
    eprintln!(
        "Lakeserve: data in {}{}\n  web UI         http://{}\n  Spark Connect  sc://{}\n  Postgres       postgres://{}/{DEFAULT_DATABASE}",
        data.display(),
        if password_file.is_some() {
            ", with a password"
        } else {
            ""
        },
        args.http_address,
        args.address,
        args.pg_address
    );
    coordinator::run(
        config,
        memory,
        CoordinatorArgs {
            address: args.address,
            metrics_address: None,
            mesh_address: SocketAddr::from((Ipv4Addr::UNSPECIFIED, 15010)),
            mesh_secret_file: None,
            http_address: Some(args.http_address),
            http_allowed_host: args.http_allowed_host,
            password_file,
            no_password: false,
            pg_address: Some(args.pg_address),
            pg_tls: args.pg_tls,
        },
        server,
    )
}

/// The settings of a local database's catalog, `local`, with its tables in `warehouse`, which
/// sessions start in.
pub(crate) fn local_catalog(
    warehouse: &Path,
) -> Result<[(&'static str, String); 2], Box<dyn Error>> {
    Ok([
        (
            "catalog.list",
            format!(
                "[{{name={CATALOG:?}, type=\"iceberg_local\", warehouse={:?}, \
                 table_defaults={{{MAINTAINED:?}=\"true\"}}}}]",
                path_string(warehouse)?
            ),
        ),
        ("catalog.default_catalog", CATALOG.to_string()),
    ])
}

/// Creates `warehouse` in `data`, the warehouse of the local catalog, with its default
/// database in the directory where the catalog looks for it, and returns its path. A data
/// directory whose path the catalog cannot keep tables in fails before anything is created.
pub(crate) fn create_warehouse(data: &Path) -> Result<PathBuf, Box<dyn Error>> {
    std::fs::create_dir_all(default_database_dir(data)?)?;
    Ok(data.join("warehouse"))
}

/// The directory where the local catalog of `data` looks for its default database, or an error
/// for a data directory whose path the catalog cannot keep tables in.
pub(crate) fn default_database_dir(data: &Path) -> Result<PathBuf, Box<dyn Error>> {
    let url = lakeserve_common_datafusion::utils::object_path::local_directory_url(
        &std::path::absolute(data.join("warehouse"))?,
    )
    .map_err(|e| {
        format!(
            "the data directory {} cannot hold tables: {e}; choose another directory with --data-dir",
            data.display()
        )
    })?;
    let default = lakeserve_common_datafusion::utils::object_path::file_url_to_local_path(
        &url.join(&format!("{DEFAULT_DATABASE}/"))?,
    )?;
    Ok(default)
}

/// The data directory: `dir`, or `~/.lakeserve`.
pub(crate) fn data_dir(dir: Option<PathBuf>) -> Result<PathBuf, Box<dyn Error>> {
    if let Some(dir) = dir {
        return Ok(dir);
    }
    let home = std::env::var_os("HOME").ok_or("HOME is not set: pass --data-dir")?;
    Ok(PathBuf::from(home).join(".lakeserve"))
}

/// Whether every endpoint of the server listens on a loopback address.
fn listens_locally(args: &StartArgs) -> bool {
    [args.address, args.http_address, args.pg_address]
        .into_iter()
        .all(coordinator::is_loopback)
}

/// The file of the server's password, if it has one: the data directory's `password`, which
/// is created when the server listens beyond this host and has none, from `LAKESERVE_PASSWORD` or
/// by asking on the terminal.
pub(crate) fn ensure_password(
    data: &Path,
    args: &StartArgs,
) -> Result<Option<PathBuf>, Box<dyn Error>> {
    let file = data.join("password");
    if file.exists() {
        return Ok(Some(file));
    }
    if listens_locally(args) {
        return Ok(None);
    }
    std::fs::create_dir_all(data)?;
    create_password_file(
        &file,
        "Lakeserve listens beyond this host, so it needs a password.",
    )?;
    Ok(Some(file))
}

/// Writes a new password to `file`, and its SCRAM-SHA-256 verifier for PostgreSQL clients to
/// `<file>.scram`, both readable by their owner only, as `--password-file` reads them: the
/// password of `LAKESERVE_PASSWORD`, or else one asked for twice on the terminal after `reason`.
/// An existing file is left as it is, and is an error.
pub(crate) fn create_password_file(file: &Path, reason: &str) -> Result<(), Box<dyn Error>> {
    let plain = match std::env::var(PASSWORD_VARIABLE) {
        Ok(plain) => plain,
        Err(_) if std::io::stdin().is_terminal() => {
            eprintln!("{reason}");
            let plain = os::read_hidden("Password: ")?;
            if os::read_hidden("Password again: ")? != plain {
                return Err("the passwords differ".into());
            }
            plain
        }
        Err(_) => {
            return Err(format!(
                "a password is needed: set {PASSWORD_VARIABLE}, or run on a terminal to be asked \
                 for one"
            )
            .into());
        }
    };
    if plain.is_empty() {
        return Err("the password is empty".into());
    }
    write_password_files(file, &Password::new(&plain)?)?;
    Ok(())
}

pub(crate) fn path_string(path: &Path) -> Result<String, Box<dyn Error>> {
    Ok(path
        .to_str()
        .ok_or_else(|| format!("the path {} is not UTF-8", path.display()))?
        .to_string())
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// A path under the OS temporary directory that does not exist.
    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "lakeserve-test-start-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn the_default_database_is_created_in_the_warehouse_of_the_data_directory() {
        let data = scratch("my data");
        assert_eq!(create_warehouse(&data).unwrap(), data.join("warehouse"));
        assert!(data.join("warehouse").join(DEFAULT_DATABASE).is_dir());
        assert!(
            !Path::new(&data.to_string_lossy().replace(' ', "%20")).exists(),
            "{}",
            data.display()
        );
        std::fs::remove_dir_all(&data).unwrap();
    }

    #[test]
    fn a_data_directory_that_cannot_hold_tables_is_refused_before_anything_is_created() {
        for (name, character) in [("caf\u{e9}", "'\u{e9}'"), ("100%", "'%'")] {
            let data = scratch(name);
            let error = create_warehouse(&data).unwrap_err().to_string();
            assert!(error.contains(character), "{error}");
            assert!(error.contains("--data-dir"), "{error}");
            assert!(!data.exists());
        }
    }
}
