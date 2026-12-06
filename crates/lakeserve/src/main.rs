//! The Lakeserve server binary. One binary runs every role.

mod background;
mod banner;
mod budget;
mod cli;
mod client;
mod config;
mod coordinator;
mod governor;
mod huge_pages;
mod local;
mod metadata;
mod metrics;
mod node;
mod os;
mod page_tuner;
mod service;
mod shell;
mod spill;
mod start;
mod worker;

use std::error::Error;
use std::process::ExitCode;

use clap::Parser;
use log::error;

use crate::cli::{Cli, Role};
use crate::config::Config;

/// Every allocation counts toward the server's memory, and toward the query whose work allocates
/// it, at the cost of a few thread-local updates: see `lakeserve_memory`.
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: lakeserve_memory::TrackingAllocator<lakeserve_memory::mimalloc::MiMalloc> =
    lakeserve_memory::TrackingAllocator::new(
        lakeserve_memory::mimalloc::MiMalloc,
        &lakeserve_memory::SERVER,
    );

#[cfg(not(feature = "mimalloc"))]
#[global_allocator]
static GLOBAL: lakeserve_memory::TrackingAllocator<std::alloc::System> =
    lakeserve_memory::TrackingAllocator::new(std::alloc::System, &lakeserve_memory::SERVER);

/// Freed memory leaves the process after 500 ms rather than mimalloc's 1-4 s, which keeps
/// gigabytes of slack out of a busy worker, and the memory governor's thread returns it rather
/// than the threads that run queries. A shorter delay returns memory the next query allocates
/// again, which it then faults back in.
///
/// Each thread collects its own heap every 1 000 allocations that miss its free lists rather than
/// mimalloc's 10 000: only the thread that allocated from a page can free it once other threads
/// emptied it (see `lakeserve_memory::mimalloc::collect_thread_heaps_every`).
///
/// mimalloc asks for no transparent huge pages until a server applies `memory.huge_pages` (see
/// `huge_pages`), so that what it maps before that keeps to the setting.
///
/// `MIMALLOC_PURGE_DELAY`, `MIMALLOC_GENERIC_COLLECT` and `MIMALLOC_ALLOW_THP` in the
/// environment override these.
#[cfg(feature = "mimalloc")]
fn configure_allocator() {
    if std::env::var_os("MIMALLOC_ALLOW_THP").is_none() {
        lakeserve_memory::mimalloc::set_transparent_huge_pages(false);
    }
    if std::env::var_os("MIMALLOC_PURGE_DELAY").is_none() {
        lakeserve_memory::mimalloc::set_purge_delay(500);
    }
    if std::env::var_os("MIMALLOC_GENERIC_COLLECT").is_none() {
        lakeserve_memory::mimalloc::collect_thread_heaps_every(1000);
    }
}

/// What a coordinator or a worker has unless its configuration says otherwise: a block cache
/// beside its spill files ([`lakeserve_storage::AUTO_DISK_PATH`]). Uncached, a scan reads the
/// same objects again for each query, in requests of its own, so repeated queries fetch several
/// times the bytes a cache on the local disk would. `block_cache.disk.path = ""` turns it off.
fn server_defaults() -> [(&'static str, String); 1] {
    [(
        "block_cache.disk.path",
        lakeserve_storage::AUTO_DISK_PATH.to_string(),
    )]
}

fn run(cli: Cli) -> Result<(), Box<dyn Error>> {
    let file = cli.config.as_deref();
    let memory = os::memory_bytes();
    match cli.role {
        Role::Coordinator(args) => {
            let config = Config::load(file, &server_defaults())?;
            coordinator::run(config, memory, args)
        }
        Role::Worker(args) => {
            let config = Config::load(file, &server_defaults())?;
            worker::run(config, memory, args)
        }
        Role::Start(args) => start::run(file, memory, args),
        Role::Install(args) => service::install(file, args),
        Role::Uninstall => service::uninstall(),
        Role::Client(args) => client::run(args),
        Role::Local(args) => local::run(file, memory, args),
        Role::Password(args) => start::create_password_file(
            &args.file,
            "The password that clients of the coordinator must present.",
        ),
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    // A local command's failure goes to standard error once, not also as a server's log line.
    let local = matches!(cli.role, Role::Local(_));
    #[cfg(feature = "mimalloc")]
    configure_allocator();
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        // `lakeserve local ... | head`: the reader has what it wanted.
        Err(e) if e.is::<shell::OutputClosed>() => ExitCode::SUCCESS,
        Err(e) => {
            if !local {
                error!("{e}");
            }
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
