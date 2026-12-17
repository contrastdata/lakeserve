//! How long a worker takes to read the blocks another worker's cache holds, over a real loopback
//! mesh, with each side on the runtimes a node gives it: the mesh's own threads, and the I/O
//! runtime that serves and fetches blocks. Each side's threads are pinned to its own cores, as a
//! node's are, and burner threads can keep those cores busy, as queries do.
//!
//! ```text
//! cargo test --release -p lakeserve-distributed --lib peer_read_bench -- --ignored --nocapture
//! ```
//!
//! `PEER_BENCH_*` variables change its shape: `BYTES` per read, `READS`, `CONCURRENCY` (reads in
//! flight), `CONNECTIONS` (to the owner, 8 by default as in a worker), `BURN` (burner threads per
//! side), `MESH_THREADS`, `IO_THREADS`, `SERVING_THREADS` (the owner's, which serve reads; 4 as in
//! a worker, 0 to serve on its I/O threads), `OWNER_CPUS` and `READER_CPUS` (as `first-last`), and
//! `FDS`, the descriptors the process's table is grown to hold first (4096 by default, as a server
//! reserves; 0 to grow it as connections open). How the threads are scheduled: `SLICE_US`, a time
//! slice the mesh, I/O and serving threads ask for (EEVDF, Linux 6.12 on); `NICE`, their nice value
//! (below 0 takes `CAP_SYS_NICE`); `BURN_NICE`, the burners' nice value; and `BURN_IDLE=1` or
//! `BURN_BATCH=1`, the burners under `SCHED_IDLE` or `SCHED_BATCH`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use lakeserve_mesh::proto::{OwnedRange, Peer};
use lakeserve_storage::{BlockCacheConfig, BlockCacheDiskConfig, PeerRead, PeerReads};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use tokio::runtime::Runtime;

use super::*;

fn env(name: &str, default: usize) -> usize {
    std::env::var(format!("PEER_BENCH_{name}"))
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// The cores `first-last` named by `PEER_BENCH_{name}`, or `default`.
fn cpus(name: &str, default: (usize, usize)) -> Vec<usize> {
    let (first, last) = std::env::var(format!("PEER_BENCH_{name}"))
        .ok()
        .and_then(|v| {
            let (a, b) = v.split_once('-')?;
            Some((a.parse().ok()?, b.parse().ok()?))
        })
        .unwrap_or(default);
    (first..=last).collect()
}

#[expect(unsafe_code, reason = "sched_setaffinity pins the calling thread")]
fn pin(cpus: &[usize]) {
    // SAFETY: a zeroed cpu_set_t is empty, CPU_SET writes within it, and sched_setaffinity reads
    // it for the calling thread only.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        for &cpu in cpus {
            libc::CPU_SET(cpu, &mut set);
        }
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
    }
}

/// The size of `struct sched_attr` as Linux 4.13 on read it.
#[repr(C)]
struct SchedAttr {
    size: u32,
    policy: u32,
    flags: u64,
    nice: i32,
    priority: u32,
    runtime: u64,
    deadline: u64,
    period: u64,
    util_min: u32,
    util_max: u32,
}

/// Asks for `slice_us` microseconds of time slice for the calling thread, under `SCHED_OTHER`.
#[expect(
    unsafe_code,
    reason = "sched_setattr reads the attributes of the calling thread"
)]
fn ask_slice(slice_us: usize) {
    let attr = SchedAttr {
        size: std::mem::size_of::<SchedAttr>() as u32,
        policy: libc::SCHED_OTHER as u32,
        flags: 0,
        nice: 0,
        priority: 0,
        runtime: slice_us as u64 * 1000,
        deadline: 0,
        period: 0,
        util_min: 0,
        util_max: 0,
    };
    // SAFETY: `attr` is a valid sched_attr of the size it declares, for the calling thread (0).
    let result = unsafe { libc::syscall(libc::SYS_sched_setattr, 0, &attr, 0) };
    assert_eq!(
        result,
        0,
        "sched_setattr: {}",
        std::io::Error::last_os_error()
    );
}

/// Lowers the calling thread's priority: nice `nice`, or `SCHED_IDLE` if `idle`.
/// A signed `PEER_BENCH_{name}`, or 0.
fn signed(name: &str) -> i32 {
    std::env::var(format!("PEER_BENCH_{name}"))
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

/// Sets the calling thread's nice value, if not 0.
#[expect(unsafe_code, reason = "setpriority changes the calling thread")]
fn nice(nice: i32) {
    if nice != 0 {
        // SAFETY: the thread id makes setpriority act on the calling thread alone.
        let result = unsafe {
            let tid = libc::syscall(libc::SYS_gettid) as libc::id_t;
            libc::setpriority(libc::PRIO_PROCESS, tid, nice)
        };
        assert_eq!(
            result,
            0,
            "setpriority: {}",
            std::io::Error::last_os_error()
        );
    }
}

/// Puts the calling thread under `policy`.
#[expect(unsafe_code, reason = "sched_setscheduler changes the calling thread")]
fn policy(policy: libc::c_int) {
    let param = libc::sched_param { sched_priority: 0 };
    // SAFETY: acts on the calling thread only, with a valid sched_param.
    let result = unsafe { libc::sched_setscheduler(0, policy, &param) };
    assert_eq!(
        result,
        0,
        "sched_setscheduler: {}",
        std::io::Error::last_os_error()
    );
}

/// Lowers a burner thread's priority as `PEER_BENCH_BURN_*` say.
fn lower() {
    if env("BURN_IDLE", 0) == 1 {
        policy(libc::SCHED_IDLE);
    } else if env("BURN_BATCH", 0) == 1 {
        policy(libc::SCHED_BATCH);
    }
    nice(signed("BURN_NICE"));
}

fn runtime(name: &str, threads: usize, cpus: &[usize]) -> Runtime {
    let cpus = cpus.to_vec();
    let (slice_us, raised) = (env("SLICE_US", 0), signed("NICE"));
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads.max(1))
        .thread_name(name)
        .on_thread_start(move || {
            pin(&cpus);
            if slice_us > 0 {
                ask_slice(slice_us);
            }
            nice(raised);
        })
        .enable_all()
        .build()
        .unwrap()
}

/// Threads that keep `cpus` busy until `stop`.
fn burn(
    threads: usize,
    cpus: &[usize],
    stop: &Arc<AtomicBool>,
) -> Vec<std::thread::JoinHandle<()>> {
    (0..threads)
        .map(|_| {
            let (cpus, stop) = (cpus.to_vec(), Arc::clone(stop));
            std::thread::spawn(move || {
                pin(&cpus);
                lower();
                let mut x = 1u64;
                while !stop.load(Ordering::Relaxed) {
                    for _ in 0..10_000 {
                        x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
                    }
                    std::hint::black_box(x);
                }
            })
        })
        .collect()
}

fn percentile(sorted: &[Duration], p: f64) -> f64 {
    let i = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[i].as_secs_f64() * 1e3
}

fn report(what: &str, mut times: Vec<Duration>) {
    times.sort();
    println!(
        "{what:>8}: p50 {:.3} ms  p90 {:.3}  p99 {:.3}  max {:.3}",
        percentile(&times, 0.5),
        percentile(&times, 0.9),
        percentile(&times, 0.99),
        percentile(&times, 1.0),
    );
}

#[test]
#[ignore = "a benchmark"]
fn peer_read_bench() {
    let bytes = env("BYTES", 1 << 20) as u64;
    let reads = env("READS", 2000);
    let concurrency = env("CONCURRENCY", 4).max(1);
    let burners = env("BURN", 0);
    let mesh_threads = env("MESH_THREADS", 8);
    let io_threads = env("IO_THREADS", 7);
    let owner_cpus = cpus("OWNER_CPUS", (0, 6));
    let reader_cpus = cpus("READER_CPUS", (7, 13));
    let file_bytes: u64 = 256 << 20;
    // Grows the table of file descriptors before any connection opens, as servers do as they
    // start: growing it later waits for a grace period of RCU, which a first read would pay.
    let fds = env("FDS", 4096);
    if fds > 0 {
        let start = Instant::now();
        // SAFETY: duplicates standard error to an unused descriptor and closes it again.
        unsafe {
            libc::dup2(2, fds as i32 - 1);
            libc::close(fds as i32 - 1);
        }
        println!("descriptor table grown to {fds} in {:.2?}", start.elapsed());
    }

    let owner_mesh = runtime("owner-mesh", mesh_threads, &owner_cpus);
    let owner_io = runtime("owner-io", io_threads, &owner_cpus);
    let serving_threads = env("SERVING_THREADS", 4);
    let connections = env("CONNECTIONS", 8);
    let owner_serving = runtime("owner-serve", serving_threads, &owner_cpus);
    let reader_mesh = runtime("reader-mesh", mesh_threads, &reader_cpus);
    let reader_io = runtime("reader-io", io_threads, &reader_cpus);

    // The owner: a disk block cache over a store of one file, serving its peers.
    let objects = Arc::new(InMemory::new());
    let path = Path::from("t/0.parquet");
    let data: Vec<u8> = (0..file_bytes).map(|i| (i % 251) as u8).collect();
    let dir = tempfile::tempdir().unwrap();
    let (address, store, cache) = owner_mesh.block_on(async {
        objects.put(&path, PutPayload::from(data)).await.unwrap();
        let config = BlockCacheConfig {
            disk: BlockCacheDiskConfig {
                path: Some(dir.path().display().to_string()),
                ..Default::default()
            },
            ..Default::default()
        };
        let cache =
            Arc::new(BlockCache::try_new(&config, None, owner_io.handle().clone()).unwrap());
        if serving_threads > 0 {
            cache.serve_peers_on(owner_serving.handle().clone());
        }
        let url = url::Url::parse("memory://bucket").unwrap();
        let store = cache.serve(Arc::clone(&objects) as Arc<dyn ObjectStore>, &url);
        let listener = bind_listener("127.0.0.1:0".parse().unwrap(), owner_mesh.handle())
            .await
            .unwrap();
        let address = listener.local_addr().unwrap().to_string();
        owner_mesh.spawn(serve_peers(
            listener,
            Secret::new(&[7; 32]),
            owner_mesh.handle().clone(),
            PeerServices {
                exchanges: Arc::default(),
                runtime_filters: Arc::default(),
                blocks: Some(BlockServer::new(Arc::clone(&cache), Arc::default())),
            },
        ));
        (address, store, cache)
    });
    // The owner holds the whole file: it reads it through its cache, then waits for the writes.
    owner_io.block_on(async {
        let mut start = 0;
        while start < file_bytes {
            let end = (start + (8 << 20)).min(file_bytes);
            store.get_range(&path, start..end).await.unwrap();
            start = end;
        }
    });
    let meta = owner_io.block_on(objects.head(&path)).unwrap();
    let e_tag = meta.e_tag.clone().unwrap();

    // The reader, which knows the owner of the file's one range.
    let peers = Arc::new(
        Peers::new(Secret::new(&[7; 32]), reader_mesh.handle().clone())
            .with_connections_per_peer(connections),
    );
    let blocks = Arc::new(PeerBlocks::new("a".into(), peers));
    blocks.learn(
        &[
            Peer {
                worker_id: "a".into(),
                address: "127.0.0.1:1".into(),
            },
            Peer {
                worker_id: "b".into(),
                address,
            },
        ],
        &[OwnedRange {
            store: "memory://bucket/".into(),
            location: path.to_string(),
            start: 0,
            end: file_bytes,
            owner: "b".into(),
            placement: 0,
            held_only: false,
            keep: false,
        }],
    );
    let read = {
        let (path, e_tag) = (path.clone(), e_tag.clone());
        move |start: u64| PeerRead {
            scope: Arc::from("memory://bucket"),
            location: path.clone(),
            size: file_bytes,
            e_tag: Some(e_tag.clone()),
            range: start..start + bytes,
            budget: None,
        }
    };
    // Waits until the owner answers that it holds what it read, then opens every connection to
    // it: reads take them in turn, and the first read on each also sets it up.
    reader_io.block_on(async {
        for attempt in 0.. {
            let answer = blocks.read(read(0)).unwrap().answer.await.unwrap();
            let held = answer.held;
            answer.bytes.await.unwrap();
            if held {
                break;
            }
            assert!(attempt < 200, "the owner never held the file");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let mut firsts = vec![];
        for _ in 0..2 * connections {
            let begun = Instant::now();
            let answer = blocks.read(read(0)).unwrap().answer.await.unwrap();
            answer.bytes.await.unwrap();
            firsts.push(begun.elapsed().as_secs_f64() * 1e3);
        }
        println!("warm-up reads, ms: {firsts:.2?}");
    });

    let stop = Arc::new(AtomicBool::new(false));
    let mut burning = burn(burners, &owner_cpus, &stop);
    burning.extend(burn(burners, &reader_cpus, &stop));
    let before = cache.peer_read_stats();
    let began = Instant::now();
    let (answers, totals, held) = reader_io.block_on(async {
        let slots = (file_bytes - bytes) / bytes;
        let tasks: Vec<_> = (0..concurrency)
            .map(|task| {
                let (blocks, read) = (Arc::clone(&blocks), read.clone());
                tokio::spawn(async move {
                    let (mut answers, mut totals, mut held) = (vec![], vec![], 0);
                    for i in (task..reads).step_by(concurrency) {
                        // Block-aligned reads spread over the file.
                        let start = (i as u64 * 7919 % slots) * bytes;
                        let begun = Instant::now();
                        let answer = blocks.read(read(start)).unwrap().answer.await.unwrap();
                        answers.push(begun.elapsed());
                        held += usize::from(answer.held);
                        let got = answer.bytes.await.unwrap();
                        assert_eq!(got.len() as u64, bytes);
                        totals.push(begun.elapsed());
                    }
                    (answers, totals, held)
                })
            })
            .collect();
        let (mut answers, mut totals, mut held) = (vec![], vec![], 0);
        for task in tasks {
            let (a, t, h) = task.await.unwrap();
            answers.extend(a);
            totals.extend(t);
            held += h;
        }
        (answers, totals, held)
    });
    let elapsed = began.elapsed();
    stop.store(true, Ordering::Relaxed);
    for burner in burning {
        burner.join().unwrap();
    }
    let after = cache.peer_read_stats();
    let served = after.served - before.served;
    println!(
        "{reads} reads of {bytes} bytes, {concurrency} in flight, {burners} burners a side, \
         {mesh_threads} mesh and {io_threads} I/O threads a side; {held} held",
    );
    println!(
        "{:.0} MB/s; owner read {:.3} ms a read",
        (reads as u64 * bytes) as f64 / elapsed.as_secs_f64() / 1e6,
        (after.served_micros - before.served_micros) as f64 / served.max(1) as f64 / 1e3,
    );
    report("answer", answers);
    report("total", totals);
}
