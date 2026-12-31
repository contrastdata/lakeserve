# Block cache and spill files

Each coordinator and worker caches table data from object storage on local disk, and spills
query state there. Put both on local NVMe. For production, name the cache directory and size:

```sh
export LAKESERVE_BLOCK_CACHE__DISK__PATH=/data/cache
export LAKESERVE_BLOCK_CACHE__DISK__SIZE=429496729600
```

Keys: [block cache](configuration.md#block-cache) and [runtime](configuration.md#runtime).
Metrics: [monitoring](monitoring.md#object-storage-and-block-cache). The startup log line that
begins `memory:` shows the cache's path and open files, and where queries spill.

## Where the cache lives

The cache keeps table data in 2 MiB blocks, one file each, in `block_cache.disk.path`. Each
process needs a directory of its own. Add directories on other disks with
`block_cache.disk.paths`. Blocks are spread over the directories in proportion to the disks'
sizes.

Use XFS, or ext4 in its default `ordered` mode. Files are renamed into place without syncing, so
other modes, such as ext4's `data=writeback`, may leave stale contents after a power loss.

### The default directory

With no directory named (`block_cache.disk.path = auto`, the default):

- The cache is `block-cache` in the base of each of the server's spill directories that is on a
  disk of its own. The server locks it while it runs.
- The cache outlives the server. The next server to start there serves the blocks it finds.
- A second server on the host finds it locked and keeps its own cache in its spill directory,
  removed with it.
- With no disk-backed directory, or less than 10 GiB for the cache in all, reads are not cached
  and the server logs a warning.

`lakeserve start` keeps its cache in `cache` in its data directory.

### Not on network volumes

The cache's fills and reads share a disk's throughput with the spill files there, and the
default puts the cache on the spill directory's disk. A network volume such as EBS gp3 moves
125 MiB/s unless more is provisioned, which concurrent queries that spill can use up on their
own. The cache's writes then delay the spill files, and queries that spill run slower with the
cache than without it. Spilling to a network volume is slow with or without the cache.

Put the cache and spill directories on local NVMe, such as EC2 instance-store disks. On a host
without local NVMe that runs queries that spill, turn the cache off
(`block_cache.disk.path = ""`), or give the cache and spill volumes of their own
(`block_cache.disk.path` and `runtime.temporary_files.paths`).

`block_cache.disk.path = ""` turns the cache off except for tiny reads, such as Bloom filter
probes, which are kept in memory; contiguous tiny reads that a scan asks for together are fetched
with one request. Repeated queries then fetch the objects again and run slower.

## Size and eviction

- **Size.** Up to 80% of each disk, or `block_cache.disk.size` bytes in all if set (at least
  1 GiB).
- **Room for other files.** Each second the cache caps itself at 80% of the disk less what other
  files take there (at least 1 GiB, at most `size`). It deletes blocks beyond that at once, so
  spill files find room and a fifth of the disk stays free. Directories on one file system share
  the cap.
- **Eviction.** CLOCK-PRO keeps blocks read again over those read once, so a scan larger than the
  cache does not flush it. Blocks read again take up to 60% of `size`.
- **Metadata share.** Footers, page indexes, Bloom filters and other small reads are kept in
  64 KiB slices. With the objects' metadata, they have a share of `size`
  (`block_cache.disk.index_share`, 0.1) that data blocks do not evict.
- **Large scans.** A Parquet scan that reads more than `block_cache.disk.large_scan_bytes` on a
  node (default `size`) reads through the cache without filling it.
- **Open files.** Reads go through the OS page cache, with up to `block_cache.disk.open_files`
  files open (see [hosts](deploying.md#hosts)).

## Restarts and integrity

A restarted server serves the blocks it finds. If a directory's `layout` file records another
layout or is missing, as after an upgrade, the server deletes the cached blocks, logs a warning
and fetches them again. It deletes only files the cache named. It does not start with a directory
whose `layout` file is not the cache's.

Each file carries a CRC-32 of each 64 KiB. A restarted server checks a chunk the first time it
reads it, and fetches the block again on a mismatch.

## Changed objects

The cache keys blocks by location, size and the entity tag if known. A worker that learns only
the size from the plan can read a block from a peer on its first request. Local and peer reads
require the same size and compare entity tags when both are known. Size alone cannot distinguish
two versions of the same length.

A footer that a worker takes from a worker or coordinator that read the file before comes with the
entity tag of its version, which the worker's reads of the store then require. Without a tag the
worker reads the footer from the store.

A listing or HEAD that reveals a change, or a write through the server, drops the object's cached
blocks. A read that detects a change fails to avoid mixing versions.

## Writes and prefetch

**Background writes.** Fetched blocks are written in the background, so reads never wait.
Blocks beyond `block_cache.disk.write_queue_size` waiting bytes (512 MiB to 1 GiB by default) are
not written. On a server that uses less than 6 GiB of memory, blocks that wait beyond a twelfth of
that memory give it back when queries need it: the newest are not written, and a later read fetches
them again.

**Prefetch.** Scans prefetch the blocks they read next, within half of the write queue, and stop
past the memory budget. They also prefetch:

| What is prefetched | Limit |
|---|---|
| The row group's other columns, once the decoders have read at least half of what the filter's columns fetch. | Each column up to `block_cache.prefetch.speculative_chunk_bytes` (8 MiB). |
| Later row groups in the file, but not under a limit. | Up to `block_cache.prefetch.read_ahead_bytes` (32 MiB) ahead. |
| The first data of the files, or parts of files, the scan plans ahead. | `block_cache.prefetch.files_ahead` (2). |

Only what the decoder would read under the scan's page selection is prefetched. `0` turns off
either of the first two. A `files_ahead` of 1 plans one file ahead, as without the cache.

**Partial blocks.** A small read fetches only the slices it needs. With spare room, the cache
then fetches the rest of the block (`block_cache.prefetch.complete_blocks`, on).

**Write-through.** Objects the server uploads, such as the files of its writes, are cached as
they are written (`block_cache.disk.write_through`, on), up to an eighth of `size` across
uploads. The first query after a write reads from the cache. With workers, the worker that will
scan each range of a committed data file also reads it into its cache.

## Spill files

Queries spill to the directories of `runtime.temporary_files.paths`. When it names none, they
spill to:

1. `spill` beside the block cache's directory, if there is one.
2. Otherwise `lakeserve-spill-<uid>` in the OS temporary directory, if it is disk-backed: a
   directory private to the server's user (mode 0700), which a server does not use if another
   user created it. On Linux, when the default temporary directory is memory-backed, the server
   uses the same private directory under disk-backed `/var/tmp`. An explicit `TMPDIR` takes
   precedence.
3. With no such directory, queries do not spill.

Each server spills to its own locked directory there, `lakeserve-<pid>-<start>`. A starting
server removes the directories of servers that stopped or crashed.

Spill files take at most `runtime.temporary_files.max_size` bytes. The default, `auto`, is 90% of
the free space where they go plus what the block cache holds on that disk, and at most 64 GiB in
the OS temporary directory. It is recomputed every 5 s.

Spill files are compressed (LZ4 by default, `runtime.temporary_files.compression`) and bypass the
page cache, so a container's memory limit does not count them.
