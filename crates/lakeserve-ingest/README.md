# lakeserve-ingest

Buffered ingest: many small appends per second go to a durable journal per table, and a
publisher per table commits them to the table about once a second, each row exactly once. The
public surface is `Ingest` (`append`, `wait_published`, `status`, `shutdown`), its
`IngestConfig`, and the two traits it reaches the engine through, `IngestSink` and
`PublishGate`. The crate depends on arrow and tokio and on no other Lakeserve crate: it does
not know Iceberg, SQL or HTTP. The glue that implements `IngestSink` on a session, serves
`POST /v1/ingest` and reads the `ingest.*` settings belongs to the server crates. Compaction
of the small files that publication leaves is `lakeserve-maintenance`'s work; this crate only
asks its gate whether to hold publication back.

## Layout

Read in this order:

- `src/sink.rs`: `IngestSink`, with the three promises exactly-once delivery rests on,
  `PublishGate`, `Pressure` and `TableId` (which also names the table's journal directory).
- `src/service.rs`: `Ingest`. `start` takes the lock on the directory and starts a table for
  every journal it finds; the other calls look the table up and hand over.
- `src/table.rs`: one table. `Shared` is the state both tasks and the callers see. `write_loop`
  is the writer task: it owns the `Journal` and commits appends in groups. `Publisher` is the
  publisher task. `Table::recover` runs before both.
- `src/journal/mod.rs`: `Journal`, the segment files: `open` (recovery), `write_group`,
  `sync`, `repair`, `trim`, and `read_payload`. Blocking code, no tokio.
- `src/journal/frame.rs`: the frame header and its checksum.
- `src/fs.rs`: `FileSystem`, the file operations the journal uses, and `LocalFs`, which syncs
  files and directories as `lakeserve-object-store` does for local files.
- `src/schema.rs`: `fit`, which fits a batch to a table's schema by column name.
- `src/codec.rs`: the Arrow IPC payload of a frame, and `decode_ndjson` and
  `decode_ipc_stream` for request bodies.
- `src/config.rs`, `src/error.rs`, `src/metrics.rs`: settings, errors (`is_retryable`,
  `retry_after`) and counters.
- `src/testing/`, `src/tests/`: test doubles and the tests of the service (see Tests).

## How it works

### An append

`Ingest::append` fits the batches to the table's schema (`schema::fit`: columns by exact name,
a missing nullable column is null, types only widen), and fails with `IngestError::Schema`
before anything is written when they do not fit. It encodes them as one Arrow IPC stream,
reserves room (`Table::admit`) and queues the payload for the writer.

The writer takes everything that is queued, up to `max_group_bytes`, as one commit group: one
frame per append, one write, one sync, then every append of the group gets its `Receipt`
(sequence, rows). Sequences count the appends of a table from 1. With `SyncMode::Group` (the
default) nothing is acknowledged before its sync. `SyncMode::Interval` and `SyncMode::Off`
acknowledge after the write: a killed process still loses nothing, a power loss can lose the
acknowledged rows since the last sync.

A group that fails (write or sync error) acknowledges none of its appends and poisons the
journal. Before the next group, `Journal::repair` deletes the segments the failed group
created and cuts the segment it wrote to back to the end of the last whole group, so the
failed frames never reach the table and their sequences are used again.

### The journal

`<dir>/<table>/<first sequence, 20 digits>.seg`. A segment is a run of frames:

| bytes | field |
|---|---|
| 0..4 | magic `LSJ1` |
| 4..6 | format version (1) |
| 6 | payload kind (1: Arrow IPC stream) |
| 7 | reserved, zero |
| 8..12 | payload length |
| 12..16 | rows |
| 16..24 | sequence |
| 24..32 | highest sequence a sync had covered when the frame was written |
| 32..36 | CRC-32 of bytes 0..32 and the payload |

A segment is closed when the next frame would pass `segment_bytes`; it is synced first in
every sync mode, and the new segment's name is synced into the directory before a frame is
written to it. So only the last segment can end in a torn write.

`Journal::open` is given the table's committed sequence. It deletes the segments that are
wholly at or below it without reading them, then checks every remaining frame: magic, length,
checksum, and that sequences are consecutive across segments. What it does with damage:

- In a segment before the last: it fails (`JournalError::Corrupt`) and changes no file.
- In the last segment, followed by a whole frame whose header says the damaged sequence was
  already synced when it was written: the same failure. This is corruption of acknowledged
  rows, not a torn write.
- Anything else in the last segment is a torn tail: the segment is cut at the damage. Whole
  frames after it belong to the same unsynced write and go with it.
- A whole frame of an unknown version or kind fails with `JournalError::Unsupported`.
- A first segment that starts above `committed + 1` fails with `JournalError::Behind`: the
  table lost commits that the journal had trimmed (it was replaced or rolled back).

When every frame left is at or below the committed sequence and the journal ends below it (a
journal that lost an unsynced tail, or was deleted), the journal restarts at `committed + 1`,
so that a new append can never get a sequence the table already holds.

### Publication

The publisher becomes ready when the table buffers `publish_rows` rows or `publish_bytes`
bytes, or when its oldest append is `publish_age` old. It then waits for the table's
`min_commit_interval` and for the shared budget of `max_commits_per_second`, takes whole
frames from the head of the queue up to `max_publish_bytes`, decodes them, fits them to the
table's schema as it is now, joins them, and calls `IngestSink::append(table, batches, after,
through)`: `after` is the sequence it holds to be committed (`None` before the first
publication), `through` the sequence of the last frame. The sink commits only onto a table
whose committed sequence is exactly `after`, and answers `IngestError::SequenceConflict`
otherwise. On success the publisher advances the published sequence, wakes `wait_published`,
and tells the writer to `trim` the segments that are wholly published.

On any failure it waits (`retry_backoff_min`, doubling up to `retry_backoff_max`) and then,
before it appends anything again, reads `committed_sequence`. There are three answers:

- The `through` of the failed attempt: the commit happened although it reported a failure.
  It is recorded as published and not made again.
- The sequence the publisher had: nothing happened, and the frames are published again.
- Anything else: the table is not where this journal left it. Above, a second writer commits
  to it; below, it was rolled back or replaced. Publication stops (`TableStatus::stalled`,
  with the reason in `last_error`) until a restart or `Ingest::discard`.

### Exactly once

The table's committed sequence is the only record of what was published; the journal keeps
none. On start `Table::recover` reads it from the sink, opens the journal above it, and queues
the frames it finds for publication. Whatever the crash interrupted, a frame is either at or
below the committed sequence (skipped, and deleted with its segment) or above it (published).
This holds only if the sink keeps its promises, listed on `IngestSink`: the append and its
`through` are one atomic commit, the committed sequence is read from the table's current
state, and an append is a compare-and-set from `after` to `through`.

### Backpressure and memory

- `PublishGate::pressure` returning `Hard` throttles publication: a table publishes once its
  oldest buffered append is `throttled_publish_age` (4 s) old or it buffers `max_publish_bytes`,
  so that fewer, larger commits leave fewer files. `Stop` pauses publication. Appends are still
  journaled either way.
- Past `max_journal_bytes` of unpublished frames, appends fail with `IngestError::Busy`
  (`JournalFull`) and a delay to retry after: 5 s while paused, otherwise the publisher's
  current wait.
- While the table publishes (not paused, and publication does not fail), an append fails with
  `Busy` (`Behind`) once the oldest unpublished frame has waited longer than `max_publish_lag`
  (6 s), with the same delay to retry after as `JournalFull`. A saturated table would
  otherwise fill its journal, and what queries see would fall as far behind as
  `max_journal_bytes` takes to publish.
- `max_buffered_bytes` bounds the encoded batches in memory, in two halves. Appends that wait
  for the disk take one: past it, appends fail with `Busy` (`MemoryFull`). Journaled frames
  kept for publication take the other: past it, a frame's payload is dropped from memory and
  read back from the journal (and checked again) when it is published. After a restart every
  frame is read back.

The limits are per table.

### Schema changes

A frame holds batches that fit the table when they were appended. If the table changed before
they are published, `fit` runs again with the new schema: a column the table gained is null,
a column it dropped is left out, a widened type is cast. A frame that cannot be fitted (a new
required column, a narrowed type) or read stops the table's publication: `TableStatus::stalled`
is set, `last_error` names the sequence and the column, the rows stay in the journal, and the
publisher keeps retrying, so a later schema change can release them. Columns are matched by
name, so a column renamed while rows wait is seen as one dropped and one added.

An append reads the table's schema again, at most once a second, when its batches do not fit
the schema that ingest holds, or when its JSON lines cannot be decoded with it: a client may
know a column that the table gained before ingest does.

## Adding something

- A setting: add the field to `IngestConfig` with its default in `new` and its bound in
  `validate`, and a case to `a_configuration_that_cannot_work_is_refused`.
- A counter: add it to the `counters!` list in `metrics.rs`; `MetricsSnapshot` and
  `MetricsSnapshot::counters` follow.
- A file operation: add it to `FileSystem`, to `LocalFs`, and to `SimFs` and `GatedFs` in
  `testing/`. Give `SimFs` the durability rule of the real operation, or the simulation cannot
  find a missing sync.
- A change to the frame format: raise `VERSION` in `frame.rs` and keep reading version 1. An
  older binary refuses the new frames rather than cutting them off as a torn tail.

## Tests

`cargo test -p lakeserve-ingest` runs everything; it needs no service.

- `src/journal/tests.rs`, `src/journal/frame.rs`: framing and recovery, including a flipped
  bit and a cut at every byte offset of a small journal, failed writes, syncs and rotations.
- `src/tests/`: the service against `FakeSink`, which records every commit and refuses one
  whose `after` is not its committed sequence. Most tests run on `SimFs` with tokio's clock
  paused, so their timing is exact. `service.rs` has the API, `group_commit.rs` the commit
  groups and sync modes, `crash.rs` a crash at each point of an append's life,
  `backpressure.rs` the limits, `schema_change.rs` the table changing under journaled rows.
- `src/tests/simulation.rs`: seeded random schedules of appends, engine and disk failures,
  pressure, crashes with and without power loss, and restarts. After each schedule it checks
  that every acknowledged append is in its table once, whole and in sequence order, and that
  no refused append is. A failure prints its seed; `LAKESERVE_INGEST_SIM_SEED=<seed>` runs
  that schedule alone, and `LAKESERVE_INGEST_SIM_SEEDS=<n>` runs n seeds instead of 300.
- `src/testing/mod.rs`: `SimFs` keeps files in memory with the durability rules of a real file
  system (bytes are durable once the file is synced, a name once its directory is) and loses
  the rest at `power_loss`. It runs on the calling thread (`FileSystem::blocking` is false),
  which makes a schedule a function of its seed. `GatedFs` is the local file system with syncs
  that wait, for the tests that need appends to pile up behind a slow disk.

## Links

- [Architecture](../../docs/architecture.md): where this crate sits.
- [Iceberg tables](../../docs/iceberg.md): the tables that publication commits to.
