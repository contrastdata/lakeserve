# Consistency and durability

What a statement can rely on, and what a client must do when one fails.

## Snapshots and commits

- **One snapshot per statement.** A statement reads each table at one snapshot, even a table it
  names twice, as in a self-join, while another session commits.
- **Atomic commits.** A write publishes one Iceberg snapshot or none, by a compare-and-swap of the
  table's metadata. For a catalog that is a commit with Iceberg's requirements. For path tables
  and `iceberg_local` it creates the next metadata file only if no other writer has. On a
  conflict the write reads the table again and retries, `commit.retry.num-retries` (4) times.
- **Concurrent writes follow Iceberg's Spark integration.** `DELETE`, `UPDATE` and `MERGE` check
  the commits made since their snapshot against the table's `write.delete.isolation-level`,
  `write.update.isolation-level` and `write.merge.isolation-level` (`serializable` unless set).
  A `MERGE` with only `WHEN NOT MATCHED` clauses commits as an append and is not checked, so two
  concurrent ones can both insert a key. An ordinary `INSERT` also appends without checking
  for overlapping rows. Its metadata update can still lose the race to another commit.
  `INSERT OVERWRITE` and dynamic partition overwrites are checked only with the
  `isolation-level` write option.

- **Buffered inserts.** An `INSERT ... VALUES` into an Iceberg table, and a `POST /v1/ingest`,
  may commit in one snapshot with other statements' rows into the same table (see
  [inserting rows](ingest.md)). The statement is answered once that snapshot is committed, and
  its rows commit only to the table, by its UUID, that it saw. If concurrent commits exhaust
  the retry budget and publication definitely failed, the server returns a retryable error
  (PostgreSQL `40001`). A lost answer leaves the outcome uncertain. A server that stops
  drains its buffer. A crash loses uncommitted rows.

- **Producer retries.** An HTTP insert with a [producer and sequence](ingest.md#producer-retries)
  records its progress in the same atomic update as its snapshot. Resending the same
  pending batch is safe even after an unknown outcome. A retry cannot append that
  sequence again. This requires a stable table UUID and preserved producer properties.

## Failed writes

A failed write did not commit, unless its error says `commit state unknown`. Then a catalog or
store that did not answer may have applied it:

- Over Spark Connect the error is Iceberg's
  `org.apache.iceberg.exceptions.CommitStateUnknownException`. PySpark raises an
  `UnknownException` whose message starts with that class.
- Over HTTP the error has `"commit_state_unknown": true`.
- Over PostgreSQL the SQLSTATE is `40003` (statement completion unknown).

Lakeserve first looks for the write's snapshot in the table. If it cannot tell, it keeps the
write's files and reports the unknown state: read the table before writing again. Lakeserve never
deletes the files of a write that may have committed. A retried request that an object store
refuses because the first attempt took effect counts as committed. Lakeserve does not resend a
Glue table commit after an ambiguous answer; it checks the metadata pointer instead.

If a table is renamed after an ambiguous response, its absence under the old name does not
prove the commit failed. The files stay in storage. Check the table under its new name before
retrying.

Before publication, cancelling a write also cancels its claim on uploaded files. This includes
buffered inserts, compactions, row-level writes and statistics. Writing a uniquely named
metadata file for a catalog is not publication: the catalog still has to accept its pointer.
Lakeserve refuses to submit a write after its one-day upload-to-publication deadline. A
retry uses the same deadline. The local catalog checks again with its publication lock held;
a request already submitted to an external catalog can outlive its client timeout.

## Sessions and operations

- **Each operation runs once.** A Spark Connect `ExecutePlan` with the ID of an operation the
  session runs or ran (the last 10,000) fails with `INVALID_HANDLE.OPERATION_ALREADY_EXISTS`.
- **Sessions do not move.** A client that sees a different server-side session ID, because the
  server restarted, gets `INVALID_HANDLE.SESSION_CHANGED`. Its request does not run in a new
  session.
- **Closed sessions.** A session idle for `spark.session_timeout_secs`, or closed to make room
  for a new one at `spark.max_sessions`, answers `INVALID_HANDLE.SESSION_CLOSED`. The client must
  start a new session. A session with an operation running is never closed, and one used in the
  last minute is never closed to make room. With no session to close, a new session is refused
  with `UNAVAILABLE` (HTTP 503), which clients retry.

## Freshness

Sessions see commits made through their server at once, and commits made elsewhere within the
limits of [table freshness](catalogs.md#table-freshness). Metadata versions are ordered by the
metadata log and sequence numbers, not the writers' clocks. Separate servers do not order their
reads with each other.

## Durability

A commit is acknowledged once the store has it:

- Object stores: when the upload is confirmed.
- Local files, such as the warehouse of `lakeserve start`: once the data, manifests, metadata and
  their directories are synced to disk. On macOS the sync is `fsync`. It survives a crash of the
  process or system, but, as with SQLite's and PostgreSQL's defaults there, not a power loss that
  the drive's write cache loses.
