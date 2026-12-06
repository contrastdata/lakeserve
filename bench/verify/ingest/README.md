# Ingest crash fuzz

A crash and fault fuzz of buffered ingest (`POST /v1/ingest`) on a real `lakeserve start`: many
clients post rows while the server is killed, restarted, written to by SQL, altered, dropped and
starved of disk, and after each restart every row acknowledged with `200` is in its table exactly
once, read through Lakeserve and through pyiceberg or DuckDB.

| File | Holds |
|---|---|
| `fuzz.py` | one run of a seed: the server, the clients, the events, the model of every table, the checks |
| `run.py` | many runs over seeds and client counts, a few at once, with a record of each |
| `body.py` | the request bodies (NDJSON and Arrow IPC) and the columns that an id's block determines |
| `test_body.py` | the bodies against the model (`pytest`) |

It reuses the [maintenance fuzz](../maintenance/README.md): its `Server`, its oracle (`model.py`:
every column a function of a row's `id` and stamp `v`, compared column by column) and its readers.

## A run

`fuzz.py` starts `lakeserve start` on a scratch data directory and creates five tables, one of
each shape: unpartitioned, by `days(ts)`, by `bucket(N, id)`, sorted (`WRITE ORDERED BY`), and by
an identity column (sometimes with `days`), each format version 2 or 3 at random, with random write
modes (copy-on-write or merge-on-read), file sizes and manifest settings. Their columns are `id`
and `v`, `client`, `seq` and `payload`, and a random set of the model's types: `int`, `bigint`,
`float`, `double`, `decimal`, `string`, `timestamp`, `timestamp_ntz`, `date`, `binary`, `boolean`,
`struct`, `array` and `map`, most with nulls.

Clients (`--clients`, 2 to 64) each loop: pick a table, take a block of 1 to 30,000 fresh ids
(log-uniform, kept under about 12 MiB), and post them as NDJSON (any of the accepted content types;
fields in random order; nulls written or left out; sometimes blank lines; timestamps with `Z` or
`+00:00`) or as an Arrow IPC stream (random column order, one to five batches, nullable or required
fields), with `wait=durable`, no `wait`, or `wait=published`. Payloads are 0 to 24, 24 to 1,000,
1,000 to 50,000 or 40,000 to 50,000 characters, or nullable, and hold quotes, backslashes, newlines,
control characters and characters outside the BMP, escaped as `\u` or not. A `429` is sent again
after its `Retry-After`. `client` and `seq` (the client's count of rows) make every row unique.

Between them, every 0.5 to 8 seconds, a controller does one of:

- `kill -9`: at a random moment; 0 to 1.2 publication intervals after rows wait for publication;
  within 20 ms after a new metadata file of a table appears (between Iceberg's metadata write,
  its version hint and the journal's trim); or during an `INSERT`, `UPDATE`, `DELETE`, `MERGE`,
  `rewrite_data_files`, `rewrite_manifests` or `expire_snapshots`;
- a clean stop (SIGTERM) and start, after which it notes whether the stop committed every
  acknowledged row;
- SQL `INSERT`, `UPDATE`, `DELETE` and `MERGE` (matched update, matched delete, insert) on the
  same tables from `/v1/query`, on ids whose state is settled;
- `ALTER TABLE ADD COLUMN` of any of the types; clients name the column from then on, and rows
  journaled before it must come out null;
- a body that does not fit (a string for a number, an unknown column, a missing or null required
  column, broken JSON, a JSON array, an Arrow stream of another type, with an unknown column, or
  cut short), an unknown content type or a `Content-Encoding`: `400` or `415`, and none of its rows;
- a body over `ingest.max_request_bytes`: `413` (or a connection the server closed), and none of
  its rows;
- `DROP TABLE` and `CREATE TABLE` again under the name, with another random shape;
- writes that fail as on a full disk for 0.5 to 8 seconds: the server's `RLIMIT_FSIZE` is
  lowered to 0, 64 KiB, 1 MiB or 8 MiB with `prlimit` (SIGXFSZ is ignored, so a write past it
  fails with `EFBIG`, on journal segments, data files and metadata alike), then raised again;
  ingest must recover without a restart;
- `rewrite_data_files` (binpack or sort, with random options and `where`), `rewrite_manifests`
  and `expire_snapshots`.

Settings vary by seed: `ingest.sync` (`group`, `interval`, `off`), and sometimes small
`publish_rows`, `publish_bytes`, `max_journal_bytes` or `max_buffered_bytes`.

## The model and the checks

Every request's ids are one block, and the model records what the block became: acknowledged
(`200`, or `202` with `wait=published`) rows are in the table with the request's stamp until a
later statement in the model changes or deletes them; refused rows (`400`, `404`, `413`, `415`,
`429`, `503`, or a connection refused before anything was sent) are never in it; rows of a request
that got no answer (a kill, a dropped connection) are all in it once or none of them.
A statement is only aimed at settled ids, so its effect is exact; one cut by a kill must have
taken effect whole or not at all.

A checkpoint follows every restart, every 90 seconds, every disk-full window and drop, and ends
the run (twice, around a last clean restart). Clients pause, and the checkpoint waits until
`GET /v1/ingest` shows every journal committed (`published_sequence == accepted_sequence`, nothing
buffered, nothing stalled or failed), then for each table:

- `lakeserve.ingest.sequence` in the current metadata file, `SHOW TBLPROPERTIES` and the table's
  `published_sequence` in `GET /v1/ingest` are equal, and no acknowledged sequence is above them;
  no sequence was acknowledged twice;
- the table, exported through Lakeserve (`INSERT OVERWRITE DIRECTORY`), decides the unanswered
  requests and the cut statements (whole or nothing), then is compared with the model row by row
  and column by column: every row there once, none that no client or statement wrote;
- the same comparison of the rows pyiceberg or DuckDB's iceberg extension read from the table's
  metadata file in the warehouse directory (alternating; both at the end).

Also: every `wait=published` answer says `published: true` with `200` and `false` with `202`, a
quarter of the `200`s are followed by a query that must count the request's rows, and every answer
names the table and the rows sent.

The run reports the publication lag (from a `wait=durable` `200` to the first query that counts
all of the request's rows, polled every 20 ms by one prober, so samples are a subset of requests),
the acknowledgement time of `wait=durable` and of `wait=published`, and counts of everything.

## Running

It needs a `lakeserve` binary (`cargo build --profile fast-release -p lakeserve --bin lakeserve`),
[uv](https://docs.astral.sh/uv/) and Python 3.12; DuckDB downloads its iceberg extension once.

```
uv run --python 3.12 --with-requirements bench/verify/ingest/requirements.txt \
  bench/verify/ingest/fuzz.py target/fast-release/lakeserve --seed 7 --clients 16 --minutes 10 --data /scratch/i7
```

A failure prints the check, the seed and a replay command, and leaves the data directory with
`events.log` (every event and statement in order), `record.json` and `server/server.log`. The
controller and each client draw from generators seeded by the seed, but kills, races and the
interleaving of clients depend on timing: a replay takes the same kinds of decision and may not
fail again. `--avoid KINDS` leaves out kinds of event (`disk_full`, `drop_create`, `kill_commit`,
...).

A campaign of 4 runs at a time for 55 minutes:

```
uv run --python 3.12 --with-requirements bench/verify/ingest/requirements.txt \
  bench/verify/ingest/run.py target/fast-release/lakeserve --data /scratch/ingest --out /tmp/ingest \
  --minutes 55 --run-minutes 12 --parallel 4 --clients 2,8,32,64
```

A passing run's table data is deleted; its logs stay.

## Not covered

Power loss and kernel crashes (a process kill loses nothing in every sync mode; a power loss with
`interval` or `off` may lose acknowledged rows, which needs a VM or `dm-flakey`), a real full disk
(`ENOSPC`: `RLIMIT_FSIZE` gives `EFBIG`, and only to writes past an offset), `variant` columns,
`ALTER TABLE` other than adding a nullable column (a new required column or a narrowed type stalls
publication by design), rollbacks and other writers of `lakeserve.ingest.sequence`, two servers,
REST and Glue catalogs, object stores, background maintenance (not wired on this branch), and
compressed bodies beyond their `415`.

A known failure, open when this was written: on a table with
`write.metadata.delete-after-commit.enabled`, a statement that runs while ingest commits (a `MERGE`
or `rewrite_data_files` of a few seconds) can fail with a bare `No such file or directory (os error
2)`: during its execution it reads the metadata file of the version it started from, which the clean-up
after later commits deleted. `--avoid metadata_cleanup` leaves the property out. And `rewrite_data_files` of a partitioned table
of large strings can run out of memory (`memory.limit` 6 GiB, about 3.4 GiB held by its writers for
a table of 100 MB); the run notes it and goes on.

Behaviour the suite models instead of failing on: a request that runs while `DROP TABLE` runs can
be acknowledged into the dropped table's journal, whose rows are then discarded. Such requests
count as unanswered, and `rows_acknowledged_during_drop` counts the rows lost that way. A request
sent after the `DROP TABLE` returned and acknowledged is an ordinary acknowledgement into the
table created again: its rows must be there.
