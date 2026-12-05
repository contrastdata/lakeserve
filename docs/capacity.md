# Capacity and overload

How a server shares memory and cores between queries, and what clients see when it is full.
Keys: [memory](configuration.md#memory) and [admission](configuration.md#admission). Metrics:
[monitoring](monitoring.md#queries-and-admission).

## Memory

By default the server uses 80% of the host's memory, or of its container's limit if lower, for
queries and decoded metadata (`memory.fraction`). It keeps an eighth of that free of operators
that cannot spill. The OS page cache holds cached blocks in the rest. When processes share a
host, give each its memory in bytes with `memory.limit`.

Hash joins (broadcast and coordinator joins included), final aggregations and sorts spill to
local disk when memory is short (see [spill files](block-cache.md#spill-files)).

The memory governor counts every byte each query allocates and holds back scan reads past the
budget. Above the hard limit it cancels the query that holds the most, which then runs again
alone.

### Huge pages

`memory.huge_pages` controls transparent huge pages:

| Value | Behaviour |
|---|---|
| `auto` (default) | On a node with at least 48 GiB of memory, huge pages back all the server's memory. Once their slack exceeds a fifth of the server's memory near the budget (`memory.huge_page_slack_fraction`), the server logs `huge pages given up` and acts as `advised` until restart. A smaller node starts as `advised`. |
| `always` | Huge pages everywhere. |
| `advised` | Huge pages only for allocations of at least 8 MiB (`memory.huge_page_min_allocation`), which get their own memory mappings. Linux 6.18 and later; none on older kernels. |
| `never` | No huge pages. |

Huge pages speed up hash tables, accumulators and sort buffers. A huge page stays resident
while any allocation in it lives, and the governor counts that slack against queries. On small
nodes the slack costs more than huge pages save.

With the key unset, `MIMALLOC_ALLOW_THP=0` or `1` still means `never` or `always`. The kernel
grants huge pages only if `/sys/kernel/mm/transparent_hugepage/enabled` is `madvise` or `always`.
The server logs the mode it applied and the kernel's settings at startup.

## Admission

The coordinator runs at most twice as many queries at once as there are cores that run them
(`admission.max_running`). With workers, these are the workers' cores, and the bound follows
workers as they join and leave. Other queries wait in a queue of up to 1,000
(`admission.max_queued`). A freed place goes to a waiter, never to a newcomer.

How long a query may wait follows how long queries hold their places:

- **A burst waits.** A query may wait ten times the time queries hold their places, at least a
  second and at most five minutes (`admission.min_wait_ms`, `admission.max_wait_ms`). Its
  client's deadline also bounds the wait: an HTTP request's `max_wait_ms`, or the gRPC deadline of
  a Spark Connect request that cannot be reattached. A query that would wait longer is refused at
  once. Ten two-second dashboard tiles wait their turn on a laptop. A query behind 5 ms queries
  waits about a second at most.
- **Sustained overload is shed.** The queue is overloaded once every query admitted over an
  interval (20 times the hold time, 100 ms to 10 minutes) waited longer than a target (the hold
  time, at least 5 ms). Places then go to the newest waiters, and waiters older than twice the
  target are refused. Overload ends once the oldest waiter waited no longer than the target, or
  nobody waits. A queue of queries that take seconds is shed only after minutes.

`admission.queue_timeout_ms` sets a fixed wait instead, in arrival order and without shedding.

### Refused queries

A refused query fails with gRPC `UNAVAILABLE`, which Spark Connect clients retry with backoff. It
carries a jittered `google.rpc.RetryInfo` delay of about the time the queue takes to drain.
PySpark (4.1) waits at least that long before it retries. HTTP answers 503 with `Retry-After` and
`retry_after_ms`. Overload shows as refusals, not timeouts.

Spark Connect also returns `google.rpc.ErrorInfo` with domain `lakeserve` and one of these
reasons:

| Reason | Meaning |
|---|---|
| `ADMISSION_FULL` | The queue is full. |
| `ADMISSION_WAIT` | The predicted wait is beyond the limit. |
| `ADMISSION_TIMEOUT` | The queue wait ran out. |
| `ADMISSION_SHED` | The waiter was shed during sustained overload. |

### Background queries

Queries whose scans read more than `admission.background_scan_bytes` run in the background.
`admission.background_max_running` limits how many run at once (default 0, no limit beyond
`max_running` and memory). Up to
`admission.background_max_queued` background queries may wait for a place. An out-of-memory retry
still takes the background gate exclusively.

On a node that runs its queries itself, a background query starts only once the memory budget
has room for it beside the background queries that run, rather than spill with them:

- A query counts as needing what its plan held at most when it last ran, as SQL Server's memory
  grant feedback sizes a plan's grant. A plan that has not run counts as needing a heavy query's
  floor (`memory.query_fraction` of the pool). A need rises to a run's peak at once and falls by
  at most a quarter per run.
- The room must hold the query's need, the needs of the background queries that started in the
  last two seconds, whose memory may not show yet, and the needs of the queries that waited
  longer. Queries start in the order they arrived, except that a query whose plan needs at most
  an eighth of the floor starts as soon as the room holds it.
- The first background query always starts, and none waits more than a minute for memory: past
  that it starts and spills what does not fit.

Background queries each use every core, so waiting for another to end costs little. Starting
beyond the memory makes each of them spill, which on a slow disk costs many times its run.

## Sharing cores between running queries

Admitted queries share the cores through CPU slots (`admission.cpu_slots`), one per core, so a
short query beside long ones keeps its latency. `mode` is `enforce`, `observe` (shares are
computed and reported, nothing waits) or `off`.

- A running task holds one of its query's slots. A task whose query is at its share waits.
- A query's weight falls as it runs: to half a new query's after `weight_half_ms` (500) per slot,
  and never below `weight_floor` (1/16). Newer queries get larger shares.
- Nothing is limited while demand fits the node or the queries weigh about the same.
- Otherwise each query keeps at least `fair_floor` (half) of an equal share. Queries within
  `older_ratio` (8) of the greatest weight take what they can use of the rest. Older queries
  divide what is left by weight.
- A query asked to spill for other queries ranks as new for two seconds. Time waiting for memory
  does not count as run time.
- Past the memory budget (`memory_yield`: `budget`, `hard_limit` or `never`), nothing is
  limited, so waiting tasks can release memory.
