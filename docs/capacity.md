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
budget. Above the hard limit it cancels the query that holds the most beyond what it was granted
(see [waiting for memory](#waiting-for-memory)), which then runs again alone. The hard limit is
an eighth of the node's memory, at least 1 GiB, short of all of it. On nodes under about 7 GiB it
is instead a quarter of the way from the budget to all of the node's memory, so that a query has
room to start spilling.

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

Queries whose scans read more than `admission.background_scan_bytes` run in the background, at a
lower OS priority. `admission.background_max_running` limits how many run at once (default 0, no
limit beyond `max_running` and memory). Up to `admission.background_max_queued` background queries
may wait for a place. A query that runs again alone after running out of memory takes the
background gate exclusively: it waits for the background queries that run, not for those that wait
for memory, which hold no place.

### Live aggregate sharing

A coordinator without workers shares identical blocking aggregates across
overlapping reads by default. Set `admission.inflight.mode` at startup.

* `auto` (default) requires an exact match and a plan eligible for completed
  result reuse. Both the server defaults and the session must enable
  `lakeserve.reuse.rows`. The smaller of their `rows_max_size` limits also
  caps the aggregate. A completed result still takes precedence.
* `off` disables live sharing without changing completed result reuse.
* `observe` counts matching arrivals while running each query independently.
  Compare `lakeserve_inflight_observed_total` and
  `lakeserve_inflight_observed_compute_ns_total` to the workload. Compute time
  sums operator timers and can differ from CPU time.
* `exact` requires the same deterministic aggregate, versioned Iceberg scan,
  user, execution priority, result schema and partition layout.
* `compatible` also admits a subset or reordering of measures and certain
  narrower comparisons on a grouping key. The producer always executes its
  original input and aggregation.

All modes require the same backing artifact cache and the same session
fingerprint salt. As with completed results, scope the cache or salt to
sessions that resolve object stores the same way and have the same access
context. An embedder that supplies a salt must preserve the plan settings it
covers when adding an access scope. Equal store URLs alone are insufficient.
A matching session user is an additional check. It cannot authenticate a
client. For example, all HTTP sessions use the name `http`. Scans with
per-read storage credentials are ineligible.

Setting `lakeserve.reuse.enabled = false` opts out in every mode. Verifying
reuse or caching subplans also bypasses live sharing. The explicit `exact`,
`compatible` and `observe` modes work even when result caching is off.

A query running alone skips matching. If a second request already holds an
admission slot, the first query can offer its aggregate while the second is
still planning. Another query can join until output begins. Producers never
wait for readers. A reader reserves space before it waits. It takes every
partition from one completed aggregate or executes its own plan. The waiting
deadline is 500 ms from the offer. A fallback can therefore add latency.
No rows are kept for later requests by this feature.

In `auto`, an unmatched offer skips estimating output size. A potential
reader estimates its identical aggregate outside the directory lock, then
checks again that an offer is still open before reserving memory. Other
modes estimate before offering because a covering result can be larger.

The check uses the query's existing plan fingerprints when available. Even
when both retained rows and join builds are disabled, the server can reuse
the fingerprint of matching session settings. Each query still checks its
own plan, user, snapshot and output layout.

Concurrent lookups can find the directory locked. The coordinator retries up
to ten times with bounded spin hints. After a collision, a request can join an
existing offer or run its own plan. Only a request that acquires the directory
on its first attempt can open a new offer. Compare
`lakeserve_inflight_contended_total` (initial collisions) with
`lakeserve_inflight_busy_total` (lookups skipped after all retries).

Check `lakeserve_inflight_joins_total` against `lakeserve_inflight_replays_total`,
`lakeserve_inflight_fallbacks_total` and `lakeserve_inflight_timeouts_total`.
Watch `lakeserve_inflight_active`, `lakeserve_inflight_waiting` and
`lakeserve_inflight_reserved_bytes` as traffic subsides. Compare tail latency and
CPU at the same load before expanding use. The directory admits at most 64
offers and 32 readers per offer. The server bounds each reservation by
`admission.inflight.max_size`, 16 MiB and 1/128 of the memory pool. Outstanding
reservations together can use at most 1/32 of that pool.

### Waiting for memory

With `admission.memory = "on"` (the default), every query starts only once the memory has room
for what its plan needs, beside what the queries that run were granted, rather than spill with
them:

- A plan's need rises at once to what a run held, and falls by at most an eighth of itself per run
  that held less with all the memory it asked for, as SQL Server's memory grant feedback sizes a
  plan's grant. A run that spilled, was refused memory or was cancelled to free memory held less
  than it would have, by an unknown amount: it raises a need to what it held, the least the plan
  needs, and lowers none. Letting such runs lower needs lets the next runs start together beyond
  the memory, and be cut short lower still. Under load they peak about where those with room do,
  as they are refused near the end of their growth, so counting them as more than they held makes
  needs outgrow every run and heavy queries run one at a time.
- A run counts once its output ended, or once it failed for want of memory. One that stopped
  before, as when its client went away, it failed otherwise or it ran again after losing a
  worker, held what it happened to, and is not kept. A query that waits takes its plan's need
  anew as each run is kept, so the queries that came before a plan's first run ended do not
  start with the estimate that run disproved.
- Runs are kept by the plan's structure: its operators, expressions and tables, not its files, so
  a table that commits new files keeps its plans' needs. A plan with other literals, such as a
  dashboard's filter values, needs what the runs of the same plan with any literals held, until
  runs of its own are kept. Those runs keep counting for the plan with other literals until they
  leave its window, cut short or not.
- A plan that never ran needs little if it streams its rows: no grouped aggregate, aggregate that
  keeps its input or its distinct values (such as `array_agg`, `median` or `COUNT(DISTINCT ...)`),
  join, sort without a limit, or window over unbounded partitions. Otherwise it needs what
  planning estimates its aggregates' groups or kept input, joins' build sides, sorts and windows
  take, at most four times what its scans decode and at most the budget; or a heavy query's floor
  (`memory.query_fraction` of the pool) if neither is known. Its state grows with what it keeps,
  not with a share of the pool.
- A query that starts is granted its need. Until it held its grant at some point, the server
  counts it as holding its grant, so that a query that starts does not take the memory that those
  that run are still growing into: a hash table can reach its peak many seconds after its query
  starts. Once it held its grant, the server counts what it holds. Queries hold their peaks for a
  small part of their runs and rarely together: charging each its grant until it ends kept ten
  connections of analytical queries waiting for memory that went unused, and charging it only for
  its first two seconds, as before, let queries start into memory that others then took, and
  spill.
  The grant still counts until the query ends when the governor chooses a query to cancel.
- Needs and grants are bytes as the allocator counts them. What the process holds beyond that,
  such as freed memory the allocator keeps, counts as used in what the budget leaves, and it
  grows as more queries allocate at once: what is free for a new query leaves room for the slack
  it brings, in the proportion the allocator keeps beside each byte it counts, at most as much
  again. That proportion counts at once when it rises and falls by half every ten seconds: it
  drops for a moment as a large query frees what it held, and queries that started in that
  moment found the slack back as they grew together, and spilled.
- A query starts when what the budget leaves holds its need and the needs of the queries that wait
  ahead of it. Queries wait smallest first, in the order of how long they count as having waited:
  the time they waited, plus 10 seconds for each halving of their need below the floor and 10
  seconds for an interactive query, at most a minute in all. A query that needs an eighth of the
  floor thus starts ahead of queries of the floor or more that waited less than 30 seconds, and one
  that needs a quarter of the floor ahead of those that waited less than 20 seconds. How long a
  query waits grows smoothly with its need: no need goes from waiting for none of the queue to
  waiting for all of it a few percent higher, and none waits for ever, as a query that waited a
  minute comes ahead of every query that comes later.
  Queries of the same need wait in the order they came. A background query that waited for
  memory and then for a place to run waits for memory again in the place it came to. If memory
  is still available, it starts in the execution slot it just received. If not, it releases the
  slot for other work, then keeps its renewed memory grant for one bounded wait in the execution
  queue. Two waiters cannot keep passing the same free slot back and forth. A query that needs no
  more than a light query holds, as a plan that streams its rows, starts at once.
- The first waiting query starts while only small queries run, those that need at most an
  eighth of the floor, or none, so a query that needs more than the memory runs alone. A
  background query waits for no interactive query: those read little and end soon, and a stream
  of them would hold it back for as long as it lasts.
- The first waiting query starts once it waited 60 seconds, whatever the memory, but at most one
  query starts so every 5 seconds. A query that holds its grant without running, as one whose
  client stopped reading, delays the others a minute, not for ever.
- A query that runs again alone after running out of memory starts at once, granted what its plan
  needs once the run that failed is kept, or the need it started with if that is more.

Background queries each use every core, so waiting for another to end costs little. Starting
beyond the memory makes each of them spill, which on a slow disk costs many times its run.
`admission.memory = "off"` starts every query without waiting for memory, background queries
too: the background gate no longer waits for free memory, so nothing does.

On a coordinator with workers, a query waits for the memory of each process it runs in: the
coordinator's, for what it runs of the query, and each worker's, as the worker reports it about
every second, and within a tenth of a second when a grant starts or ends. A worker reports its
memory to a coordinator once that coordinator sent it a grant. A query fanned out over the workers
needs what its runs held on the worker that held the most, on every worker; one that runs on one
worker needs it on the worker with the most free memory, and its placement prefers workers with
room for it. A
plan never seen that holds state needs on each worker its estimate, as on one node, divided among
the workers, at most a worker's budget. A worker that does not report its memory, or stopped
reporting, is not waited for. Each coordinator admits its own queries: coordinators that share
workers see each other's queries only in what the workers report free.
`lakeserve_memory_admission_*` metrics show how long queries wait and where their needs come from
(see [monitoring](monitoring.md#queries-and-admission)).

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
