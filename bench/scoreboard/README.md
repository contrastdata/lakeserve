# The nightly scoreboard

Every night at 08:23 UTC the `Scoreboard` workflow builds main, starts a dedicated host, measures
main there against the last release and against the last main that passed, publishes a table, and
fails when main lost ground. A change is measured on its own hosts and suites; the scoreboard is
the one place where every night's main meets the same queries, the same files and the same rules.

## What runs

Each run has a dedicated host with local NVMe. The plan sets the host, memory limits and time
before forced shutdown in `config.json`. The host terminates itself as soon as it finishes.

| Plan | Host | Cores | RAM | Time limit | Suites |
|---|---|---:|---:|---:|---|
| `smoke` (manual default) | `m8gd.xlarge` | 4 | 16 GiB | 60 min | `small`, `tpch` |
| `nightly` | `m8gd.2xlarge` | 8 | 32 GiB | 240 min | All four |

On either host, `run.py` measures each suite in two topologies, `local` (one process) and
`cluster` (a coordinator with two workers pinned to half the cores each).

| Suite | Queries | Tables |
|---|---|---|
| `small` | the 12 short queries of `bench/modes/small.json` | TPC-H SF1 and SF10 |
| `tpch` | TPC-H's 22 (`bench/tpch`) | SF10 |
| `tpcds` | DataFusion's TPC-DS queries | SF10 |
| `clickbench` | ClickBench's 43 | `hits`, 100M rows |

The tables are local Iceberg tables written once (`seed.py`, by the release `data.writer` names)
and kept in the scoreboard's bucket. Every night reads the same files, checked against their list.
Smoke downloads and checks just the two TPC-H databases. For a new `data.version`, first run
the trusted `nightly` plan to generate the tables on the larger host.

The arms of a run, each on fresh servers, in an order that rotates by round:

- `main` and `main_b`: tonight's main, twice: twice the starts for the binary every check is
  about, and a look at how far one binary differs from itself.
- `release`: the last release: the newest GitHub release of this repository, or `latest_release` of
  `config.json` while it has none. Release archives come from `downloads`, where
  `packaging/install.sh` gets them, checked against their checksums.
- `prev`: the last main whose run passed, once there is one.
- on Sundays, the older releases of `anchors_weekly`, shown beside the others and not judged.

Result reuse is off in every arm: with it, a repeated query returns its kept rows and its time
says nothing of how it runs. A pass runs the whole suite once, and every execution counts: the
first on a fresh server (with a cold page cache), the second, and those after, which are the
steady-state time the table shows.

## What fails a run

`score.py` has the rules and `config.json` their tolerances. One start of an arm's servers is one
sample: the same binary's time for a suite moves by a percent or two from one start to the next
(several percent for the short queries) and stays there while the servers run, so a suite runs
over several starts per arm, and a difference counts when it is beyond what the starts show.

- a cell (a suite in a topology) whose steady-state time is more than 1.5% above the faster of
  `release` and `prev` (2% for `clickbench`, 6% for `small`), and three standard errors of its
  starts; beyond the tolerance but within the errors, the cell is inconclusive, and so is the run;
- a query more than 10% and 5 ms slower than in `prev`, by three times its spread between starts,
  with every start of main slower than every start of `prev`;
- a query whose second execution on a server takes twice its steady time and 50 ms more;
- a query, steady in the release, a quarter of whose warm executions take one and a half times
  its fastest (and 50 ms more): something in it depends on the run, as when a server takes
  memory back from an operator and it spills. Second executions are compared with each other, and
  later ones with each other: a query that settles in its third on every server is steady;
- a query that fails in main and runs in the reference.

The short queries take 1 to 8 ms each, and the same two binaries differ on them by up to 3 points
from one run to the next on another host, though by under 1 point between the starts of one run:
hence their 6%. A change of 0.1 ms a statement is below that; it shows in a profile, or in the
instructions a statement takes, which the scoreboard does not count yet.

Against the release, queries are counted and the worst named, not judged: the cell is what holds
main to the release. Answers that differ from the reference are reported, not judged:
`bench/verify` is what checks answers. A query that gives any binary two answers anywhere in its
suite is not compared: it has more than one right answer, as when rows tie on the sort keys at a
LIMIT (TPC-DS q65), and which one a binary gives can change with the plan.

A run that fails opens the issue labelled `scoreboard`, or adds to the open one; the next run that
passes closes it. `prev` moves only on a run that passes, so a loss stays a failure until it is
fixed or accepted.

## The ledger

`ledger.json` lists the checks known to fail, each with its reason. An entry names
the check (`cell`, `query`, `second_run`, `unsteady` or `error`), the suite, the topology (`local` or
`cluster`), the query unless the check is `cell`, and the reason. A `cell` or `query` entry may give
a `limit`, a fraction above the reference (0.3 is 30%): the gap is known up to it, and a failure
again beyond it.

```json
{"check": "query", "suite": "tpcds", "mode": "cluster", "query": "q91",
 "reason": "the scan's join probe is off by default: +40% here"}
```
 A listed failure is reported as
known and does not fail the run. To accept a trade (a default that helps some cells and costs a
query here), add its entry in the pull request that makes the trade, with the reason; to close a
gap, remove its entry. A listed check that no longer fails is reported, so that entries do not
outlive their gaps.

## Running it

- For a quick check, `gh workflow run scoreboard.yml --ref BRANCH` runs `smoke` against the last
  release and the last main that passed. Compare the arms within the run. The host size and
  number of repetitions differ from those of the full comparison.
- For a change to an engine default, run `gh workflow run scoreboard.yml --ref BRANCH -f plan=nightly`
  to measure every cell on the same size host as the nightly run. Use `-f anchors=v0.1.5` to add
  older releases. Only a `nightly` run on main can update the history and the last passing build.
- A pull request that changes `bench/scoreboard` or the workflow runs the `smoke` plan with the
  last release standing in for main. Test the launcher locally without AWS with
  `python3 -B -m unittest discover -s bench/scoreboard`.
- By hand, with `aws` credentials of that role and `gh`: `SCOREBOARD_AWS` and `GH_REPO` set,
  `nightly.py prepare`, `launch`, `wait`, then `score.py`, and `terminate` whatever happened, as
  the workflow's steps do.
- On any ARM64 Linux host with the tables: `run.py --arm main=PATH --arm main_b=PATH --arm
  release=PATH --plan nightly --tpcds-queries DIR --warehouse DIR --out OUT`, then `score.py OUT`
  with a `meta.json` there that names the arms' roles (the workflow's `Score` step writes one).

Each run's table is in its workflow summary; its rows, logs and summary are the run's artifact
and `s3://<bucket>/runs/<run>/`; `history/history.jsonl` there has one line per cell per night.

## Pull requests

A maintainer measures a pull request, from a fork or not, by adding the label `can be tested`, as
ClickHouse gates its checks. Scoreboard PR build (`.github/workflows/scoreboard-pr-build.yml`)
builds the pull request with no secrets and no AWS role. Scoreboard PR (`scoreboard-pr.yml`) then
runs as `main` has it, never as the pull request does:

- it checks with GitHub that the pull request is open at the commit that was built, and that
  someone who can write to the repository added the label after that commit was pushed
  (`approved.py`), and removes the label;
- it measures the build against `main`'s last passing build and the last release on a host whose
  instance profile reads `data/` and writes only `untrusted-runs/` in the bucket (see
  [aws/README.md](aws/README.md)), with the nightly plan;
- it comments the table on the pull request, and records nothing in the history.

So a maintainer adds the label again for each commit to measure. If it is still there, because the
build failed or a commit was pushed before it ended, remove it first: only adding it starts a build.

## What it costs, and what it uses

Manual workflow runs share one queue per plan across branches. At most one smoke run and
one full comparison can use hosts at the same time. Other manual jobs for that plan wait on
GitHub before starting a host. Scheduled runs and pull request checks have separate queues.

Manual workflow runs and smoke checks use Spot only. If every subnet lacks Spot capacity or the
host is reclaimed, the run fails without buying an on-demand replacement. Scheduled comparisons
and maintainer-approved pull request builds can still fall back to on-demand capacity.

The workflow assumes `SCOREBOARD_ROLE` to use the bucket and start and terminate instances
tagged `Application=lakeserve-scoreboard` in the region set in `config.json`. The repository
secret `SCOREBOARD_AWS` names the bucket, security group, subnets, image and instance profiles.
The security group has no inbound rules. Outside builds use the restricted profile described
above. See [aws/README.md](aws/README.md) for the JSON settings and IAM policy templates.
Use repository secrets for both settings to keep account details out of public logs.

## What it does not measure

Tables on object storage and the block cache; more than eight cores; a cluster on separate hosts;
concurrent queries; writes. Those need hosts of their own (`bench/modes`, `bench/reuse`, and the
others here); what the scoreboard holds is that the engine on local data, in both topologies, does
not get slower unnoticed.
