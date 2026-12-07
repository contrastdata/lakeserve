# The nightly scoreboard

Every night at 08:23 UTC the `Scoreboard` workflow builds main, starts a dedicated host, measures
main there against the last release and against the last main that passed, publishes a table, and
fails when main lost ground. A change is measured on its own hosts and suites; the scoreboard is
the one place where every night's main meets the same queries, the same files and the same rules.

## What runs

One `m8gd.2xlarge` (8 cores, 32 GiB, local NVMe; a spot instance when there is one) per run, which
the workflow starts and which terminates itself. On it, `run.py` runs each suite of the `nightly`
plan of `config.json` in two topologies, as `bench/modes` has them: `local`, one process, and
`cluster`, a coordinator with two workers pinned to half the cores each.

| Suite | Queries | Tables |
|---|---|---|
| `small` | the 12 short queries of `bench/modes/small.json` | TPC-H SF1 and SF10 |
| `tpch` | TPC-H's 22 (`bench/tpch`) | SF10 |
| `tpcds` | DataFusion's TPC-DS queries | SF10 |
| `clickbench` | ClickBench's 43 | `hits`, 100M rows |

The tables are local Iceberg tables written once (`seed.py`, by the release `data.writer` names)
and kept in the scoreboard's bucket: every night reads the same files, checked against their list.
A new `data.version` writes new ones.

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
  memory back from an operator and it spills;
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

- A branch, before it merges: `gh workflow run scoreboard.yml --ref BRANCH` builds the branch and
  measures it in main's place, against the last release and the last main that passed, on a host
  of its own; nothing is recorded. This is the measurement for a change of a default: its table
  shows every cell, not the one the change was made for. `-f plan=smoke` runs the short plan,
  `-f anchors=v0.1.5` adds older releases.
- A pull request that changes `bench/scoreboard` or the workflow runs the `smoke` plan with the
  last release standing in for main: it tests the scoreboard, not the engine.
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
  someone who can write to the repository added the label (`approved.py`);
- it measures the build against `main`'s last passing build and the last release on a host whose
  instance profile reads `data/` and writes only `untrusted-runs/` in the bucket (see
  [aws/README.md](aws/README.md)), with the nightly plan;
- it comments the table on the pull request, and records nothing in the history.

A push to the pull request removes the label (`scoreboard-pr-label.yml`), so a maintainer adds it
again for each commit to measure.

## What it costs, and what it uses

About an hour and three quarters of one host a night: some 0.20 USD as a spot instance, 0.80 USD
on demand. In AWS (the region of `config.json`, all tagged `Application=lakeserve-scoreboard`): a
bucket, and the role that the workflow assumes (the repository secret `SCOREBOARD_ROLE`), which
may start and terminate instances tagged so and use that bucket; the host's instance profile
(`config.json`), which reads and writes that bucket's `data/` and `runs/` only; the more
restricted instance profile of a pull request's host (`untrusted_instance_profile`); and a
security group without inbound rules. [aws/README.md](aws/README.md) has the IAM policies as
templates. The repository secret `SCOREBOARD_AWS` names the bucket, the security group and the
subnets, as JSON: `{"bucket": "...", "security_group": "sg-...", "subnets": ["subnet-...", ...],
"untrusted_instance_profile": "..."}`.
They are secrets so that the public logs never show them; variables of the same names also work.
The host reaches nothing else of the account, and nothing reaches the host.

## What it does not measure

Tables on object storage and the block cache; more than eight cores; a cluster on separate hosts;
concurrent queries; writes. Those need hosts of their own (`bench/modes`, `bench/reuse`, and the
others here); what the scoreboard holds is that the engine on local data, in both topologies, does
not get slower unnoticed.
