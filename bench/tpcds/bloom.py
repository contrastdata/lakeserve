"""Compare the default Iceberg Bloom filters against disabled filters on TPC-DS.

Run on a dedicated host with Lakeserve's two fork checkouts beside its repository.
Source ci/glue-catalog.env and export LAKESERVE=/path/to/lakeserve. Use two new Glue
namespaces, a new S3 prefix, and a new local directory. The source remains read-only.
The caller owns cleanup of the two namespaces, their data, and the local cache.
"""

import argparse
from collections import defaultdict
import json
import pathlib
import re
from statistics import median
import sys
import time

from pyiceberg.catalog import load_catalog

BENCH = pathlib.Path(__file__).resolve().parents[1]
sys.path[:0] = [str(BENCH / "history"), str(BENCH / "datagen")]
from rewrite import REGION, checksums, sort_columns, write  # noqa: E402
from run import Server, queries, timed  # noqa: E402


def record(path, **values):
    with path.open("a") as log:
        log.write(json.dumps(values) + "\n")


def load(args, catalog, databases):
    for db in databases.values():
        catalog.create_namespace(db)
    with Server(str(args.out / "writer"), {}, str(args.out / "writer.log")) as server:
        spark = server.spark
        for index, (_, name) in enumerate(sorted(catalog.list_tables(args.source))):
            source_name = f"{args.source}.{name}"
            table = catalog.load_table(source_name)
            snapshot = table.current_snapshot().snapshot_id
            columns = spark.table(source_name).columns
            reference = checksums(spark, source_name, columns)
            for arm in (["off", "on"] if index % 2 == 0 else ["on", "off"]):
                db = databases[arm]
                target = f"{db}.{name}"
                properties = {k: v for k, v in table.properties.items()
                              if k.startswith("write.") and "bloom-filter" not in k}
                properties["write.parquet.bloom-filter-enabled.default"] = str(arm == "on").lower()
                catalog.create_table(
                    target, schema=table.schema(), location=f"{args.prefix.rstrip('/')}/{arm}/{name}",
                    sort_order=table.sort_order(), partition_spec=table.spec(), properties=properties,
                )
                start = time.monotonic()
                write(spark, source_name, target, sort_columns(table))
                elapsed = time.monotonic() - start
                if checksums(spark, target, columns) != reference:
                    raise ValueError(f"{target} differs from {source_name}")
                if catalog.load_table(source_name).current_snapshot().snapshot_id != snapshot:
                    raise ValueError(f"{source_name} changed during the comparison")
                files = catalog.load_table(target).inspect.files().to_pylist()
                record(args.out / "writes.jsonl", arm=arm, table=name, seconds=elapsed,
                       rows=reference[0], files=len(files), snapshot=snapshot,
                       bytes=sum(f["file_size_in_bytes"] for f in files))


def measure(args, databases, same_files=False):
    prefix = "reads" if same_files else "queries"
    for r in range(args.rounds):
        for arm in (["off", "on"] if r % 2 == 0 else ["on", "off"]):
            name = f"{prefix}-{r}-{arm}"
            database = databases["on" if same_files else arm]
            env = {"LAKESERVE_PARQUET__BLOOM_FILTER_ON_READ": str(arm == "on").lower()} if same_files else {}
            with Server(str(args.out / name), env, str(args.out / f"{name}.log")) as server:
                spark = server.spark
                spark.sql(f"USE {database}").collect()
                for p in range(2):
                    for query, sql in queries("tpcds", database):
                        seconds, rows, digest, error = timed(spark, sql, args.timeout)
                        record(args.out / f"{prefix}.jsonl", round=r, arm=arm, pass_id=p,
                               query=query, seconds=seconds, rows=rows, digest=digest, error=error)
                        if error == "stuck":
                            raise RuntimeError(f"{name} {query} did not stop")


def summarize(out, rounds, query_ids, prefix="queries"):
    """Pair complete, answer-matched rounds and flag every excluded query."""
    runs = defaultdict(dict)
    for line in (out / f"{prefix}.jsonl").read_text().splitlines():
        row = json.loads(line)
        key = row["round"], row["pass_id"], row["arm"]
        observations = runs[row["query"]]
        if key in observations:
            raise ValueError(f"duplicate timing for {row['query']} {key}")
        observations[key] = row
    excluded = {}
    totals = defaultdict(float)
    for q in query_ids:
        observations = runs[q]
        errors = sorted({r["error"] for r in observations.values() if r["error"]})
        if len(observations) != rounds * 4 or errors:
            excluded[q] = errors or ["missing timing"]
            continue
        if len({(r["rows"], r["digest"]) for r in observations.values()}) != 1:
            excluded[q] = ["different answers across arms or repetitions"]
            continue
        for key, row in observations.items():
            totals[key] += row["seconds"]
    summary = {"queries_compared": len(query_ids) - len(excluded), "excluded": excluded}
    if totals:
        for p, name in enumerate(["first_pass", "warm_pass"]):
            pairs = [(totals[r, p, "off"], totals[r, p, "on"]) for r in range(rounds)]
            summary[name] = {"paired_seconds_off_on": pairs,
                             "median_on_over_off": median(on / off for off, on in pairs)}
    (out / f"{prefix}-summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", help="source Glue namespace")
    parser.add_argument("namespace", help="base for two new namespaces, suffixed _off and _on")
    parser.add_argument("prefix", help="unused S3 prefix for rewritten tables")
    parser.add_argument("out", type=pathlib.Path)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument("--compare-reads", action="store_true",
                        help="also compare Bloom reads off/on on the same filtered files")
    args = parser.parse_args()
    if not all(re.fullmatch(r"[a-z][a-z0-9_]*", n) for n in [args.source, args.namespace]):
        parser.error("namespace names must be lowercase SQL identifiers")
    if not args.prefix.startswith("s3://") or args.rounds < 1 or args.timeout < 1:
        parser.error("provide an S3 prefix, positive rounds and positive timeout")
    databases = {arm: f"{args.namespace}_{arm}" for arm in ("off", "on")}
    catalog = load_catalog("glue", **{"type": "glue", "glue.region": REGION})
    existing = {n for (n,) in catalog.list_namespaces()}
    if existing.intersection(databases.values()):
        parser.error("both destination namespaces must be new")
    args.out.mkdir(parents=True, exist_ok=False)
    load(args, catalog, databases)
    measure(args, databases)
    query_ids = [q for q, _ in queries("tpcds", databases["on"])]
    summary = summarize(args.out, args.rounds, query_ids)
    print(json.dumps(summary, indent=2))
    excluded = bool(summary["excluded"])
    if args.compare_reads:
        measure(args, databases, same_files=True)
        reads = summarize(args.out, args.rounds, query_ids, prefix="reads")
        print(json.dumps(reads, indent=2))
        excluded |= bool(reads["excluded"])
    if excluded:
        raise SystemExit("see the summary JSON for excluded queries")


if __name__ == "__main__":
    main()
