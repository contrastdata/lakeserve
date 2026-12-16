"""Measure literal, case-sensitive token lookup and aggregate filters on support messages.

Run from the LakeServe checkout with bench/lookups/equality.py available, or place
that module beside this script. The workload uses the same local HTTP setup,
cache controls and per-request answer checks as the equality benchmark.
"""

import argparse
import json
import os
import platform
import random
import re
import shutil
import subprocess
import tempfile
import time
from math import ceil
from pathlib import Path
from statistics import median

import equality as engine
import pyarrow as pa
import pyarrow.parquet as pq

LS = {
    "ls_plain": {},
    "ls_text": {},
    "ls_plain_small": engine.SMALL,
    "ls_text_small": engine.SMALL,
    "ls_text_pair": engine.SMALL,
}
CH_MESSAGE = ", INDEX by_message message TYPE text(tokenizer = splitByNonAlpha)"
CH = {
    "ch_plain": "",
    "ch_text": CH_MESSAGE,
    "ch_text_pair": CH_MESSAGE
    + ", INDEX by_team team TYPE text(tokenizer = splitByNonAlpha)",
}
HITS = 8
KINDS = ("adjacent", "scattered", "miss")
# The case and plural forms are deliberately separate tokens from 'timeout'.
STATES = (
    "timeout",
    "rejected",
    "success",
    "dropped",
    "timeouts",
    "Timeout",
    "recovered",
    "retry",
)
SERVICES = (
    "invoices",
    "downloads",
    "reports",
    "billing",
    "onboarding",
    "uploads",
    "exports",
    "notifications",
)
TASKS = (
    "open account",
    "update balance",
    "process payment",
    "attach receipt",
    "renew plan",
    "save template",
)
TEAMS = (
    "support",
    "operations",
    "customer success",
    "billing",
    "security",
    "engineering",
    "sales",
)


def token(key):
    # A bijection on 32-bit IDs. Miss probes land inside the dictionary's key space.
    return f"case{(key * 2654435761 + 17) & 0xFFFFFFFF:08x}"


def generate(inputs, args):
    """Half the tickets have consecutive updates. The rest recur in eight rounds."""
    half = args.rows // 2
    per_kind = args.parts * half // HITS
    probe_rng = random.Random(args.seed)
    # Build answer sets from the generated rows, independently of either SQL engine.
    keys = iter(
        probe_rng.sample(
            range(per_kind), 1 + args.warmup + args.samples * len(args.clients)
        )
    )
    expected = {}
    aggregate = {
        name: [0, 0]
        for name in (
            "escalated",
            "timeout",
            "both",
            "either",
            "overlap",
            "grouped",
            "residual",
            "all",
            "cross_and",
            "cross_or",
        )
    }
    bytes_in = 0

    def probes(n):
        items = []
        for _ in range(n):
            key = next(keys)
            for k, kind in enumerate(KINDS):
                needle = token(key + k * per_kind)
                expected[needle] = []
                items.append((kind, needle))
        probe_rng.shuffle(items)
        return items

    first = probes(1)
    warmup = probes(args.warmup)
    mixes = [probes(args.samples) for _ in args.clients]
    # Keep the input independent of --samples, --warmup and --clients.
    rng = random.Random(args.seed + 1)
    for part in range(args.parts):
        teams, messages = [], []
        events = range(part * args.rows, (part + 1) * args.rows)
        for offset, event in enumerate(events):
            if offset < half:
                i = (part * half + offset) // HITS
            else:
                i = per_kind + (part * half + offset - half) % per_kind
            key = token(i)
            team = rng.choice(TEAMS)
            status = rng.choice(STATES)
            action = "escalated" if rng.randrange(1024) == 0 else "reviewed"
            service = rng.choice(SERVICES)
            message = (
                f"Customer ticket {key}: {service} reported {status} attempting to "
                f"{rng.choice(TASKS)} on node-{rng.randrange(2048)} after {rng.randrange(5000)} ms. "
                f"Request {action} by agent {rng.randrange(1024)}."
            )
            teams.append(team)
            messages.append(message)
            bytes_in += len(message)
            if key in expected:
                expected[key].append([str(event), team, message])
            a, b = status == "timeout", action == "escalated"
            for word, keep in (
                ("timeout", a),
                ("escalated", b),
                ("both", a and b),
                ("either", a or b),
                ("overlap", a or service == "invoices"),
                ("grouped", (a or b) and (service == "invoices" or b)),
                ("residual", a and event % 7 == 3),
                ("all", True),
                ("cross_and", a and team == "engineering"),
                ("cross_or", a or team == "engineering"),
            ):
                if keep:
                    aggregate[word][0] += 1
                    aggregate[word][1] += event
        table = pa.table({"event_id": events, "team": teams, "message": messages})
        pq.write_table(
            table,
            inputs / f"part{part}.parquet",
            row_group_size=8192,
            compression="zstd",
        )
    for kind, needle in first + warmup + [p for mix in mixes for p in mix]:
        if len(expected[needle]) != (0 if kind == "miss" else HITS):
            raise ValueError(f"Bad fixture for {kind}: {needle}")
        expected[needle].sort()
    if not aggregate["escalated"][0]:
        raise ValueError("Use more rows to include at least one escalated ticket")
    return (first, warmup, mixes, expected, aggregate), {
        "message_bytes": bytes_in,
        "aggregate_count_and_sum": aggregate,
        "unique_case_tokens": per_kind * 2,
        "updates_per_ticket": HITS,
    }


def workload(data, ch, args):
    first, warmup, mixes, expected, aggregate = data
    function = "hasToken" if ch else "has_token"

    def select(entries):
        return [
            (
                kind,
                f"SELECT event_id, team, message FROM tickets WHERE {function}(message, '{needle}')",
                expected[needle],
            )
            for kind, needle in entries
        ]

    def has(word):
        return f"{function}(message, '{word}')"

    a, b = has("timeout"), has("escalated")
    predicates = {
        "escalated": b,
        "timeout": a,
        "both": f"{a} AND {b}",
        "either": f"{a} OR {b}",
        "overlap": f"{a} OR {has('invoices')}",
        "residual": f"{a} AND event_id % 7 = 3",
        "all": has("Customer"),
    }
    if args.cross_column:
        team = f"{function}(team, 'engineering')"
        predicates = {"cross_and": f"{a} AND {team}", "cross_or": f"{a} OR {team}"}
    aggregates = []
    for name, predicate in predicates.items():
        n, total = aggregate[name]
        sql = f"SELECT count(*), sum(event_id) FROM tickets WHERE {predicate}"
        aggregates.append((name, sql, [[str(n), str(total) if n or ch else None]]))
    if args.cross_column:
        count_filters = [(f"count_{k}", k, v) for k, v in predicates.items()]
    else:
        count_filters = [
            ("only_count", "timeout", a),
            ("count_both", "both", predicates["both"]),
            ("count_overlap", "overlap", predicates["overlap"]),
            (
                "count_grouped",
                "grouped",
                f"({a} OR {b}) AND ({has('invoices')} OR {b})",
            ),
        ]
    for name, key, condition in count_filters:
        aggregates.append(
            (
                name,
                f"SELECT count(*) FROM tickets WHERE {condition}",
                [[str(aggregate[key][0])]],
            )
        )
    counts = aggregates * args.aggregate_samples
    random.Random(args.seed).shuffle(counts)
    return (
        select(first),
        select(warmup),
        [select(mix) for mix in mixes],
        aggregates,
        counts,
    )


def active_parts(client):
    row = client.query("""
        SELECT count(), sum(rows), sum(bytes_on_disk),
               sum(secondary_indices_compressed_bytes + secondary_indices_marks_bytes)
        FROM system.parts WHERE active AND table='tickets'""")[0]
    files, rows, size, index = map(int, row)
    return {"files": files, "rows": rows, "bytes": size, "index_bytes": index}


def parquet_layout(paths, variant):
    fields = [3] if variant.startswith("ls_text") else []
    if variant.endswith("_pair"):
        fields = [2, 3]
    indexes = engine.verify_companions(paths, fields)
    return {
        "files": len(paths),
        "rows": sum(pq.read_metadata(path).num_rows for path in paths),
        "bytes": sum(path.stat().st_size for path in paths) + indexes["sidecar_bytes"],
        **indexes,
    }


def load(client, variant, inputs, root, args, pid):
    run = client.query
    if client.ch:
        run(f"""CREATE TABLE tickets (event_id Int64 CODEC(ZSTD(3)), team String CODEC(ZSTD(3)),
               message String CODEC(ZSTD(3)) {CH[variant]}) ENGINE = MergeTree ORDER BY event_id""")
        run("SYSTEM STOP MERGES tickets")
    else:
        options = {"lakeserve.maintenance.enabled": "false", **LS[variant]}
        if variant != "ls_text":
            options["write.parquet.bloom-filter-enabled.default"] = "false"
        props = ", ".join(f"'{k}'='{v}'" for k, v in options.items())
        run(
            f"CREATE TABLE tickets (event_id BIGINT, team STRING, message STRING) USING iceberg TBLPROPERTIES ({props})"
        )
        if variant.startswith("ls_text"):
            run("CREATE INDEX by_message ON tickets USING text (message)")
        if variant == "ls_text_pair":
            run("CREATE INDEX by_team ON tickets USING text (team)")
        run("SET datafusion.execution.target_partitions=1")
    inserts = []
    with engine.cpu_seconds(pid) as cpu:
        for i in range(args.parts):
            path = inputs / f"part{i}.parquet"
            source = (
                f"file('{path.name}', Parquet)" if client.ch else f"parquet.`{path}`"
            )
            start = time.perf_counter()
            run(f"INSERT INTO tickets SELECT * FROM {source}")
            inserts.append(time.perf_counter() - start)
    if client.ch:
        layout = active_parts(client)
        if variant.startswith("ch_text") and not layout["index_bytes"]:
            raise RuntimeError("No ClickHouse text index bytes found")
    else:
        layout = parquet_layout(list((root / "warehouse").rglob("*.parquet")), variant)
    if layout["files"] != args.parts or layout["rows"] != args.parts * args.rows:
        raise RuntimeError(f"Unexpected layout: {layout}")
    return dict(
        insert_seconds=inserts,
        insert_cpu=cpu,
        rows_per_second=layout["rows"] / sum(inserts),
        **layout,
    )


def measure(http, ch, clients, probes, pid, kinds):
    previous = engine.KINDS
    try:
        engine.KINDS = kinds
        values = engine.measure(http, ch, clients, probes, pid)
    finally:
        engine.KINDS = previous
    combined = sorted(ms for samples in values["ms"].values() for ms in samples)
    values.update(
        requests=len(combined),
        p50_ms=median(combined),
        p95_ms=combined[ceil(len(combined) * 0.95) - 1],
    )
    return values


def check_plans(variant, plans):
    for kind in ("adjacent", "scattered"):
        plan = plans[kind]
        if variant.startswith("ch_text"):
            if "__text_index_by_message_" not in plan:
                raise RuntimeError(
                    f"ClickHouse did not use direct text index read for {kind}:\n{plan}"
                )
        elif variant.startswith("ls_text") and (
            "equality_index_files_fallback=0" not in plan
            or not re.search(rf"equality_index_candidate_rows={HITS}\b", plan)
        ):
            raise RuntimeError(
                f"Expected {HITS} indexed rows without fallback for {kind}:\n{plan}"
            )


def benchmark(variant, binary, inputs, root, data, args):
    ch = variant in CH
    first, warmup, mixes, aggregates, counts = workload(data, ch, args)
    with engine.server(root, binary, ch, inputs) as (http, pid):
        client = engine.Client(http, ch)
        try:
            result = load(client, variant, inputs, root, args, pid)
        finally:
            client.conn.close()
        client = engine.Client(http, ch)
        try:
            client.query("SELECT 1")
            result["first_ms"] = engine.lookup(
                client, next(p for p in first if p[0] == "adjacent")
            )[1]
            print(
                f"{variant}  {result['rows_per_second']:,.0f} rows/s  "
                f"{result['bytes'] / result['rows']:.1f} B/row  first {result['first_ms']:.2f} ms",
                flush=True,
            )
            for probe in warmup:
                engine.lookup(client, probe)
            explain = "EXPLAIN indexes=1, projections=1 " if ch else "EXPLAIN ANALYZE "
            plans = {
                kind: "\n".join(row[0] for row in client.query(explain + sql))
                for kind, sql, _ in first
            }
            check_plans(variant, plans)
            result["reads"] = [
                measure(http, ch, n, mix, pid, KINDS)
                for n, mix in zip(args.clients, mixes, strict=True)
            ]
            # Warm and verify the count filters separately so a broad scan cannot
            # prewarm every Parquet page ahead of the rare-ticket measurements.
            for kind, sql, expected in aggregates:
                engine.lookup(client, (kind, sql, expected))
                plans[kind] = "\n".join(row[0] for row in client.query(explain + sql))
            if args.require_direct and variant == "ch_text_pair" and args.cross_column:
                for kind, _, _ in aggregates:
                    if any(
                        f"__text_index_by_{field}_" not in plans[kind]
                        for field in ("message", "team")
                    ):
                        raise RuntimeError(
                            f"Expected both ClickHouse text indexes for {kind}: {plans[kind]}"
                        )
            if (
                args.require_direct
                and variant.startswith("ls_text")
                and (not args.cross_column or variant == "ls_text_pair")
            ):
                for kind, _, _ in aggregates:
                    plan = plans[kind]
                    if kind == "only_count" or kind.startswith("count_"):
                        if "DataSourceExec" in plan or ".parquet" in plan:
                            raise RuntimeError(
                                f"Expected index-only count for {kind}: {plan}"
                            )
                    elif data[-1][kind][0] and (
                        "equality_index_files_fallback=0" not in plan
                        or not re.search(r"equality_index_files_direct=[1-9]", plan)
                        or "has_token(" in plan
                    ):
                        raise RuntimeError(
                            f"Expected direct token read for {kind}: {plan}"
                        )
            result["plans"] = plans
            kinds = [p[0] for p in aggregates]
            result["aggregates"] = measure(http, ch, 1, counts, pid, kinds)
            result["concurrent_aggregates"] = [
                measure(http, ch, n, counts, pid, kinds) for n in args.aggregate_clients
            ]
        finally:
            client.conn.close()
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--cross-column",
        action="store_true",
        help="Measure AND, OR and counts across team and message",
    )
    parser.add_argument(
        "--require-direct",
        action="store_true",
        help="Check that aggregates avoid reading messages",
    )
    parser.add_argument(
        "--verify-iceberg",
        action="store_true",
        help="Check all LakeServe snapshots with DuckDB",
    )
    parser.add_argument("--lakeserve", default="lakeserve")
    parser.add_argument("--clickhouse", default="clickhouse")
    parser.add_argument("--variants", nargs="+", choices=(*LS, *CH), default=(*LS, *CH))
    parser.add_argument("--parts", type=int, default=8)
    parser.add_argument("--rows", type=int, default=65536, help="Rows per file")
    parser.add_argument(
        "--samples", type=int, default=32, help="Probes per rare shape and concurrency"
    )
    parser.add_argument(
        "--aggregate-samples",
        type=int,
        default=20,
        help="Count probes per shape, one client",
    )
    parser.add_argument(
        "--aggregate-clients",
        type=int,
        nargs="+",
        default=[],
        help="Also repeat aggregate mix in parallel",
    )
    parser.add_argument("--warmup", type=int, default=4)
    parser.add_argument("--clients", type=int, nargs="+", default=[1, 8])
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--out", type=Path, default=Path("token-bench.json"))
    args = parser.parse_args()
    if (
        min(
            args.parts,
            args.rows,
            args.samples,
            args.aggregate_samples,
            args.warmup,
            *args.clients,
            *args.aggregate_clients,
        )
        < 1
        or args.rows % (2 * HITS)
        or args.parts * args.rows // (2 * HITS)
        < 1 + args.warmup + args.samples * len(args.clients)
        or args.parts * args.rows // HITS * 3 // 2 > 2**32
        or max(args.clients) > len(KINDS) * args.samples
        or max(args.aggregate_clients, default=0)
        > (4 if args.cross_column else 11) * args.aggregate_samples
    ):
        parser.error(
            "Check positive counts, rows divisible by 16 and enough distinct keys for each client"
        )
    if len(set(args.variants)) < len(args.variants):
        parser.error("Each variant must be listed once")
    report = {
        "options": vars(args),
        "platform": platform.platform(),
        "cpus": os.cpu_count(),
        "pyarrow": pa.__version__,
        "variants": {},
    }
    with tempfile.TemporaryDirectory(dir=os.getenv("SCRATCH"), prefix="token-") as tmp:
        tmp = Path(tmp).absolute()
        inputs = tmp / "inputs"
        inputs.mkdir()
        data, report["fixture"] = generate(inputs, args)
        for variant in args.variants:
            name = args.clickhouse if variant in CH else args.lakeserve
            found = shutil.which(name)
            if not found:
                parser.error(f"Missing executable {name}")
            binary = Path(found).absolute()
            with tempfile.TemporaryDirectory(dir=tmp) as work:
                version = subprocess.check_output(
                    [binary, "--version"], text=True
                ).strip()
                before = os.getloadavg()
                result = benchmark(variant, binary, inputs, Path(work), data, args)
                if args.verify_iceberg and variant in LS:
                    result["duckdb"] = engine.verify_iceberg(
                        inputs, Path(work), args, table="tickets"
                    )
                result.update(
                    version=version,
                    loadavg_before=before,
                    loadavg_after=os.getloadavg(),
                )
                report["variants"][variant] = result
                args.out.write_text(json.dumps(report, default=str, indent=2) + "\n")


if __name__ == "__main__":
    main()
