"""Compare synchronous inserts, adding definitions and merging all input files into one."""

import argparse
import json
import os
import shutil
import tempfile
import time
from pathlib import Path

import equality as engine
import text

# Use identical source rows and pinned Parquet settings within each comparison.
VARIANTS = (
    "ls_plain_small",
    "ls_text_small",
    "ls_text_pair",
    "ls_add_pair",
    "ch_plain",
    "ch_text",
    "ch_text_pair",
    "ch_add_pair",
)


def add_indexes(client):
    for name, column in (("by_message", "message"), ("by_team", "team")):
        if client.ch:
            client.query(
                f"ALTER TABLE tickets ADD INDEX {name} {column} TYPE text(tokenizer = splitByNonAlpha)"
            )
        else:
            client.query(f"CREATE INDEX {name} ON tickets USING text ({column})")


def compact(client, root, variant, before, pid):
    add = variant.endswith("_add_pair")
    data = root / "warehouse"
    original = set(data.rglob("*.parquet")) if not client.ch else set()
    result = {}
    if add:
        start = time.perf_counter()
        add_indexes(client)
        result["ddl_ms"] = (time.perf_counter() - start) * 1000
        if client.ch:
            if any(v != before[k] for k, v in text.active_parts(client).items()):
                raise RuntimeError("Adding definitions changed active parts")
        elif set(data.rglob("*.parquet")) != original or any(data.rglob("*.puffin")):
            raise RuntimeError("Adding definitions rewrote data or built a companion")

    with engine.cpu_seconds(pid) as cpu:
        start = time.perf_counter()
        if client.ch:
            # Include the interval in which an automatic merge could start.
            client.query("SYSTEM START MERGES tickets")
            client.query("OPTIMIZE TABLE tickets FINAL")
        else:
            status = client.query(
                "CALL system.rewrite_data_files(table => 'tickets', options => map('rewrite-all','true'))"
            )
        elapsed = time.perf_counter() - start

    if client.ch:
        after = text.active_parts(client)
        if bool(after["index_bytes"]) != (variant != "ch_plain"):
            raise RuntimeError(
                f"Unexpected secondary index coverage after merge: {after}"
            )
    else:
        paths = set(data.rglob("*.parquet")) - original
        if list(map(int, status[0][:2])) != [len(original), len(paths)]:
            raise RuntimeError(f"Unexpected rewrite counters: {status}")
        after = text.parquet_layout(paths, variant)
    if after["files"] != 1 or after["rows"] != before["rows"]:
        raise RuntimeError(f"Expected a single output with all input rows: {after}")
    result.update(
        output=after,
        seconds=elapsed,
        cpu=cpu,
        rows_per_second=after["rows"] / elapsed,
    )
    return result


def benchmark(variant, binary, inputs, root, data, args):
    ch = variant.startswith("ch_")
    load_variant = variant
    if variant.endswith("_add_pair"):
        load_variant = "ch_plain" if ch else "ls_plain_small"
    with engine.server(root, binary, ch, inputs) as (port, pid):
        writer = engine.Client(port, ch)
        try:
            before = text.load(writer, load_variant, inputs, root, args, pid)
            merge = compact(writer, root, variant, before, pid)
        finally:
            writer.conn.close()
        reader = engine.Client(port, ch)
        plans = {}
        try:
            _, _, _, queries, _ = text.workload(data, ch, args)
            for query in queries:
                engine.lookup(reader, query)
                kind, sql, _ = query
                explain = "EXPLAIN indexes=1 " if ch else "EXPLAIN ANALYZE "
                plan = "\n".join(r[0] for r in reader.query(explain + sql))
                plans[kind] = plan
                if not variant.endswith("_pair"):
                    continue
                if ch:
                    if any(
                        f"__text_index_by_{f}_" not in plan for f in ("team", "message")
                    ):
                        raise RuntimeError(f"Expected both indexes in {kind}: {plan}")
                elif kind.startswith("count_"):
                    if "DataSourceExec" in plan or ".parquet" in plan:
                        raise RuntimeError(
                            f"Expected index-only count in {kind}: {plan}"
                        )
                elif data[-1][kind][0] and (
                    "equality_index_files_direct=1" not in plan or "has_token(" in plan
                ):
                    raise RuntimeError(
                        f"Expected direct read after rewrite in {kind}: {plan}"
                    )
        finally:
            reader.conn.close()
    print(
        f"{variant}  insert {before['rows_per_second']:,.0f} rows/s  "
        f"merge {merge['rows_per_second']:,.0f} rows/s  "
        f"{before['files']} inputs -> {merge['output']['files']} output",
        flush=True,
    )
    result = {"load": before, "merge": merge, "plans": plans}
    if args.verify_iceberg and not ch:
        result["duckdb"] = engine.verify_iceberg(
            inputs, root, args, "tickets", rewritten=True
        )
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lakeserve", default="lakeserve")
    parser.add_argument("--clickhouse", default="clickhouse")
    parser.add_argument("--variants", nargs="+", choices=VARIANTS, default=VARIANTS)
    parser.add_argument("--rows", type=int, default=65536, help="Rows per file")
    parser.add_argument("--parts", type=int, default=8)
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--verify-iceberg", action="store_true")
    parser.add_argument("--out", type=Path, default=Path("construction.json"))
    args = parser.parse_args()
    if len(set(args.variants)) != len(args.variants):
        parser.error("Choose each variant at most once")
    if (
        args.parts < 2
        or args.rows < 16
        or args.rows % 16
        or args.rows * args.parts < 48
        or args.parts * args.rows // 16 * 3 > 2**32
    ):
        parser.error(
            "Use at least two inputs, a multiple of 16 rows per input and enough distinct 32-bit keys"
        )
    args.clients = [1]
    args.warmup = args.samples = args.aggregate_samples = 1
    args.cross_column = True
    report = {"options": vars(args), "variants": {}}
    with tempfile.TemporaryDirectory(dir=os.getenv("SCRATCH")) as tmp:
        tmp = Path(tmp).absolute()
        inputs = tmp / "inputs"
        inputs.mkdir()
        data, report["fixture"] = text.generate(inputs, args)
        for variant in args.variants:
            command = args.clickhouse if variant.startswith("ch_") else args.lakeserve
            binary = shutil.which(command)
            if binary is None:
                parser.error(f"Missing executable {command}")
            with tempfile.TemporaryDirectory(dir=tmp) as folder:
                report["variants"][variant] = benchmark(
                    variant, Path(binary).absolute(), inputs, Path(folder), data, args
                )
            args.out.write_text(json.dumps(report, default=str, indent=2) + "\n")


if __name__ == "__main__":
    main()
