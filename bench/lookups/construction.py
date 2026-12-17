"""Compare synchronous inserts, compaction and materializing indexes on existing files."""

import argparse
import hashlib
import json
import os
import re
import shutil
import tempfile
import time
from pathlib import Path

import equality as engine
import text

# Use identical source rows and pinned Parquet settings within each comparison.
MERGE = (
    "ls_plain_small",
    "ls_text_small",
    "ls_text_pair",
    "ls_add_pair",
    "ch_plain",
    "ch_text",
    "ch_text_pair",
    "ch_add_pair",
)
MATERIALIZE = ("ls_materialize_pair", "ch_materialize_pair")


def add_indexes(client):
    for name, column in (("by_message", "message"), ("by_team", "team")):
        if client.ch:
            client.query(
                f"ALTER TABLE tickets ADD INDEX {name} {column} TYPE text(tokenizer = splitByNonAlpha)"
            )
        else:
            client.query(f"CREATE INDEX {name} ON tickets USING text ({column})")


def parquet_hashes(data):
    return {p: hashlib.sha256(p.read_bytes()).digest() for p in data.rglob("*.parquet")}


def check_materialization(client, data, hashes, before, status):
    if parquet_hashes(data) != hashes:
        raise RuntimeError("Materialization changed the Parquet paths or contents")
    companions = list(data.rglob("ls-index-*.puffin"))
    indexes = engine.verify_puffins(companions, [2, 3])
    files, size = before["files"], before["bytes"]
    written = indexes["sidecar_bytes"]
    expected = [files, size, files, 0, written, 0, 0]
    if (
        len(companions) != files
        or list(map(int, status[0][:-1])) != expected
        or status[0][-1] is None
    ):
        raise RuntimeError(f"Unexpected materialization counters: {status}")
    # Both declarations share the same companion. Each must cover all original rows.
    report = client.query("SHOW INDEXES EXTENDED VERIFY FROM tickets", named=True)
    if sorted(row["index_name"] for row in report) != ["by_message", "by_team"] or any(
        int(row["indexed_files"]) != files
        or int(row["indexed_rows"]) != before["rows"]
        or int(row["index_bytes"]) != written
        or int(row["unreadable_files"]) != 0
        or row["snapshot_id"] != status[0][-1]
        for row in report
    ):
        raise RuntimeError(f"Unexpected verified coverage: {report}")
    repeat = client.query("ALTER TABLE tickets MATERIALIZE INDEX by_team")
    if list(map(int, repeat[0][:-1])) != [0] * 7 or repeat[0][-1] is not None:
        raise RuntimeError(f"Expected no remaining work: {repeat}")
    return {"files": files, "rows": before["rows"], "bytes": size + written, **indexes}


def maintain(client, root, variant, before, pid):
    materialize = variant in MATERIALIZE
    data = root / "warehouse"
    original = set(data.rglob("*.parquet")) if not client.ch else set()
    result = {}
    if materialize or variant.endswith("_add_pair"):
        start = time.perf_counter()
        add_indexes(client)
        result["ddl_ms"] = (time.perf_counter() - start) * 1000
        if client.ch:
            if any(v != before[k] for k, v in text.active_parts(client).items()):
                raise RuntimeError("Adding definitions changed active parts")
        elif set(data.rglob("*.parquet")) != original or any(data.rglob("*.puffin")):
            raise RuntimeError("Adding definitions rewrote data or built a companion")

    if materialize:
        if client.ch:
            # Mutations need the merge scheduler. Exclude ordinary merges from this arm.
            client.query(
                "ALTER TABLE tickets MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool=1, "
                "max_bytes_to_merge_at_min_space_in_pool=1"
            )
        else:
            hashes = parquet_hashes(data)

    with engine.cpu_seconds(pid) as cpu:
        start = time.perf_counter()
        if client.ch:
            # Include the interval in which an automatic merge could start.
            client.query("SYSTEM START MERGES tickets")
            if materialize:
                client.query(
                    "ALTER TABLE tickets MATERIALIZE INDEX by_message, "
                    "MATERIALIZE INDEX by_team SETTINGS mutations_sync=1"
                )
            else:
                client.query("OPTIMIZE TABLE tickets FINAL")
        elif materialize:
            status = client.query(
                "CALL system.materialize_index('tickets', 'by_message', "
                f"max_files => {before['files']}, max_bytes => {before['bytes']})"
            )
        else:
            status = client.query(
                "CALL system.rewrite_data_files(table => 'tickets', options => map('rewrite-all','true'))"
            )
        elapsed = time.perf_counter() - start

    if client.ch:
        after = text.active_parts(client)
        if bool(after["index_bytes"]) != (variant != "ch_plain"):
            raise RuntimeError(f"Unexpected secondary index coverage: {after}")
        if materialize:
            indexed = client.query(
                "SELECT name FROM system.data_skipping_indices WHERE table='tickets' "
                "AND data_compressed_bytes > 0 ORDER BY name"
            )
            if indexed != [["by_message"], ["by_team"]]:
                raise RuntimeError(
                    f"Expected both indexes after materialization: {indexed}"
                )
    elif materialize:
        after = check_materialization(client, data, hashes, before, status)
    else:
        paths = set(data.rglob("*.parquet")) - original
        if list(map(int, status[0][:2])) != [len(original), len(paths)]:
            raise RuntimeError(f"Unexpected rewrite counters: {status}")
        after = text.parquet_layout(paths, variant)
    expected = before["files"] if materialize else 1
    if after["files"] != expected or after["rows"] != before["rows"]:
        raise RuntimeError(f"Expected {expected} outputs with all input rows: {after}")
    result.update(
        output=after,
        seconds=elapsed,
        cpu=cpu,
        rows_per_second=after["rows"] / elapsed,
    )
    return result


def benchmark(variant, binary, inputs, root, data, args):
    ch = variant.startswith("ch_")
    action = "materialize" if variant in MATERIALIZE else "merge"
    load_variant = variant
    if variant in MATERIALIZE or variant.endswith("_add_pair"):
        load_variant = "ch_plain" if ch else "ls_plain_small"
    with engine.server(root, binary, ch, inputs) as (port, pid):
        writer = engine.Client(port, ch)
        try:
            before = text.load(writer, load_variant, inputs, root, args, pid)
            maintenance = maintain(writer, root, variant, before, pid)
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
                    not re.search(r"equality_index_files_direct=[1-9]\d*\b", plan)
                    or "equality_index_files_fallback=0" not in plan
                    or "has_token(" in plan
                ):
                    raise RuntimeError(
                        f"Expected direct read after {action} in {kind}: {plan}"
                    )
        finally:
            reader.conn.close()
    print(
        f"{variant}  insert {before['rows_per_second']:,.0f} rows/s  "
        f"{action} {maintenance['rows_per_second']:,.0f} rows/s  "
        f"files {before['files']} -> {maintenance['output']['files']}",
        flush=True,
    )
    result = {"load": before, action: maintenance, "plans": plans}
    if args.verify_iceberg and not ch:
        result["duckdb"] = engine.verify_iceberg(
            inputs, root, args, "tickets", rewritten=True
        )
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lakeserve", default="lakeserve")
    parser.add_argument("--clickhouse", default="clickhouse")
    parser.add_argument(
        "--variants", nargs="+", choices=MERGE + MATERIALIZE, default=MERGE
    )
    parser.add_argument("--rows", type=int, default=65536, help="Rows per file")
    parser.add_argument("--parts", type=int, default=8)
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--verify-iceberg", action="store_true")
    parser.add_argument("--out", type=Path, default=Path("construction.json"))
    args = parser.parse_args()
    if len(set(args.variants)) != len(args.variants):
        parser.error("Choose each variant at most once")
    if "ls_materialize_pair" in args.variants and args.parts > 1024:
        parser.error("A single Lakeserve materialization can select at most 1024 files")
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
