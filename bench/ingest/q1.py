"""Question 1: ingest throughput, acknowledgement latency and visibility lag.

Closed-loop matrix (clients x batch x width) per engine mode, then an open-loop ramp at 32 clients
to find the sustainable rate. One fresh server and table per engine mode.

    python3 q1.py --modes ls-b-durable,ls-b-published,ls-b-insert,ls-m-insert,ch-async1,ch-async0 --out DIR
"""

from __future__ import annotations

import argparse
import json
import shutil
import time
from pathlib import Path

import lib

MODES = {
    # name: (engine, binary, generator mode)
    "ls-b-durable": ("ls", "lakeserve-b3d87ed", "durable"),
    "ls-b-published": ("ls", "lakeserve-b3d87ed", "published"),
    "ls-b-insert": ("ls", "lakeserve-b3d87ed", "insert"),
    "ls-m-insert": ("ls", "lakeserve-a08afac", "insert"),
    "ls-n-durable": ("ls", lib.LS_BRANCH_BIN, "durable"),
    "ls-n-published": ("ls", lib.LS_BRANCH_BIN, "published"),
    "ls-n-insert": ("ls", lib.LS_BRANCH_BIN, "insert"),
    "ch-async1": ("ch", None, "async1"),
    "ch-async0": ("ch", None, "async0"),
}


def ramp_rates(lo: float, hi: float, factor: float = 1.5) -> list[float]:
    rates, r = [], lo
    while r <= hi:
        rates.append(round(r))
        r *= factor
    return rates


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--modes", default=",".join(MODES))
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--clients", default="1,8,32,128")
    p.add_argument("--batches", default="1,10,100,1000")
    p.add_argument("--widths", default="narrow,wide")
    p.add_argument("--seconds", type=float, default=20)
    p.add_argument("--warmup", type=float, default=5)
    p.add_argument("--probe-ms", type=int, default=500)
    p.add_argument("--ramp", action=argparse.BooleanOptionalAction, default=True)
    p.add_argument("--matrix", action=argparse.BooleanOptionalAction, default=True)
    p.add_argument("--ramp-seconds", type=float, default=30)
    p.add_argument("--ramp-batch", type=int, default=100)
    p.add_argument("--seed", type=int, default=11)
    p.add_argument("--max-other-load", type=float, default=3.0)
    a = p.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    cells_path = a.out / "q1-cells.jsonl"
    for mode in a.modes.split(","):
        for width in a.widths.split(","):
            run_one(a, mode, width, cells_path)


def run_one(a, mode: str, width: str, cells_path: Path) -> None:
    engine, binary, gmode = MODES[mode]
    run = f"q1-{mode}-{width}"
    data = lib.ROOT / "data" / run
    shutil.rmtree(data, ignore_errors=True)
    lib.log(f"== {run}: {lib.uptime()}")
    if engine == "ls":
        server = lib.start_lakeserve(binary, data, run, log_dir=a.out)
    else:
        server = lib.start_clickhouse(data, run, log_dir=a.out)
    server.create_table()
    poller = None
    if engine == "ls":
        poller = lib.IngestPoller(server, a.out / f"{run}.ingest-poll.jsonl")
        poller.start()
    expected: dict = {}
    next_index = 0
    t0 = time.time()
    gen_out = a.out / f"{run}.gen.jsonl"
    errors: list[str] = []

    def cell(extra: list[str], meta: dict, density: float = 20000.0) -> dict | None:
        nonlocal next_index
        free = shutil.disk_usage(lib.ROOT).free
        if free < 45e9:
            errors.append(f"{meta}: skipped, {free / 1e9:.0f} GB free")
            lib.log(f"skip {meta}: disk {free / 1e9:.0f} GB free")
            return None
        load_before = lib.uptime()
        cpu0, io0, busy0 = lib.proc_cpu(server.pid), lib.proc_io(server.pid), lib.host_cpu()
        e0, g0 = lib.host_cpu(range(8)), lib.host_cpu(range(8, 12))
        tm0 = time.time()
        try:
            lines = lib.gen(lib.target_args(server, gmode) + [
                "--seed", str(a.seed), "--row-offset", str(next_index), "--t0", f"{t0:.3f}",
                "--density", str(density), "--label", json.dumps(meta), "--report-every", "0", *extra], gen_out)
        except Exception as e:
            errors.append(f"{meta}: {e}")
            lib.log(f"generator error {e}")
            return None
        tm1 = time.time()
        cpu1, io1, busy1 = lib.proc_cpu(server.pid), lib.proc_io(server.pid), lib.host_cpu()
        e1, g1 = lib.host_cpu(range(8)), lib.host_cpu(range(8, 12))
        summary = [l for l in lines if l["type"] == "summary"][-1]
        steps = [l for l in lines if l["type"] == "step"]
        lib.add_expected(expected, summary)
        next_index = summary["next_index"]
        gen_cpu = summary.get("gen_cpu_s", 0)
        dt = tm1 - tm0
        other = max(0.0, ((busy1[0] - busy0[0]) - (cpu1 - cpu0) - gen_cpu) / dt)
        other_engine_cpus = max(0.0, ((e1[0] - e0[0]) - (cpu1 - cpu0)) / dt)
        other_gen_cpus = max(0.0, ((g1[0] - g0[0]) - gen_cpu) / dt)
        row = {"mode": mode, **meta, "engine_cpu_s": cpu1 - cpu0, "wall_s": dt,
               "engine_write_bytes": io1["write_bytes"] - io0["write_bytes"],
               "gen_cpu_s": gen_cpu, "other_load_cores": other, "other_on_cpus_0_7": other_engine_cpus, "other_on_cpus_8_11": other_gen_cpus, "load_before": load_before,
               "load_after": lib.uptime(), "disk_bytes": lib.du(data), "rss": lib.proc_rss(server.pid),
               "steps": steps, "summary": {k: summary[k] for k in summary if k not in ("acked", "unknown")}}
        if poller is not None:
            row["ingest_poll"] = lib.pause_summary([r for r in poller.rows if tm0 <= r["t"] <= tm1])
        with open(cells_path, "a") as f:
            f.write(json.dumps(row) + "\n")
        s = steps[-1] if steps else summary
        lib.log(f"{run} {meta}: {s['rows_per_s']:.0f} rows/s {s['ndjson_mb_per_s']:.1f} MB/s p50 {s['lat_p50_ms']} p99 {s['lat_p99_ms']} max {s['lat_max_ms']} lag p50 {s['lag_p50_ms']} p99 {s['lag_p99_ms']} errors {s['errors']} other 0-7 {other_engine_cpus:.2f} 8-11 {other_gen_cpus:.2f} eng {cpu1 - cpu0:.0f}s gen {gen_cpu:.0f}s | {lib.loadavg()}")
        return row

    if a.matrix:
        for clients in [int(x) for x in a.clients.split(",")]:
            for batch in [int(x) for x in a.batches.split(",")]:
                meta = {"phase": "matrix", "width": width, "clients": clients, "batch": batch}
                cell(["--mode", "closed", "--clients", str(clients), "--batch", str(batch),
                      "--width", width, "--duration", str(a.seconds), "--warmup", str(a.warmup),
                      "--probe-interval-ms", str(a.probe_ms)], meta)
    if a.ramp:
        if gmode == "insert":
            rates = ramp_rates(50, 200_000)
        elif width == "wide":
            rates = ramp_rates(1000, 2_000_000)
        else:
            rates = ramp_rates(5000, 5_000_000)
        meta = {"phase": "ramp", "width": width, "clients": 32, "batch": a.ramp_batch}
        cell(["--mode", "open", "--clients", "32", "--batch", str(a.ramp_batch), "--width", width,
              "--rates", ",".join(str(r) for r in rates), "--duration", str(a.ramp_seconds),
              "--warmup", "5", "--probe-interval-ms", str(a.probe_ms), "--max-backlog-seconds", "10",
              "--stop-p99-ms", "10000"], meta)
    waited = lib.wait_published(server, expected.get("rows", 0), timeout=600)
    result = lib.check(server, expected)
    result.update({"mode": mode, "width": width, "phase": "check", "wait_visible_s": waited, "errors": errors,
                   "disk_bytes": lib.du(data), "load": lib.uptime()})
    if engine == "ls":
        for path in ("/v1/ingest", "/v1/maintenance"):
            try:
                st, body = lib.http(server.url + path)
                (a.out / f"{run}{path.replace('/', '-')}.json").write_bytes(body)
            except Exception:
                pass
        try:
            result["live_files"] = int(server.scalar("SELECT count(*) FROM spans.files"))
            result["snapshots"] = int(server.scalar("SELECT count(*) FROM spans.snapshots"))
        except Exception as e:
            result["meta_error"] = str(e)[:300]
    else:
        result["live_files"] = int(server.scalar("SELECT count() FROM system.parts WHERE active AND table = 'spans'"))
    with open(cells_path, "a") as f:
        f.write(json.dumps(result) + "\n")
    lib.log(f"{run} check pass={result['pass']} exact={result['exact']} got={result['got']['rows']} expected={expected.get('rows')} unknown={expected.get('unknown_rows')}")
    if poller is not None:
        lib.log(f"{run} whole-run pauses {poller.finish()}")
    stop_s = server.stop()
    lib.log(f"{run} stopped in {stop_s:.1f}s; {lib.uptime()}")
    shutil.rmtree(data, ignore_errors=True)

if __name__ == "__main__":
    main()
