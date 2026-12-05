"""Question 4: a seeded fuzzed load for 30 minutes, then an exact correctness check.

    python3 q4.py --configs ls-on,ch --out DIR
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import time
from pathlib import Path

import lib
from lib import log


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--configs", default="ls-on,ch")
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--seconds", type=float, default=1800)
    p.add_argument("--seed", type=int, default=44)
    p.add_argument("--max-clients", type=int, default=64)
    a = p.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    for config in a.configs.split(","):
        name = f"q4-{config}"
        data = lib.ROOT / "data" / name
        shutil.rmtree(data, ignore_errors=True)
        log(f"== {name} {lib.uptime()}")
        if config == "ch":
            server = lib.start_clickhouse(data, name, log_dir=a.out)
            mode = "async1"
        else:
            server = lib.start_lakeserve(lib.LS_BRANCH_BIN, data, name, maintenance=config == "ls-on", log_dir=a.out)
            mode = "durable"
        server.create_table()
        poller = None
        if server.engine == "ls":
            poller = lib.IngestPoller(server, a.out / f"{name}.ingest-poll.jsonl")
            poller.start()
        sampler = lib.Sampler(server, a.out / f"{name}.samples.jsonl", interval=60,
                              my_pids=lambda: [int(x) for x in lib.sh("pgrep -f 'lakeserve-bench ingest'").split()])
        sampler.start()
        first = sampler.sample()
        result = {"config": config, "load_before": lib.uptime()}
        try:
            lines = lib.gen(lib.target_args(server, mode) + [
                "--mode", "fuzz", "--seed", str(a.seed), "--duration", str(a.seconds),
                "--fuzz-max-clients", str(a.max_clients), "--fuzz-max-batch", "5000",
                "--probe-interval-ms", "2000", "--report-every", "60", "--label", name], a.out / f"{name}.gen.jsonl")
            summary = [l for l in lines if l["type"] == "summary"][-1]
            step = [l for l in lines if l["type"] == "step"][-1]
            expected = lib.add_expected({}, summary)
            result.update({"step": step, "summary": {k: v for k, v in summary.items() if k not in ("acked",)}})
        except Exception as e:
            result["generator_error"] = str(e)
            expected = {}
        last = sampler.finish()
        if poller is not None:
            result["ingest_pauses"] = poller.finish()
        result.update({"load_after": lib.uptime(), "other_load_cores": lib.other_load(first, last),
                       "engine_cpu_s": last["cpu_s"] - first["cpu_s"], "max_rss": max(s.get("rss", 0) for s in sampler.samples + [last])})
        if server.proc is None or server.proc.poll() is not None:
            result["server_exited"] = server.proc.returncode if server.proc else None
        else:
            waited = lib.wait_published(server, expected.get("rows", 0), timeout=900)
            chk = lib.check(server, expected)
            chk["wait_visible_s"] = waited
            result["check"] = chk
            log(f"{name} check pass={chk['pass']} exact={chk['exact']} got={chk['got']['rows']} expected={expected.get('rows')} unknown={expected.get('unknown_rows')}")
            if server.engine == "ls":
                for path in ("/v1/ingest", "/v1/maintenance"):
                    st, body = lib.http(server.url + path)
                    (a.out / f"{name}{path.replace('/', '-')}.json").write_bytes(body)
            result["stop_s"] = server.stop()
        with open(a.out / "q4-results.jsonl", "a") as f:
            f.write(json.dumps(result) + "\n")
        subprocess.run(["chmod", "-R", "u+w", str(data)], capture_output=True)
        shutil.rmtree(data, ignore_errors=True)


if __name__ == "__main__":
    main()
