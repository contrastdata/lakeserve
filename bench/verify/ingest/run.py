"""A campaign of the ingest crash fuzz: runs of fuzz.py over seeds and client counts, a few at
once, until a deadline, with one JSON record per run and a summary.

Usage: python run.py BINARY --data DIR --out PREFIX --minutes M [--parallel 4]
                     [--clients 2,8,32,64] [--run-minutes 10] [--first-seed 1]
"""

import argparse
import json
import os
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))


def worker(args, plan, deadline, lock, records):
    while True:
        with lock:
            if not plan or time.time() + 60 > deadline:
                return
            seed, clients = plan.pop(0)
        minutes = min(args.run_minutes, max(1.0, (deadline - time.time()) / 60 - 2))
        data = os.path.join(args.data, f"seed{seed}-c{clients}")
        command = [sys.executable, os.path.join(HERE, "fuzz.py"), args.binary, "--seed", str(seed), "--clients",
                   str(clients), "--minutes", f"{minutes:.1f}", "--data", data, "--json", *args.extra]
        started = time.time()
        with open(os.path.join(args.logs, f"seed{seed}-c{clients}.log"), "w") as log:
            output = subprocess.run(command, stdout=subprocess.PIPE, stderr=log, text=True).stdout
            log.write(output)
        record = next((json.loads(line) for line in output.splitlines() if line.startswith('{"seed"')),
                      {"seed": seed, "clients": clients, "outcome": "ERROR", "kind": "harness",
                       "detail": output[-1000:]})
        record["wall_seconds"] = round(time.time() - started, 1)
        record["data"] = data
        with lock:
            records.append(record)
            with open(f"{args.out}.jsonl", "a") as out:
                out.write(json.dumps(record, default=str) + "\n")
            print(f"{record['outcome']}  seed {seed}, {clients} clients, {record['wall_seconds']} s: "
                  f"{record.get('kind', '')} {str(record.get('detail', ''))[:300]} "
                  f"lag {record.get('publication_lag_ms')}", flush=True)


def summary(records):
    lines = [f"{len(records)} runs: " + ", ".join(
        f"{sum(r['outcome'] == o for r in records)} {o}" for o in ("PASS", "FAIL", "ERROR"))]
    for r in sorted(records, key=lambda r: (r["seed"], r["clients"])):
        counts = r.get("counts", {})
        events = counts.get("events", {})
        kills = events.get("kills", 0)
        lines.append(f"  seed {r['seed']:>4} clients {r['clients']:>2} {r['outcome']:<5} {r.get('seconds', 0):>7} s "
                     f"kills {kills:>3} restarts {events.get('restart', 0):>2} checkpoints "
                     f"{counts.get('checkpoints', 0):>3} rows acked {counts.get('rows_acked', 0):>9} "
                     f"lag p50/p99 {r.get('publication_lag_ms', {}).get('p50')}/"
                     f"{r.get('publication_lag_ms', {}).get('p99')} ms {r.get('kind', '')}")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("binary")
    parser.add_argument("--data", required=True, help="scratch directory; a passing run's table data is deleted")
    parser.add_argument("--out", required=True, help="prefix of the records: PREFIX.jsonl and PREFIX.txt")
    parser.add_argument("--minutes", type=float, required=True)
    parser.add_argument("--run-minutes", type=float, default=10)
    parser.add_argument("--parallel", type=int, default=4)
    parser.add_argument("--clients", default="2,8,32,64")
    parser.add_argument("--first-seed", type=int, default=1)
    parser.add_argument("extra", nargs="*", help="after --: passed to fuzz.py")
    args = parser.parse_args()
    args.binary = os.path.abspath(args.binary)
    args.logs = os.path.join(args.data, "logs")
    os.makedirs(args.logs, exist_ok=True)
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    counts = [int(c) for c in args.clients.split(",")]
    plan = [(seed, counts[(seed - args.first_seed) % len(counts)]) for seed in range(args.first_seed,
                                                                                    args.first_seed + 10_000)]
    deadline = time.time() + args.minutes * 60
    lock, records = threading.Lock(), []
    threads = [threading.Thread(target=worker, args=(args, plan, deadline, lock, records))
               for _ in range(args.parallel)]
    for thread in threads:
        thread.start()
        time.sleep(5)
    for thread in threads:
        thread.join()
    text = summary(records)
    print(text)
    with open(f"{args.out}.txt", "w") as out:
        out.write(text + "\n")
    sys.exit(0 if all(r["outcome"] == "PASS" for r in records) else 1)


if __name__ == "__main__":
    main()
