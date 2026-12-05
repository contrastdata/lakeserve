"""Runs the maintenance fuzz (fuzz.py) for many seeds at each size, a few at once, and records them.

Each size has its own workers, which take the seeds FIRST, FIRST + 1, ... until the time is up; a
seed that has started runs to its end. Every run's record (seed, size, outcome, the failed check,
the replay command, what was read and compared) is a line of OUT.jsonl, and OUT.txt has the summary.
The exit status is 1 if a run failed.

Usage: python run.py BINARY --out PREFIX --data DIR [--minutes 60] [--small N] [--medium N]
                            [--large N] [--first-seed N] [--avoid KINDS]
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))


def worker(args, size, seeds, deadline, lock, records):
    while time.time() < deadline:
        with lock:
            seed = next(seeds[size])
        data = os.path.join(args.data, f"{size}-{seed}")
        shutil.rmtree(data, ignore_errors=True)
        command = [sys.executable, os.path.join(HERE, "fuzz.py"), args.binary, "--size", size, "--seed", str(seed),
                   "--data", data, "--json", "--keep"]
        if args.avoid:
            command += ["--avoid", args.avoid]
        started = time.time()
        with open(f"{args.out}.{size}-{seed}.log", "w") as log:
            process = subprocess.run(command, stdout=subprocess.PIPE, stderr=log, text=True)
            log.write(process.stdout)
        record = None
        for line in process.stdout.splitlines():
            if line.startswith('{"seed"'):
                record = json.loads(line)
        if record is None:
            record = {"seed": seed, "size": size, "outcome": "ERROR", "kind": "harness",
                      "detail": f"no record; exit status {process.returncode}", "seconds": time.time() - started}
        if record["outcome"] == "PASS":
            shutil.rmtree(data, ignore_errors=True)
        else:
            record["data"] = data
            shutil.rmtree(os.path.join(data, "server", "cache"), ignore_errors=True)
        with lock:
            records.append(record)
            with open(f"{args.out}.jsonl", "a") as out:
                out.write(json.dumps(record) + "\n")
            print(f"{record['outcome']:5} {size:6} seed {seed:<5} {record.get('seconds', 0):7.0f} s  "
                  f"{record.get('kind', '')} {record.get('detail', '')[:160]}", flush=True)


def summary(records, sizes):
    lines = []
    for size in sizes:
        mine = [r for r in records if r["size"] == size]
        passed = [r for r in mine if r["outcome"] == "PASS"]
        lines.append(f"{size}: {len(mine)} seeds, {len(passed)} passed, {len(mine) - len(passed)} failed; seeds "
                     f"{sorted(r['seed'] for r in mine)}")
        totals = {}
        for record in mine:
            for key, value in record.get("counts", {}).items():
                if key == "steps":
                    for step, count in value.items():
                        totals[f"step {step}"] = totals.get(f"step {step}", 0) + count
                else:
                    totals[key] = totals.get(key, 0) + value
        lines.append("  " + ", ".join(f"{key} {value}" for key, value in sorted(totals.items())))
        for record in mine:
            if record["outcome"] != "PASS":
                lines.append(f"  {record['outcome']} seed {record['seed']} at step {record.get('step')}: "
                             f"{record.get('kind')}: {record.get('detail', '')[:300]}")
                lines.append(f"    replay: {record.get('replay')}")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("binary")
    parser.add_argument("--out", required=True, help="prefix of the record files")
    parser.add_argument("--minutes", type=float, default=60, help="how long new seeds are started")
    parser.add_argument("--small", type=int, default=2, help="workers running small seeds")
    parser.add_argument("--medium", type=int, default=1)
    parser.add_argument("--large", type=int, default=1)
    parser.add_argument("--first-seed", type=int, default=1)
    parser.add_argument("--avoid", help="passed to fuzz.py: known failures to leave out")
    parser.add_argument("--data", required=True, help="scratch directory; each run's data is deleted if it passes")
    args = parser.parse_args()
    args.binary = os.path.abspath(args.binary)
    os.makedirs(args.data, exist_ok=True)
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    deadline = time.time() + args.minutes * 60
    lock, records, threads = threading.Lock(), [], []
    sizes = [size for size in ("small", "medium", "large") if getattr(args, size)]
    seeds = {size: iter(range(args.first_seed, 1 << 31)) for size in sizes}
    for size in sizes:
        for _ in range(getattr(args, size)):
            thread = threading.Thread(target=worker, args=(args, size, seeds, deadline, lock, records))
            thread.start()
            threads.append(thread)
    for thread in threads:
        thread.join()
    text = summary(records, sizes)
    print(text)
    with open(f"{args.out}.txt", "w") as out:
        out.write(text + "\n")
    sys.exit(0 if all(r["outcome"] == "PASS" for r in records) else 1)


if __name__ == "__main__":
    main()
