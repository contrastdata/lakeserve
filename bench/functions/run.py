#!/usr/bin/env python3
"""Compares the CPU time per row of functions between binaries, and their answers.

run.py --binary base=PATH --binary cand=PATH --dir DIR [--only REGEX] [--passes 5] [--workers 3]

See README.md."""
import argparse
import concurrent.futures
import json
import os
import pathlib
import queue
import re
import statistics
import subprocess
import sys
import tempfile
import threading

HERE = pathlib.Path(__file__).resolve().parent
COLUMNS = ["id", "i", "d", "dec", "s", "w", "j", "c", "x", "u", "dt", "ts", "tss", "n", "nf",
           "hx", "b64", "a", "sa", "m", "st", "ip"]


def query(expression):
    # The hash reads every value, so that no part of the work can be left out. The sum counts equal
    # values, which would cancel out in a bit_xor.
    return f"SELECT count(r), sum(xxhash64(r) % 1000000007) FROM (SELECT {expression} r FROM f)"


def base_column(expression):
    """What an expression reads, whose own cost is taken off its time: its first column, or for a
    window function the numbers of the rows in the same partitions and order."""
    window = re.search(r"OVER \(((PARTITION BY \w+ ?)?(ORDER BY \w+)?)", expression)
    if window:
        return f"row_number() OVER ({window[1] if window[3] else window[1] + ' ORDER BY id'})"
    words = re.findall(r"[a-z_][a-z0-9_]*", re.sub(r"'(\\.|[^'\\])*'", "", expression))
    return next((word for word in words if word in COLUMNS), "id")


def execute(binary, directory, sql, cores):
    """Runs a statement in a process of its own: its answer and its CPU seconds."""
    with tempfile.NamedTemporaryFile("w", suffix=".sql", dir=directory) as file:
        file.write(sql + ";")
        file.flush()
        with tempfile.TemporaryFile("w+") as out, tempfile.TemporaryFile("w+") as err:
            command = ["taskset", "-c", cores, binary, "local", "--data-dir",
                       str(directory / "data"), "-f", file.name]
            process = subprocess.Popen(command, stdout=out, stderr=err)
            timer = threading.Timer(120, process.kill)
            timer.start()
            _, status, usage = os.wait4(process.pid, 0)
            timer.cancel()
            process.returncode = os.waitstatus_to_exitcode(status)
            out.seek(0)
            err.seek(0)
            answer = out.read().strip()
            if process.returncode:
                answer = "ERROR " + err.read().strip()[-300:]
    return answer, usage.ru_utime + usage.ru_stime


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", action="append", required=True, metavar="NAME=PATH")
    parser.add_argument("--dir", type=pathlib.Path, required=True)
    parser.add_argument("--only", default=".")
    parser.add_argument("--passes", type=int, default=5)
    parser.add_argument("--rows", type=int, default=400_000)
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--out", type=pathlib.Path)
    args = parser.parse_args()
    binaries = [(name, str(pathlib.Path(path).resolve()))
                for name, path in (binary.split("=", 1) for binary in args.binary)]
    directory = args.dir.resolve() / str(args.rows)
    if not (directory / "data").exists():
        directory.mkdir(parents=True, exist_ok=True)
        setup = (HERE / "setup.sql").read_text().replace("{rows}", str(args.rows))
        answer, _ = execute(binaries[0][1], directory, setup, f"0-{os.cpu_count() - 1}")
        if answer.startswith("ERROR"):
            sys.exit(answer)

    functions = {name: (group, expression)
                 for group, listed in json.loads((HERE / "functions.json").read_text()).items()
                 for name, expression in listed if re.search(args.only, name)}
    columns = {base_column(expression) for _, expression in functions.values()}
    # A map has no hash.
    queries = {f"column {column}": "size(m)" if column == "m" else column for column in columns}
    queries |= {name: expression for name, (_, expression) in functions.items()}

    # Each worker has a core for itself, and runs the binaries of a query in alternating order.
    cores = queue.Queue()
    for core in range(args.workers):
        cores.put(str(os.cpu_count() - 1 - core))

    def measure(name):
        core = cores.get()
        runs = {binary: [] for binary, _ in binaries}
        try:
            for index in range(args.passes):
                for binary, path in binaries[:: 1 if index % 2 == 0 else -1]:
                    runs[binary].append(execute(path, directory, query(queries[name]), core))
        finally:
            cores.put(core)
        return runs

    with concurrent.futures.ThreadPoolExecutor(args.workers) as pool:
        results = dict(zip(queries, pool.map(measure, queries)))

    def nanoseconds(name, binary):
        times = [seconds for _, seconds in results[name][binary]]
        return min(times) * 1e9 / args.rows

    base, candidate = binaries[0][0], binaries[-1][0]
    failed, ratios, rows = False, [], []
    for name, (group, expression) in functions.items():
        column = f"column {base_column(expression)}"
        cost = {binary: max(nanoseconds(name, binary) - nanoseconds(column, binary), 1.0)
                for binary, _ in binaries}
        answers = {answer for runs in results[name].values() for answer, _ in runs}
        first = [seconds for _, seconds in results[name][base]]
        last = [seconds for _, seconds in results[name][candidate]]
        clear = max(last) < min(first) or min(last) > max(first)
        note = "clear" if clear and base != candidate else ""
        if len(answers) > 1:
            note, failed = "ANSWERS DIFFER " + " / ".join(sorted(answers))[:200], True
        elif next(iter(answers)).startswith("ERROR"):
            note = next(iter(answers))[:200]
        ratio = cost[candidate] / cost[base]
        if not any(answer.startswith("ERROR") for answer in answers):
            ratios.append(ratio)
        rows.append((cost[base], name, group, cost, ratio, note))
    print(f"{'function':22}{'group':10}" + "".join(f"{name:>10}" for name, _ in binaries)
          + "   ratio  (CPU ns/row above reading the column)")
    for _, name, group, cost, ratio, note in sorted(rows, reverse=True):
        print(f"{name:22}{group:10}" + "".join(f"{cost[b]:10.0f}" for b, _ in binaries)
              + f"{ratio:8.2f}  {note}")
    print(f"geometric mean of the ratios {statistics.geometric_mean(ratios):.3f}")
    if args.out:
        args.out.write_text(json.dumps(results, indent=1))
    sys.exit(failed)


if __name__ == "__main__":
    main()
