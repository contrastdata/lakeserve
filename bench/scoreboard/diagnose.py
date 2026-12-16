"""Fresh process comparisons after the unmodified nightly suite.

Q37 and Q82 probe a filtered inventory join against catalog and store sales.
Compare default operation with a separate run without distributed runtime
filters. Also repeat ClickBench Q30 and Q19, resolving the tie at rank ten
of Q30 in additional untimed executions. Never mix these with runs.jsonl.
"""
import argparse
import hashlib
import http.client
import itertools
import json
from pathlib import Path
import random
import re
import subprocess
import time

import run


VARIANTS = ('baseline', 'candidate', 'disabled')
# name, suite, topology, starts per variant, passes, SQL in one pass
TRIALS = (
    ('inventory', 'tpcds', 'cluster', 36, 8, ('q37', 'q82')),
    ('without_filters', 'tpcds', 'cluster', 18, 8, ('q37', 'q82')),
    ('hits', 'clickbench', 'cluster', 18, 6, ('q19', 'q30')),
    ('hits', 'clickbench', 'local', 6, 6, ('q19', 'q30')),
)


def query(server, sql):
    conn = http.client.HTTPConnection('127.0.0.1', server.port, timeout=600)
    try:
        conn.request('POST', '/v1/query', body=json.dumps({'sql': sql}),
                     headers={'Content-Type': 'application/json'})
        resp = conn.getresponse()
        obj = json.loads(resp.read())
        if resp.status != 200 or 'rows' not in obj:
            raise ValueError('query failed')
        return obj['rows']
    finally:
        conn.close()


def config(path, warehouse, db, series, arm):
    settings = []
    if arm == 'disabled':
        settings.append('"lakeserve.optimizer.dictionary_encoding" = "false"')
    if series == 'without_filters':
        settings.append('"lakeserve.distributed.enable_runtime_filters" = "false"')
    text = run.config_text(warehouse, db)
    if settings:
        text += '\n[session]\n' + '\n'.join(settings) + '\n'
    path.write_text(text)


def timed(server, statement):
    cpu, host, start = server.cpu(), run.busy_seconds(), time.monotonic()
    ok, answer, count = server.query(statement, 600)
    wall = time.monotonic() - start
    cpu = [round(b-a, 3) for a, b in zip(cpu, server.cpu())]
    if not ok or count >= run.HTTP_ROWS:
        raise ValueError('no comparable result')
    return dict(cpu=cpu, wall=round(wall, 6), n=count, answer=answer,
                foreign_cpu=round(run.busy_seconds() - host - sum(cpu), 3))


def profiles(server, statements, base, out, plans):
    # All measurements on this server are complete. Keep the physical plans
    # separate so EXPLAIN and result serialization never enter the timings.
    for p in range(3 if base['suite'] == 'tpcds' else 1):
        for q, sql in statements:
            start = time.monotonic()
            rows = query(server, 'EXPLAIN ANALYZE ' + sql)
            elapsed = time.monotonic() - start
            if not rows:
                raise ValueError('no plan')
            print(json.dumps(dict(base, query=q, p=p, elapsed=elapsed, rows=rows)),
                  file=plans, flush=True)
    if base['suite'] == 'clickbench':
        ordered, n = re.subn(r'(?i)\s+limit\s+10$', ', SearchEngineID, ClientIP LIMIT 10',
                             dict(statements)['q30'])
        assert n == 1
        rows = query(server, ordered)
        sha = hashlib.sha256(json.dumps(rows, separators=(',', ':')).encode()).hexdigest()
        with (out / 'ordered.jsonl').open('a') as results:
            print(json.dumps(dict(base, query='q30', count=len(rows),
                                  answer=run.digest(rows), sha256=sha)), file=results)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--arm', action='append', required=True)
    ap.add_argument('--warehouse', required=True)
    ap.add_argument('--out', type=Path, required=True)
    ap.add_argument('--completed')
    args = ap.parse_args()
    binaries = dict(x.split('=', 1) for x in args.arm)
    cfg = json.loads((run.HERE / 'config.json').read_text())
    memory = cfg['hosts']['nightly']['memory_mib']
    rng = random.Random(1363782)
    out = args.out
    with (out / 'probes.jsonl').open('w') as times, (out / 'profiles.jsonl').open('w') as plans:
        for series, suite, mode, rounds, passes, selected in TRIALS:
            all_sql, db = run.queries_of(suite, run.HERE.parent, Path('/data/input/tpc-ds'))
            sql = [(q, dict(all_sql)[q]) for q in selected]
            orders = []
            # All six orders once in each consecutive block of six rounds.
            for _ in range(rounds // 6):
                block = list(itertools.permutations(VARIANTS))
                rng.shuffle(block)
                orders.extend(block)
            assert len(orders) == rounds
            for rnd, order in enumerate(orders):
                # Reverse SQL order in every other round for all three starts.
                statements = sql if rnd % 2 == 0 else sql[::-1]
                for arm in order:
                    base = dict(series=series, suite=suite, mode=mode, arm=arm, round=rnd)
                    tag = f'{series}-{mode}-{rnd}-{arm}'
                    path = out / f'{series}-{mode}-{arm}.toml'
                    config(path, args.warehouse, db, series, arm)
                    binary = binaries['candidate' if arm == 'disabled' else arm]
                    try:
                        subprocess.run('sync; echo 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null',
                                       shell=True, check=True)
                        with run.start(binary, mode, path, out / 'logs', tag,
                                       memory, run.REUSE_OFF, out / 'scratch') as server:
                            for p in range(passes):
                                for q, statement in statements:
                                    sample = timed(server, statement)
                                    print(json.dumps(dict(base, query=q, p=p, **sample)),
                                          file=times, flush=True)
                            profiles(server, statements, base, out, plans)
                        print(tag, 'done', flush=True)
                    except Exception as error:
                        print(tag, 'failed', type(error).__name__, flush=True)
            if args.completed:
                # As in the first comparison, save only between series.
                cmd = ['aws', 's3', 'cp', '--quiet', str(out / 'probes.jsonl'),
                       args.completed + '/probes.jsonl']
                if subprocess.run(cmd, check=False, stderr=subprocess.DEVNULL).returncode:
                    print('intermediate upload failed', flush=True)


if __name__ == '__main__':
    main()
