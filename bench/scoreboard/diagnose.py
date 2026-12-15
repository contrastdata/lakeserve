"""Diagnostic run on a temporary branch. Keep these samples separate from the paired suite."""
import argparse
import http.client
import json
import itertools
import pathlib
import random
import re
import subprocess
import time



def decisions(out,tag,offset):
    with (out / 'logs' / f'{tag}-coord.log').open('rb') as f:
        f.seek(offset)
        return [[int(v) for v in line.split()[1:]] for line in f if line.startswith(b'AUDIT ')]

def position(out,tag):
    return (out / 'logs' / f'{tag}-coord.log').stat().st_size

def metrics(server):
    snapshots = []
    for proc in server.procs:
        address = proc.args[proc.args.index('--metrics-address') + 1]
        conn = http.client.HTTPConnection(address, timeout=5)
        try:
            conn.request('GET', '/metrics')
            body = conn.getresponse().read().decode()
            snapshots.append({key: float(value) for key, value in re.findall(
                r'^lakeserve_((?:steered|fanout|parquet_decompressed_pages|memory_reclaim|query_placements|block_cache_peer)[^ ]*) (\S+)$',
                body, re.M)})
        except Exception as e:
            print('metric collection failed', type(e).__name__, flush=True)
            snapshots.append({})
        finally:
            conn.close()
    return snapshots


def changes(server, before):
    return [{k: v - prev.get(k, 0) for k, v in now.items() if v != prev.get(k, 0)}
            for now, prev in zip(metrics(server), before)]


def explain(server, sql):
    conn = http.client.HTTPConnection('127.0.0.1', server.port, timeout=120)
    try:
        conn.request('POST', '/v1/query', body=json.dumps({'sql': 'EXPLAIN ANALYZE ' + sql}),
                     headers={'Content-Type': 'application/json'})
        return json.loads(conn.getresponse().read()).get('rows', [])
    finally:
        conn.close()


def main():
    import run
    parser = argparse.ArgumentParser()
    parser.add_argument('--arm', action='append', required=True)
    parser.add_argument('--warehouse', required=True)
    parser.add_argument('--out', type=pathlib.Path, required=True)
    args = parser.parse_args()
    paths = dict(x.split('=', 1) for x in args.arm)
    cfg = json.loads((run.HERE / 'config.json').read_text())
    clickbench = dict(run.queries_of('clickbench', run.HERE.parent, None)[0])
    tpcds = dict(run.queries_of('tpcds', run.HERE.parent, pathlib.Path('/data/input/tpc-ds'))[0])
    out = args.out
    rng = random.Random(136)
    modes = [('cluster', ['q21'], 12), ('constrained', ['q5', 'q21'], 12)]
    with (out / 'probes.jsonl').open('w') as f:
        for mode, cases, starts in modes:
            variants = [(v, {}, {'TRIAL_POLICY': v}) for v in ['candidate','baseline','measured','idle']]
            sql = clickbench
            orders = list(itertools.permutations(variants))
            block = list(variants)
            orders=[]
            for _ in range(3):
                rng.shuffle(block)
                rotations = [block[i:] + block[:i] for i in range(4)]
                rng.shuffle(rotations)
                orders.extend(rotations)
            for rnd in range(starts):
                for variant, session, overrides in orders[rnd % len(orders)]:
                    tag = f'{mode}-{variant}-{rnd}'
                    binary = paths['baseline' if variant == 'baseline' else 'candidate']
                    config = out / (tag + '.toml')
                    text = run.config_text(args.warehouse, 'tpcds_sf10' if mode == 'q37' else None)
                    if session:
                        text += '\n[session]\n' + ''.join(f'"{k}" = "{v}"\n' for k, v in session.items())
                    config.write_text(text)
                    try:
                        with run.start(binary, 'cluster', config, out / 'logs', tag,
                                       cfg['memory_mib'], {**run.REUSE_OFF, **overrides},
                                       out / 'scratch') as srv:
                            if mode == 'constrained':
                                # After registration, give the first worker one of its four CPUs.
                                # This is only for the separate positive control, outside run.py.
                                subprocess.run(['taskset', '-apc', '0', str(srv.procs[1].pid)], check=True)
                            for p in range(8 if mode == 'cluster' else 5):
                                for q in cases:
                                    before = metrics(srv)
                                    offset = position(out,tag)
                                    cpu, t = srv.cpu(), time.monotonic()
                                    ok, answer, _ = srv.query(sql[q], 120)
                                    wall = time.monotonic() - t
                                    cpu = [round(b-a, 3) for a, b in zip(cpu, srv.cpu())]
                                    row = dict(arm=variant, round=rnd, mode=mode, query=q, p=p, cpu=cpu,
                                               wall=round(wall, 6), answer=answer if ok else None,
                                               error=None if ok else answer, metrics=changes(srv, before), decisions=decisions(out,tag,offset))
                                    print(json.dumps(row), file=f, flush=True)
                            if mode == 'q37' or rnd < 2:
                                q = 'q37' if mode == 'q37' else 'q21'
                                for n in range(1):
                                    plan = explain(srv, sql[q])
                                    (out / f'{tag}-{q}-{n}.json').write_text(json.dumps(plan))
                        print(tag, 'done', flush=True)
                    except Exception as e:
                        print(tag, 'failed', type(e).__name__, str(e)[:200], flush=True)


if __name__ == '__main__':
    main()
