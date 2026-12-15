"""Diagnostic run on a temporary branch. Keep these samples separate from the paired suite."""
import argparse
import http.client
import json
import pathlib
import random
import re
import time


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
    sql = dict(run.queries_of('clickbench', run.HERE.parent, None)[0])
    out = args.out
    rng = random.Random(136)
    modes = [('local', ['q5'], 10), ('cluster', ['q20', 'q21', 'q23'], 6)]
    with (out / 'probes.jsonl').open('w') as f:
        for mode, cases, starts in modes:
            variants = [('baseline', {}, {}), ('candidate', {}, {}),
                        ('disabled', {'lakeserve.optimizer.dictionary_encoding': 'false'}, {})]
            if mode == 'cluster':
                variants.extend([
                    ('static', {'lakeserve.distributed.dynamic_scans': 'false'}, {}),
                    ('equal', {'lakeserve.distributed.fanout_load_aware': 'false'}, {}),
                    ('no_condition_cache', {}, {'LAKESERVE_PARQUET__CONDITION_CACHE_SIZE_LIMIT': '0'}),
                ])
            for rnd in range(starts):
                rng.shuffle(variants)
                for variant, session, overrides in variants:
                    tag = f'{mode}-{variant}-{rnd}'
                    binary = paths['baseline' if variant == 'baseline' else 'candidate']
                    config = out / (tag + '.toml')
                    text = run.config_text(args.warehouse, None)
                    if session:
                        text += '\n[session]\n' + ''.join(f'"{k}" = "{v}"\n' for k, v in session.items())
                    config.write_text(text)
                    try:
                        with run.start(binary, mode, config, out / 'logs', tag,
                                       cfg['memory_mib'], {**run.REUSE_OFF, **overrides},
                                       out / 'scratch') as srv:
                            for p in range(7):
                                for q in cases:
                                    before = metrics(srv)
                                    cpu, t = srv.cpu(), time.monotonic()
                                    ok, answer, _ = srv.query(sql[q], 120)
                                    wall = time.monotonic() - t
                                    cpu = [round(b-a, 3) for a, b in zip(cpu, srv.cpu())]
                                    row = dict(arm=variant, round=rnd, mode=mode, query=q, p=p, cpu=cpu,
                                               wall=round(wall, 6), answer=answer if ok else None,
                                               error=None if ok else answer, metrics=changes(srv, before))
                                    print(json.dumps(row), file=f, flush=True)
                            if rnd < 2:
                                q = 'q5' if mode == 'local' else 'q21'
                                for n in range(3):
                                    plan = explain(srv, sql[q])
                                    (out / f'{tag}-{q}-{n}.json').write_text(json.dumps(plan))
                        print(tag, 'done', flush=True)
                    except Exception as e:
                        print(tag, 'failed', type(e).__name__, str(e)[:200], flush=True)


if __name__ == '__main__':
    main()
