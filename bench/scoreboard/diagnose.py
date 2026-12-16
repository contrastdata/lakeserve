"""Diagnostic run on a temporary branch. Keep these samples separate from the paired suite."""
import argparse
import hashlib
import http.client
import itertools
import json
import pathlib
import random
import re
import subprocess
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
                r'^lakeserve_((?:reuse|steered|fanout|parquet_decompressed_pages|memory_reclaim|query_placements|block_cache_peer)[^ ]*) (\S+)$',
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



def controls(cases):
    """Break LIMIT ties and page through the queries exceeding the HTTP limit."""
    orders = {
        'small': {'preview_limit~': 'ORDER BY l_orderkey, l_linenumber'},
        'clickbench': {
            'q17': 'ORDER BY UserID, SearchPhrase',
            'q24': ', SearchPhrase',
            'q31': ', WatchID, ClientIP',
            'q32': ', WatchID, ClientIP',
            'q38': ', URL',
            'q39': ', TraficSourceID, SearchEngineID, AdvEngineID, Src, Dst',
            'q40': ', URLHash, EventDate',
            'q41': ', WindowClientWidth, WindowClientHeight',
        },
        'tpcds': {'q65': ', sc.revenue, i_current_price, i_wholesale_cost, i_brand'},
    }
    for suite, queries in orders.items():
        for q, suffix in queries.items():
            sql = dict(cases[suite][0])[q]
            text, n = re.subn(r'(?i)\s+limit\s+', ' ' + suffix + ' LIMIT ', sql)
            assert n == 1
            yield suite, q, text, False
    for suite, q, suffix in [('tpch', 'q16', ''), ('tpcds', 'q71', ', i_brand, t_hour, t_minute'),
                             ('tpcds', 'q98', ', i_current_price')]:
        yield suite, q, dict(cases[suite][0])[q] + suffix, True


def check(server, sql, paginate):
    """Hash the full ordered rows, with no float or string normalization."""
    h = hashlib.sha256()
    total = 0
    for page in range(128):
        statement = sql + (f' LIMIT 8192 OFFSET {total}' if paginate else '')
        conn = http.client.HTTPConnection('127.0.0.1', server.port, timeout=600)
        try:
            conn.request('POST', '/v1/query', body=json.dumps({'sql': statement}),
                         headers={'Content-Type': 'application/json'})
            response = conn.getresponse()
            data = json.loads(response.read())
            if response.status != 200 or 'rows' not in data:
                return dict(error='validation HTTP ' + str(response.status))
            rows = data['rows']
        finally:
            conn.close()
        for row in rows:
            h.update(json.dumps(row, separators=(',', ':'), sort_keys=True).encode() + b'\n')
        total += len(rows)
        if not paginate or len(rows) < 8192:
            return dict(count=total, pages=page+1, sha256=h.hexdigest())
    return dict(error='validation page limit')



def join_cases():
    base='tpch_sf10.lineitem l'
    dim="(SELECT s_suppkey, s_nationkey, s_phone, s_name, CASE WHEN s_suppkey % 11 = 0 THEN NULL WHEN s_suppkey % 4 = 0 THEN '' WHEN s_suppkey % 3 = 0 THEN 'αβγδεζηθικλμν' ELSE 'αβγδεζηθικλμξ' END AS label FROM tpch_sf10.supplier WHERE s_suppkey % 7 <> 0) s"
    probes='l.l_suppkey=s.s_suppkey'
    queries={}
    for outer,grouping,agg in itertools.product([False,True],['simple','rollup','cube','sets'],['sum','count_distinct','read']):
        join='LEFT JOIN' if outer else 'JOIN'
        fr=f'{base} {join} {dim} ON {probes}'
        group={'simple':'label,s_nationkey,l_returnflag','rollup':'ROLLUP(label,s_nationkey,l_returnflag)','cube':'CUBE(label,s_nationkey,l_returnflag)','sets':'GROUPING SETS ((label,s_nationkey),(s_nationkey,l_returnflag),(label,s_nationkey,l_returnflag),())'}[grouping]
        expr={'sum':'COUNT(*), SUM(l_quantity), MIN(s_phone)','count_distinct':'COUNT(DISTINCT l_linenumber), MAX(l_quantity)','read':'COUNT(label), MAX(label)'}[agg]
        indicator='GROUPING(label)' if grouping!='simple' else '0'
        queries[f'{"outer" if outer else "inner"}-{grouping}-{agg}']=f'SELECT label,s_nationkey,l_returnflag,{indicator}, {expr} FROM {fr} GROUP BY {group}'
    fr=f'{base} LEFT JOIN {dim} ON {probes} LEFT JOIN tpch_sf10.nation ON n_nationkey = s_nationkey'
    queries['joins-groups']=f'SELECT n_name,label,COUNT(*),SUM(l_quantity) FROM {fr} GROUP BY CUBE(n_name,label)'
    queries['several-uses']=f"SELECT label, n_name, upper(label), COUNT(*),MIN(label) FROM {fr} GROUP BY label,n_name"
    queries['alias-mix']=f'SELECT a,b,COUNT(*),MIN(a) FROM (SELECT label AS a, n_name AS b FROM {fr}) t GROUP BY a,b'
    queries['nested-aggs']=f'SELECT n_name,sum(amt),max(ct) FROM (SELECT s_phone,n_name,label, SUM(l_quantity) AS amt,COUNT(*) AS ct FROM {fr} GROUP BY s_phone,n_name,label) t GROUP BY n_name'
    queries['empty-build']=f"SELECT n_name,label,count(*) FROM {fr.replace('s_suppkey % 7 <> 0','s_suppkey % 7 = 10')} GROUP BY n_name,label"
    queries['multi-use']=f"SELECT n_name, MIN(s_name),MAX(s_phone),label, SUM(l_quantity) FROM {fr} WHERE label IS NULL OR label <> '' GROUP BY label,n_name"
    queries['distinct']=f'SELECT DISTINCT label, n_name, l_returnflag FROM {fr}'
    queries['multi-key']=f'SELECT s_phone, s_name, n_name, label, COUNT(*), SUM(l_quantity) FROM {fr} GROUP BY ROLLUP(n_name,label,s_name,s_phone) ORDER BY 5 DESC, 1,2,3,4 LIMIT 250'
    return queries


def differential(run, out, warehouse, binary, cfg, cases):
    """Compare the main build, the new build and the new build with codes disabled."""
    sql = join_cases()
    with (out / 'differential.jsonl').open('w') as dst:
        for mode in ['local', 'cluster']:
            for variant in ['baseline', 'candidate', 'disabled']:
                arm = variant if variant != 'disabled' else 'candidate'
                tag = f'joins-{mode}-{variant}'
                config = out / (tag + '.toml')
                text = run.config_text(warehouse, None)
                if variant == 'disabled':
                    text += '\n[session]\n"lakeserve.optimizer.dictionary_encoding" = "false"\n'
                config.write_text(text)
                try:
                    with run.start(binary[arm], mode, config, out / 'logs', tag,
                                   cfg['hosts']['nightly']['memory_mib'], run.REUSE_OFF, out / 'scratch') as server:
                        for name, query in sql.items():
                            ok, digest, n = server.query(query, 240)
                            result = dict(arm=variant, mode=mode, query=name, n=n,
                                          digest=digest if ok and n < run.HTTP_ROWS else None,
                                          ok=ok)
                            if variant != 'baseline':
                                plan = json.dumps(explain(server, query))
                                result.update(plan=len(plan), encoded=plan.count('DictionaryEncodeExec'),
                                              decoded=plan.count('DictionaryDecodeExec'))
                            print(json.dumps(result), file=dst, flush=True)
                    print(tag, 'done', flush=True)
                except Exception as e:
                    print(tag, 'failed', type(e).__name__, flush=True)


def reuse_starts(run, out, warehouse, binary, cfg, cases):
    """Check the earlier TPC-DS cache warm-up sequence with default reuse."""
    queries, db = cases['tpcds']
    config = out / 'reuse.toml'
    config.write_text(run.config_text(warehouse, db))
    first = [(q, statement, 4) for q, statement in queries if int(q[1:].strip('ab')) <= 22]
    later = [(q, dict(queries)[q], 6) for q in ['q23a', 'q47', 'q57', 'q67']]
    with (out / 'reuse.jsonl').open('w') as dst:
        for rnd in range(6):
            for arm in ['baseline','candidate'][::(1 if rnd % 2 else -1)]:
                tag = f'reuse-{rnd}-{arm}'
                try:
                    with run.start(binary[arm], 'cluster', config, out / 'logs', tag,
                                   cfg['hosts']['nightly']['memory_mib'], {}, out / 'scratch') as server:
                        for q, statement, passes in first + later:
                            for p in range(passes):
                                before = metrics(server) if passes == 6 else None
                                started = time.monotonic()
                                ok, digest, n = server.query(statement, 240)
                                row = dict(wall=round(time.monotonic()-started,6), arm=arm,
                                           round=rnd, query=q, p=p, ok=ok,
                                           answer=digest if ok and n < run.HTTP_ROWS else None,
                                           metrics=changes(server,before) if before else None)
                                print(json.dumps(row), file=dst, flush=True)
                    print(tag, 'done', flush=True)
                except Exception as e:
                    print(tag, 'failed', type(e).__name__, flush=True)


def config_for(run, out, warehouse, suite, db, arm):
    text = run.config_text(warehouse, db)
    if arm == 'disabled':
        text += '\n[session]\n"lakeserve.optimizer.dictionary_encoding" = "false"\n'
    config = out / f'{suite}-{arm}.toml'
    config.write_text(text)
    return config


def ranked_groups():
    source = (' FROM tpch_sf10.lineitem l LEFT JOIN tpch_sf10.supplier s'
              ' ON l.l_suppkey = s.s_suppkey GROUP BY s.s_name')
    for key, aggregate in [('max', 'MAX(l.l_orderkey)'), ('count', 'COUNT(*)')]:
        yield key, ('SELECT s.s_name AS label, ' + aggregate + ' AS value_to_rank'
                    + source + ' ORDER BY value_to_rank DESC, label LIMIT 7')


def time_ranks(run, server, out, mode, arm, rnd):
    # Start after Q10 and Q16. Keep these separate from both the suite
    # and the join controls, with the same six orders of the three arms.
    with (out / 'ranked.jsonl').open('a') as f:
        for p in range(4):
            for q, sql in ranked_groups():
                cpu, host, t = server.cpu(), run.busy_seconds(), time.monotonic()
                # The normal digest sorts rows. Validate tie order as well.
                result = check(server, sql, False)
                answer, count = result.get('sha256'), result.get('count')
                ok = bool(answer) and count == 7
                wall = time.monotonic() - t
                cpu = [round(b-a, 3) for a, b in zip(cpu, server.cpu())]
                row = dict(series='ranked', suite='tpch', mode=mode, arm=arm, round=rnd,
                           query=q, p=p, cpu=cpu, wall=round(wall, 6),
                           foreign_cpu=round(run.busy_seconds() - host - sum(cpu), 3),
                           answer=answer if ok else None, n=count, ok=ok)
                print(json.dumps(row), file=f, flush=True)


def main():
    import run
    parser = argparse.ArgumentParser()
    parser.add_argument('--arm', action='append', required=True)
    parser.add_argument('--warehouse', required=True)
    parser.add_argument('--out', type=pathlib.Path, required=True)
    parser.add_argument('--completed')
    args = parser.parse_args()
    binary = dict(x.split('=', 1) for x in args.arm)
    cfg = json.loads((run.HERE / 'config.json').read_text())
    cases = {s: run.queries_of(s, run.HERE.parent, pathlib.Path('/data/input/tpc-ds'))
             for s in ['clickbench', 'tpch', 'tpcds', 'small']}
    out = args.out
    rng = random.Random(1362028)
    # Everything here runs after the regular nightly comparison. The repeat
    # and join subsets run all six permutations of main, PR and the same PR
    # binary with dictionary encoding off. Every start gets fresh processes.
    # The remaining stress tests compare the two builds in both orders.
    series = [
        ('repeat', 'clickbench', 'cluster', 12, 3, None),
        ('repeat', 'clickbench', 'local', 6, 3, None),
        ('joins', 'tpch', 'local', 6, 4, ['q10', 'q16']),
        ('joins', 'tpch', 'cluster', 6, 4, ['q10', 'q16']),
        ('joins', 'tpcds', 'local', 6, 4, ['q20', 'q22', 'q37', 'q47', 'q57', 'q67', 'q91']),
        ('joins', 'tpcds', 'cluster', 6, 4, ['q20', 'q22', 'q37', 'q47', 'q57', 'q67', 'q91']),
        ('balanced', 'clickbench', 'cluster', 8, 8, ['q21']),
        ('constrained', 'clickbench', 'cluster', 8, 5, ['q5', 'q21']),
        ('variance', 'tpcds', 'cluster', 16, 8, ['q37']),
    ]
    with (out / 'probes.jsonl').open('w') as f:
        for label, suite, mode, starts, passes, selected in series:
            sql, db = cases[suite]
            if selected:
                sql = [(q, dict(sql)[q]) for q in selected]
            crossover = label in ('repeat', 'joins')
            variants = ['baseline', 'candidate', 'disabled'] if crossover else ['baseline', 'candidate']
            permutations = list(itertools.permutations(variants))
            assert starts % len(permutations) == 0
            orders = permutations * (starts // len(permutations))
            rng.shuffle(orders)
            configs = {arm: config_for(run, out, args.warehouse, suite, db, arm) for arm in variants}
            for rnd, order in enumerate(orders):
                for arm in order:
                    tag = f'{label}-{mode}-{arm}-{rnd}'
                    try:
                        if crossover:
                            subprocess.run('sync; echo 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null',
                                           shell=True, check=True)
                        executable = binary['candidate' if arm == 'disabled' else arm]
                        with run.start(executable, mode, configs[arm], out / 'logs', tag,
                                       cfg['hosts']['nightly']['memory_mib'], run.REUSE_OFF, out / 'scratch') as server:
                            if label == 'constrained':
                                # After registration restrict just the first worker to one CPU.
                                subprocess.run(['taskset', '-apc', '0', str(server.procs[1].pid)], check=True)
                            for p in range(passes):
                                for q, statement in sql:
                                    before = metrics(server) if not crossover else None
                                    cpu, host, t = server.cpu(), run.busy_seconds(), time.monotonic()
                                    ok, answer, count = server.query(statement, 600)
                                    wall = time.monotonic() - t
                                    cpu = [round(b-a, 3) for a, b in zip(cpu, server.cpu())]
                                    row = dict(series=label, suite=suite, mode=mode, arm=arm, round=rnd,
                                               query=q, p=p, cpu=cpu, wall=round(wall, 6),
                                               foreign_cpu=round(run.busy_seconds() - host - sum(cpu), 3),
                                               answer=answer if ok and count < run.HTTP_ROWS else None,
                                               error=None if ok else answer,
                                               metrics=changes(server, before) if not crossover else None)
                                    print(json.dumps(row), file=f, flush=True)
                            if label == 'joins' and suite == 'tpch':
                                time_ranks(run, server, out, mode, arm, rnd)
                        print(tag, 'done', flush=True)
                    except Exception as e:
                        print(tag, 'failed', type(e).__name__, flush=True)

            # Copy only at a series boundary, with all its servers stopped.
            if args.completed:
                for name in ('probes.jsonl', 'ranked.jsonl'):
                    if (out / name).exists():
                        cmd = ['aws', 's3', 'cp', '--quiet', str(out / name),
                               args.completed + '/' + name]
                        if subprocess.run(cmd, check=False, stderr=subprocess.DEVNULL).returncode:
                            print('intermediate upload failed', name, flush=True)

    # EXPLAIN ANALYZE is always after the timed starts, in new processes.
    for suite, selected in [('small', []), ('clickbench', None), ('tpch', ['q10', 'q16']),
                            ('tpcds', ['q20', 'q22', 'q37', 'q47', 'q57', 'q67', 'q91'])]:
        sql, db = cases[suite]
        for mode in ['local', 'cluster']:
            for arm in ['baseline', 'candidate', 'disabled']:
                config = config_for(run, out, args.warehouse, suite, db, arm)
                tag = f'plan-{suite}-{mode}-{arm}'
                try:
                    executable = binary['candidate' if arm == 'disabled' else arm]
                    with run.start(executable, mode, config, out / 'logs', tag,
                                   cfg['hosts']['nightly']['memory_mib'], run.REUSE_OFF, out / 'scratch') as server:
                        for q, statement in sql:
                            if selected is not None and q not in selected:
                                continue
                            plan = explain(server, statement)
                            (out / f'{tag}-{q}.json').write_text(json.dumps(plan))
                        if suite == 'tpch':
                            for q, query in ranked_groups():
                                plan = explain(server, query)
                                (out / f'ranked-{mode}-{arm}-{q}.json').write_text(json.dumps(plan))
                        with (out / 'validation.jsonl').open('a') as valid:
                            for name, q, query, paginate in controls(cases):
                                if name != suite:
                                    continue
                                try:
                                    result = check(server, query, paginate)
                                except Exception as e:
                                    result = dict(error=type(e).__name__)
                                print(json.dumps(dict(arm=arm, mode=mode, suite=suite, query=q,
                                                      **result)), file=valid, flush=True)
                    print(tag, 'done', flush=True)
                except Exception as e:
                    print(tag, 'failed', type(e).__name__, flush=True)


    differential(run, out, args.warehouse, binary, cfg, cases)
    reuse_starts(run, out, args.warehouse, binary, cfg, cases)


if __name__ == '__main__':
    main()
