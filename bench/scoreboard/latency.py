"""Compare distributed scan latency apart from the standard suites."""
import argparse
import concurrent.futures
import http.client
import json
import pathlib
import random
import re
import time
import run

# Read the same columns with different amounts of computation.
queries = dict(json.loads((run.HERE.parent / 'modes/repeated-scans.json').read_text()))
queries.update(
    web_dist='select count(distinct ws_promo_sk) from web_sales',
    web_math='select sum(sqrt(abs(ws_sold_date_sk))*log(2,1+abs(ws_sold_date_sk))) from web_sales',
    customer='select min(lower(trim(c_last_name))) from customer',
    store='select sum(ss_quantity) from store_sales',
)
dashboard = {}
for table, group, qty, a, b, c, d in [
    ('store_sales','ss_store_sk','ss_quantity','ss_net_paid','ss_sales_price','ss_ext_tax','ss_coupon_amt'),
    ('catalog_sales','cs_warehouse_sk','cs_quantity','cs_net_paid','cs_sales_price','cs_ext_tax','cs_coupon_amt'),
    ('web_sales','ws_web_site_sk','ws_quantity','ws_net_paid','ws_sales_price','ws_ext_tax','ws_coupon_amt'),
    ('store_returns','sr_store_sk','sr_return_quantity','sr_return_amt','sr_fee','sr_net_loss','sr_refunded_cash'),
    ('catalog_returns','cr_warehouse_sk','cr_return_quantity','cr_return_amount','cr_fee','cr_net_loss','cr_refunded_cash'),
    ('web_returns','wr_web_page_sk','wr_return_quantity','wr_return_amt','wr_fee','wr_net_loss','wr_refunded_cash'),
    ('inventory','inv_warehouse_sk','inv_quantity_on_hand','inv_item_sk','inv_warehouse_sk','inv_date_sk',None),
]:
    sums = ', '.join(f'sum({v})' for v in [qty, a, b, c, d] if v)
    dashboard[table+'_wide'] = f'select {group}, count(*), {sums} from {table} group by {group}'
    dashboard[table+'_sum'] = f'select sum({qty}) from {table}'
    dashboard[table+'_filter'] = f'select count(*) from {table} where {qty} > 50'
    dashboard[table+'_minmax'] = f'select min({a}), max({a}) from {table} where {qty} between 10 and 20'


def counters(srv):
    values = []
    for p in srv.procs:
        port = p.args[p.args.index('--metrics-address')+1]
        conn = http.client.HTTPConnection(port, timeout=10)
        try:
            conn.request('GET', '/metrics')
            text = conn.getresponse().read().decode()
            values.append({k:float(v) for k,v in re.findall(
                r'^lakeserve_((?:fanout|query_placements|memory_reclaims|object_store_get|steered_scans|parquet_decompressed)[^ ]*) (\S+)$',text,re.M)})
        finally:
            conn.close()
    return values


def schedule(mix, seed, rate, seconds, randomize):
    rng = random.Random(12345+seed)
    names = []
    while len(names) < rate*seconds:
        cycle = list(mix)
        rng.shuffle(cycle)
        names += cycle
    rng = random.Random(7623+seed)
    intervals = [rng.expovariate(rate) if randomize else 1/rate for _ in range(rate*seconds)]
    elapsed = 0
    scale = seconds / sum(intervals)
    for name, interval in zip(names,intervals):
        yield elapsed, name
        elapsed += interval * scale


def measure(server, case, trial, duration):
    serial = case in ('serial', 'serial_default')
    texts = dashboard if case=='dashboard' else queries
    heavy = ['quantity_hash','item_normalization','catalog_normalization']
    brief = [name for name in queries if name not in heavy]
    names = brief*6 + heavy if case=='short' else list(texts)
    rate = 30 if case in ('short', 'regular30', 'random30') else 8
    clients = 16
    if not serial and case != 'dashboard':
        plan = list(schedule(names, trial, rate, duration, case in ('random', 'random30')))

    def request(name, due=None):
        begin = time.monotonic()
        ok, digest, count = server.query(texts[name], 180)
        end = time.monotonic()
        return [name, round((begin-start)*1000,3), round((begin-due)*1000,3) if due else 0,
                round((end-(due or begin))*1000,3), digest if ok else None, count, None if ok else digest[:120]]
    start = time.monotonic()
    warm = [] if serial else [request(name) for _ in range(2) for name in texts]
    before = counters(server)
    cpu0 = server.cpu()
    start = time.monotonic()
    if serial:
        records = [request(name) for name in names for _ in range(7)]
    else:
        def loop(i):
            rows = []
            while time.monotonic()-start < duration:
                rows.append(request(names[i % len(names)]))
                i += 1
            return rows
        with concurrent.futures.ThreadPoolExecutor(clients) as pool:
            if case=='dashboard':
                records = [r for thread in pool.map(loop, range(clients)) for r in thread]
            else:
                pending = []
                for elapsed, name in plan:
                    due = start+elapsed
                    time.sleep(max(0, due-time.monotonic()))
                    pending.append(pool.submit(request, name, due))
                records = [f.result() for f in pending]
    wall = time.monotonic()-start
    cpu = [round(b-a,3) for a,b in zip(cpu0, server.cpu())]
    diff = [{k:v-a.get(k,0) for k,v in b.items() if a.get(k,0)!=v} for a,b in zip(before,counters(server))]
    return dict(warm=warm, records=records, seconds=wall, cpu=cpu, peak=server.peak_mib(), counters=diff)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--arm', action='append', required=True)
    p.add_argument('--warehouse', required=True)
    p.add_argument('--out', type=pathlib.Path, required=True)
    p.add_argument('--pairs',type=int,required=True)
    args = p.parse_args()
    paths = dict(item.split('=',1) for item in args.arm)
    memory = json.loads((run.HERE/'config.json').read_text())['memory_mib']
    memory['worker'] //= 2
    out = args.out
    config = out/'latency.toml'
    # A request without a session opens one, held for a minute: past ~17 queries/s the default
    # 1024 fill up. Both arms get the same limit.
    config.write_text(run.config_text(args.warehouse, 'tpcds_sf10') + '\n[spark]\nmax_sessions = 65536\n')
    # Check the same page with ties resolved. Leave the scoreboard queries unchanged.
    click = dict(run.queries_of('clickbench',run.HERE.parent,None)[0])['q41']
    ordered = click.replace('PageViews DESC LIMIT', 'PageViews DESC, WindowClientWidth, WindowClientHeight LIMIT')
    assert ordered != click
    with (out/'q41-check.jsonl').open('w') as f:
        for mode in ():
            for arm in ('baseline','candidate'):
                with run.start(paths[arm], mode, config, out/'logs', 'q41-'+mode+'-'+arm,
                               json.loads((run.HERE/'config.json').read_text())['memory_mib'],
                               run.REUSE_OFF, out/'scratch') as server:
                    for i in range(4):
                        ok, answer, n = server.query(ordered,180)
                        print(json.dumps([mode,arm,i,ok,answer,n]),file=f,flush=True)
                        assert ok and server.alive(), (mode,arm,answer)
    with (out/'latency.jsonl').open('w') as f:
        # Exercise the full scan mix at 30/s as well as the short-query-heavy mix.
        # 32-core rerun: only the concurrent cases, under the capacity the earlier regression was seen at.
        for case,seconds in [('dashboard',36), ('paced',30), ('random',30),
                             ('short',24), ('regular30',60), ('random30',60)]:
            for trial in range(args.pairs):
                order = ['baseline','candidate']
                if trial%2: order.reverse()
                for name in order:
                    label = f'{case}-{trial}-{name}'
                    with run.start(paths[name], 'cluster', config, out/'logs', label, memory,
                                   {} if case == 'serial_default' else run.REUSE_OFF, out/'scratch', workers=4) as server:
                        row = measure(server,case,trial,seconds)
                        print(json.dumps(dict(arm=name,case=case,trial=trial,**row)),file=f,flush=True)
                        errors = [r for r in row['warm'] + row['records'] if r[-1] is not None]
                        if errors or not server.alive():
                            raise RuntimeError(f"{label} failed, first errors {errors[:3]}")
                        print(label,len(row['records']),round(row['seconds'],2),flush=True)

if __name__=='__main__':
    main()
