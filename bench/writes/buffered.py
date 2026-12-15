"""Exercise concurrent buffered inserts against a temporary warehouse, locally or with two workers.

python bench/writes/buffered.py /path/to/lakeserve --mode cluster --clients 32 --wait-ms 100
Use the same arguments for a base binary that ignores the new table properties. For an independent
read of the final snapshot, install pyiceberg[pyarrow] and pass --verify-iceberg. No external services.
"""
import argparse
import concurrent.futures
import http.client
import json
import math
import pathlib
import sys
import tempfile
import threading
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / 'modes'))
import servers  # noqa: E402


def request(port, path, data=None):
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=120)
    try:
        conn.request('POST' if data is not None else 'GET', path, data)
        response = conn.getresponse()
        body = response.read()
        if response.status != 200:
            raise RuntimeError(f'{response.status} {body[:500]}')
        return body
    finally:
        conn.close()


def counters(server):
    values = {}
    for line in request(server.metrics, '/metrics').decode().splitlines():
        if line.startswith(('lakeserve_insert_', 'lakeserve_query_placements_total')):
            name, value = line.split()
            values[name] = float(value)
    return values


def times(latencies):
    ordered = sorted(latencies)
    return {f'p{p}_ms': round(ordered[math.ceil(len(ordered) * p / 100) - 1] * 1000, 2)
            for p in (50, 95, 99)} if ordered else {}


def measure(server, warehouse, args):
    session = None

    def sql(statement):
        nonlocal session
        body = json.dumps(dict(sql=statement, session=session))
        result = json.loads(request(server.http, '/v1/query', body))
        session = result['session']
        return result['rows']

    props = {'lakeserve.ingest.batch-wait-ms': args.wait_ms,
             'lakeserve.ingest.batch-bytes': args.batch_bytes,
             'lakeserve.ingest.batch-statements': args.batch_statements,
             'lakeserve.ingest.buffer-bytes': args.buffer_bytes}
    if args.maintained:
        props['lakeserve.maintenance.enabled'] = 'true'
    settings = ','.join(f"'{k}'='{v}'" for k, v in props.items() if v is not None)
    partition = ' PARTITIONED BY (part)' if args.partitions > 1 else ''
    sql('SET lakeserve.max_staleness_secs = 0')
    sql('CREATE TABLE events (id BIGINT, part INT, body STRING) USING iceberg' +
        partition + (f' TBLPROPERTIES ({settings})' if settings else ''))
    start = threading.Event()
    done = threading.Event()

    def write(client):
        samples = []
        start.wait()
        for i in range(args.requests):
            index = i * args.clients + client
            if args.rate:
                delay = started + index / args.rate - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
            first = index * args.rows
            payload = ''.join(
                f'{{"id":{row},"part":{row % args.partitions},"body":"event {row:016x}"}}\n'
                for row in range(first, first + args.rows)).encode()
            t = time.monotonic()
            result = json.loads(request(server.http, '/v1/ingest?table=events', payload))
            if result['rows'] != args.rows or result['snapshot_id'] is None:
                raise RuntimeError(result)
            samples.append((time.monotonic() - t, result['snapshot_id']))
        return samples

    def read():
        samples = []
        seen = 0
        start.wait()
        while not done.wait(.05):
            t = time.monotonic()
            count = int(sql('SELECT count(*), sum(id % 101) FROM events')[0][0])
            samples.append(time.monotonic() - t)
            if count < seen or count % args.rows:
                raise RuntimeError(f'partial or regressing read: {seen} -> {count}')
            seen = count
        return samples

    before, cpu = counters(server), server.cpu()
    with concurrent.futures.ThreadPoolExecutor(args.clients + 1) as pool:
        writes = [pool.submit(write, client) for client in range(args.clients)]
        reads = pool.submit(read)
        started = time.monotonic()
        start.set()
        try:
            # Payload IDs interleave clients, so index answers in the same order.
            rounds = zip(*(task.result() for task in writes))
            samples = [sample for group in rounds for sample in group]
            duration = time.monotonic() - started
        finally:
            done.set()
        scans = reads.result()
    cpu = [round(b - a, 3) for a, b in zip(cpu, server.cpu())]
    metrics = {k: round(v - before.get(k, 0), 6) for k, v in counters(server).items()
               if v != before.get(k, 0)}
    expected = args.clients * args.requests * args.rows
    actual = sql('SELECT count(*), count(DISTINCT id), min(id), max(id) FROM events')
    if list(map(int, actual[0])) != [expected, expected, 0, expected - 1]:
        raise RuntimeError(f'missing or duplicate rows: {actual}')
    table = warehouse / 'default' / 'events'
    metadata = max((table / 'metadata').glob('v*.metadata.json'),
                   key=lambda path: int(path.name[1:].split('.')[0]))
    snapshots = {s['snapshot-id'] for s in json.loads(metadata.read_text())['snapshots']}
    if snapshots != {s for _, s in samples}:
        raise RuntimeError('acknowledged snapshot IDs differ from the snapshots in Iceberg')
    if args.verify_iceberg:
        from pyarrow.parquet import ParquetFile
        from pyiceberg.table import StaticTable
        tab = StaticTable.from_metadata(metadata.as_uri())
        ids = tab.scan(selected_fields=('id',)).to_arrow()['id']
        if len(ids) != expected or len(ids.unique()) != expected:
            raise RuntimeError('independent reader found missing or duplicate rows')
        # Check each row against the snapshot reported to that particular caller.
        # The warehouse is append-only and no compactor runs during this test.
        for manifest in tab.current_snapshot().manifests(tab.io):
            for entry in manifest.fetch_manifest_entry(tab.io):
                with tab.io.new_input(entry.data_file.file_path).open() as src:
                    batch = ParquetFile(src).read(columns=['id'])
                    for row in batch['id'].to_pylist():
                        if samples[row // args.rows][1] != entry.snapshot_id:
                            raise RuntimeError(f'row {row} acknowledged in the wrong snapshot')
    return dict(rows=expected, seconds=round(duration, 3), rows_per_s=round(expected / duration),
                commits=len(snapshots), files=len(list(table.rglob('*.parquet'))),
                inserts=times([t for t, _ in samples]), scans=times(scans), cpu_s=cpu,
                peak_mib=server.peaks(), metrics=metrics)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('binary')
    ap.add_argument('--mode', choices=['local', 'cluster'], default='local')
    ap.add_argument('--clients', type=int, default=16)
    ap.add_argument('--requests', type=int, default=20, help='per client')
    ap.add_argument('--rows', type=int, default=128, help='per request')
    ap.add_argument('--rate', type=int, help='pace arrivals at this many requests/s across clients')
    ap.add_argument('--partitions', type=int, default=1)
    ap.add_argument('--maintained', action='store_true', help='apply file pressure without a compactor')
    ap.add_argument('--wait-ms', type=int)
    ap.add_argument('--batch-bytes', type=int)
    ap.add_argument('--batch-statements', type=int)
    ap.add_argument('--buffer-bytes', type=int)
    ap.add_argument('--verify-iceberg', action='store_true')
    args = ap.parse_args()
    if min(args.clients, args.requests, args.rows, args.partitions) <= 0 or (args.rate is not None and args.rate <= 0):
        ap.error('clients, requests, rate, rows and partitions must be positive')
    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp).resolve()
        warehouse = root / 'warehouse'
        (warehouse / 'default').mkdir(parents=True)
        config = root / 'config.toml'
        config.write_text('[catalog]\ndefault_catalog = "local"\n'
                          f'list = [{{name="local", type="iceberg_local", warehouse="{warehouse.as_uri()}"}}]\n')
        with servers.start(args.binary, args.mode, config, root, 'ingest') as server:
            print(json.dumps(dict(args=vars(args), **measure(server, warehouse, args))))


if __name__ == '__main__':
    main()
