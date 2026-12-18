"""Run real compaction and concurrent scans against a new, deliberately pressured table.

python bench/writes/pressure.py /path/to/lakeserve
Requires pyiceberg[pyarrow] and numpy. All processes and data are temporary and local.
"""
import argparse
import concurrent.futures
import http.client
import json
import pathlib
import tempfile
import threading
import time

import numpy as np
from pyarrow.parquet import ParquetFile
from pyiceberg.table import StaticTable

from buffered import arrow_payload, request, servers, times

# Use a small backlog to force actual pressure and rewrites with a modest amount of data.
CREATE = """CREATE TABLE events (id BIGINT, part INT, body STRING) USING iceberg TBLPROPERTIES (
    'lakeserve.ingest.batch-statements'='8',
    'lakeserve.maintenance.enabled'='true',
    'lakeserve.maintenance.base'='2',
    'lakeserve.maintenance.slow-inserts-files'='4',
    'lakeserve.maintenance.reject-inserts-files'='10',
    'lakeserve.maintenance.slow-inserts-max-delay-ms'='500',
    'lakeserve.maintenance.reject-retry-after-ms'='250'
)"""
CLIENTS = 8
ROWS = 64


def verify(metadata, acknowledgements):
    """Check the final compacted rows and each row's original append independently."""
    table = StaticTable.from_metadata(metadata.as_uri())
    expected = len(acknowledgements) * ROWS
    ids = table.scan(selected_fields=('id',)).to_arrow()['id'].to_numpy()
    if not np.array_equal(np.sort(ids), np.arange(expected)):
        raise RuntimeError('missing or duplicate IDs in the compacted table')
    appends = {s.snapshot_id: s for s in table.snapshots() if s.summary.operation.value == 'append'}
    if set(appends) != set(acknowledgements.values()):
        raise RuntimeError('append snapshots differ from acknowledgements')
    answers = np.array([acknowledgements[i] for i in range(len(acknowledgements))], dtype=np.int64)
    seen = np.zeros(expected, dtype=bool)
    count = 0
    for snapshot_id, snapshot in appends.items():
        for manifest in snapshot.manifests(table.io):
            if manifest.added_snapshot_id != snapshot_id:
                continue
            for entry in manifest.fetch_manifest_entry(table.io):
                if entry.snapshot_id != snapshot_id:
                    continue
                with table.io.new_input(entry.data_file.file_path).open() as src:
                    ids = ParquetFile(src).read(columns=['id'])['id'].to_numpy()
                if np.any(ids < 0) or np.any(ids >= expected) or np.any(answers[ids // ROWS] != snapshot_id):
                    raise RuntimeError('row acknowledged in the wrong snapshot')
                seen[ids] = True
                count += len(ids)
    if count != expected or not seen.all():
        raise RuntimeError('missing or duplicate IDs in the original appends')
    return dict(checked=count, append_snapshots=len(appends), snapshots=len(table.snapshots()))


def exercise(server, rounds, staged):
    session = None

    def sql(statement):
        nonlocal session
        body = json.dumps(dict(sql=statement, session=session))
        result = json.loads(request(server.http, '/v1/query', body))
        session = result['session']
        return result['rows']

    # Create after startup to cover the interval before the next catalog listing.
    if staged:
        sql(CREATE.replace("'lakeserve.ingest.batch-statements'='8',",
                           "'lakeserve.ingest.batch-wait-ms'='200', 'lakeserve.ingest.write-bytes'='1',"))
    else:
        sql(CREATE)
    shape = argparse.Namespace(rows=ROWS, partitions=1, wide=False, ipc_batch_rows=None)
    data = [arrow_payload(i, shape) for i in range(CLIENTS * rounds)]
    start = threading.Barrier(CLIENTS + 1, timeout=60)
    done = threading.Event()

    def read():
        samples = []
        last = 0
        while not done.wait(.08):
            t = time.monotonic()
            count, unique = map(int, sql('SELECT count(*), count(DISTINCT id) FROM events')[0])
            if count != unique or count % ROWS or count < last:
                raise RuntimeError(f'partial, regressing or duplicate rows in scan {last} -> {count}, {unique} unique')
            samples.append(time.monotonic() - t)
            last = count
        return samples

    def write(client):
        conn = http.client.HTTPConnection('127.0.0.1', server.http, timeout=90)
        replies = []
        refused = 0
        try:
            conn.connect()
            start.wait()
            for i in range(client, len(data), CLIENTS):
                if staged and client >= CLIENTS // 2:
                    time.sleep(.07)
                first = time.monotonic()
                while True:
                    conn.request('POST', '/v1/ingest?table=events', data[i],
                                 {'Content-Type': 'application/vnd.apache.arrow.stream'})
                    response = conn.getresponse()
                    result = json.loads(response.read())
                    if response.status == 200 and result['rows'] == ROWS and result['snapshot_id']:
                        replies.append((i, result['snapshot_id'], time.monotonic() - first))
                        break
                    # Only retry explicit file-backlog refusals. Never replay an ambiguous commit.
                    if (response.status != 503 or 'small files' not in result.get('error', '')
                            or int(response.getheader('Retry-After', '0')) <= 0
                            or result.get('retry_after_ms', 0) <= 0):
                        raise RuntimeError((response.status, result))
                    if time.monotonic() - first > 90:
                        raise RuntimeError('compaction did not relieve pressure within 90 seconds')
                    refused += 1
                    time.sleep(result['retry_after_ms'] / 1000)
            return replies, refused
        finally:
            conn.close()

    with concurrent.futures.ThreadPoolExecutor(CLIENTS + 1) as pool:
        reader = pool.submit(read)
        tasks = [pool.submit(write, client) for client in range(CLIENTS)]
        started = time.monotonic()
        start.wait()
        try:
            results = [task.result() for task in tasks]
        finally:
            done.set()
        elapsed = time.monotonic() - started
        reads = reader.result()
    metrics = {}
    for line in request(server.metrics, '/metrics').decode().splitlines():
        if line.startswith(('lakeserve_insert_', 'lakeserve_maintenance_')):
            key, value = line.split()
            metrics[key] = float(value)
    refused = sum(n for _, n in results)
    if (metrics['lakeserve_insert_backlog_total'] != refused or metrics['lakeserve_insert_buffered_bytes']
            or metrics['lakeserve_maintenance_failures_total'] or not metrics['lakeserve_maintenance_compactions_total']
            or not reads):
        raise RuntimeError(f'incomplete maintenance exercise {metrics}')
    combined = int(metrics.get('lakeserve_insert_combined_commits_total', 0))
    if staged and not combined:
        raise RuntimeError('no snapshot combined multiple writer jobs')
    replies = [reply for group, _ in results for reply in group]
    return ({i: sid for i, sid, _ in replies},
            dict(clients=CLIENTS, requests=len(data), rows_per_request=ROWS, seconds=round(elapsed, 3),
                 combined_commits=combined, reads=len(reads), refused=refused, compactions=int(metrics['lakeserve_maintenance_compactions_total']),
                 conflicts=int(metrics['lakeserve_maintenance_conflicts_total']),
                 insert_with_retries=times([t for _, _, t in replies]), read_latency=times(reads)))


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('binary')
    ap.add_argument('--staged', action='store_true', help='exercise multi-job snapshots during compaction')
    ap.add_argument('--requests', type=int, default=45, help='requests per client')
    args = ap.parse_args()
    if args.requests <= 0:
        ap.error('requests must be positive')
    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp).resolve()
        warehouse = root / 'warehouse'
        (warehouse / 'default').mkdir(parents=True)
        config = root / 'config.toml'
        config.write_text('[catalog]\ndefault_catalog = "local"\n'
                          f'list = [{{name="local", type="iceberg_local", warehouse="{warehouse.as_uri()}"}}]\n'
                          '[maintenance]\nenabled = true\n')
        with servers.start(args.binary, 'cluster', config, root, 'pressure') as server:
            answers, results = exercise(server, args.requests, args.staged)
        metadata = max((warehouse / 'default' / 'events' / 'metadata').glob('v*.metadata.json'),
                       key=lambda p: int(p.name[1:].split('.')[0]))
        print(json.dumps(dict(**results, **verify(metadata, answers))))


if __name__ == '__main__':
    main()
