"""Exercise concurrent buffered inserts against a temporary warehouse, locally or with two workers.

python bench/writes/buffered.py /path/to/lakeserve --mode cluster --clients 32 --wait-ms 100
Payloads are prebuilt. Budget about 38 bytes per row for Arrow, 112 for --wide or 56 for NDJSON.
For bulk inserts install PyArrow. Add --wide for a seeded 96-byte random string per row.
python bench/writes/buffered.py /path/to/lakeserve --format arrow --clients 16 --requests 10 \
    --rows 100000 --wait-ms 500 --batch-statements 16 --no-reader --verify-iceberg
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


def request(port, path, data=None, *, conn=None, headers=None):
    own = conn is None
    if own:
        conn = http.client.HTTPConnection('127.0.0.1', port, timeout=120)
    try:
        conn.request('POST' if data is not None else 'GET', path, data, headers or {})
        response = conn.getresponse()
        body = response.read()
        if response.status != 200:
            raise RuntimeError(f'{response.status} {body[:500]}')
        return body
    finally:
        if own:
            conn.close()


def arrow_payload(index, args):
    import numpy as np
    import pyarrow as pa
    import pyarrow.compute as pc

    first = index * args.rows
    ids = np.arange(first, first + args.rows, dtype=np.int64)
    if args.wide:
        rng = np.random.default_rng(index)
        alphabet = np.frombuffer(b'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-', dtype='uint8')
        data = alphabet[rng.integers(0, len(alphabet), size=args.rows * 96, dtype=np.uint8)]
        offsets = np.arange(args.rows + 1, dtype=np.int32) * 96
        body = pa.Array.from_buffers(pa.string(), args.rows, [None, pa.py_buffer(offsets), pa.py_buffer(data)])
        keys = args.partitions if args.partitions > 1 else 100
        part = rng.integers(0, keys, size=args.rows, dtype=np.int32)
    else:
        part = (ids % args.partitions).astype(np.int32)
        digits = pc.utf8_lpad(pc.cast(pa.array(ids), pa.string()), width=16, padding='0')
        body = pc.binary_join_element_wise('event ', digits, '')
    batch = pa.record_batch({'id': ids, 'part': part, 'body': body})
    dst = pa.BufferOutputStream()
    with pa.ipc.new_stream(dst, batch.schema) as stream:
        step = args.ipc_batch_rows or args.rows
        for offset in range(0, args.rows, step):
            stream.write_batch(batch.slice(offset, step))
    return dst.getvalue().to_pybytes()


def ndjson_payload(index, args):
    first = index * args.rows
    return ''.join(
        f'{{"id":{row},"part":{row % args.partitions},"body":"event {row:016d}"}}\n'
        for row in range(first, first + args.rows)).encode()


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


def commit_windows(samples, rows, size):
    """Disjoint intervals. Attribute a whole snapshot to the time of its last reply."""
    by_snapshot = {}
    for latency, snapshot, end in samples:
        by_snapshot.setdefault(snapshot, []).append((latency, end))
    completed = sorted((max(end for _, end in group), group) for group in by_snapshot.values())
    windows, start = [], 0
    for offset in range(0, len(completed), size):
        window = completed[offset:offset + size]
        end = window[-1][0]
        latencies = [latency for _, group in window for latency, _ in group]
        count = len(latencies) * rows
        windows.append(dict(commits_before=offset, commits=len(window), rows=count,
                            seconds=round(end - start, 6),
                            rows_per_s=round(count / (end - start)) if end > start else None,
                            inserts=times(latencies)))
        start = end
    return windows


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
             'lakeserve.ingest.write-bytes': args.write_bytes,
             'lakeserve.ingest.batch-statements': args.batch_statements,
             'lakeserve.ingest.buffer-bytes': args.buffer_bytes,
             'write.parquet.bytes-per-encoder': args.bytes_per_encoder}
    if args.maintained:
        props['lakeserve.maintenance.enabled'] = 'true'
    settings = ','.join(f"'{k}'='{v}'" for k, v in props.items() if v is not None)
    partition = ' PARTITIONED BY (part)' if args.partitions > 1 else ''
    sql('SET lakeserve.max_staleness_secs = 0')
    sql('CREATE TABLE events (id BIGINT, part INT, body STRING) USING iceberg' +
        partition + (f' TBLPROPERTIES ({settings})' if settings else ''))
    table = warehouse / 'default' / 'events'
    for i in range(args.extra_metadata_files):
        (table / 'metadata' / f'unreferenced-{i}.tmp').touch()
    # Keep client-side generation out of the measurements for both formats.
    arrow = args.format == 'arrow'
    encode = arrow_payload if arrow else ndjson_payload
    payloads = [encode(i, args) for i in range(args.clients * args.requests)]
    headers = {'Content-Type': 'application/vnd.apache.arrow.stream' if arrow else 'application/x-ndjson'}
    start = threading.Barrier(args.clients + 1, timeout=120)
    done = threading.Event()

    def write(client):
        samples = []
        conn = http.client.HTTPConnection('127.0.0.1', server.http, timeout=120)
        try:
            conn.connect()
            start.wait()
            for i in range(args.requests):
                index = i * args.clients + client
                if args.rate:
                    delay = started + index / args.rate - time.monotonic()
                    if delay > 0:
                        time.sleep(delay)
                payload = payloads[index]
                t = time.monotonic()
                result = json.loads(request(server.http, '/v1/ingest?table=events', payload,
                                            conn=conn, headers=headers))
                if result['rows'] != args.rows or result['snapshot_id'] is None:
                    raise RuntimeError(result)
                finished = time.monotonic()
                samples.append((finished - t, result['snapshot_id'], finished - started))
        finally:
            conn.close()
        return samples

    def read():
        samples = []
        seen = 0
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
        reads = None if args.no_reader else pool.submit(read)
        started = time.monotonic()
        start.wait()
        try:
            # Payload IDs interleave clients, so index answers in the same order.
            rounds = zip(*(task.result() for task in writes))
            samples = [sample for group in rounds for sample in group]
            duration = time.monotonic() - started
        finally:
            done.set()
        scans = reads.result() if reads else []
    cpu = [round(b - a, 3) for a, b in zip(cpu, server.cpu())]
    metrics = {k: round(v - before.get(k, 0), 6) for k, v in counters(server).items()
               if v != before.get(k, 0)}
    expected = args.clients * args.requests * args.rows
    actual = sql('SELECT count(*), count(DISTINCT id), min(id), max(id) FROM events')
    if list(map(int, actual[0])) != [expected, expected, 0, expected - 1]:
        raise RuntimeError(f'missing or duplicate rows: {actual}')
    metadata = max((table / 'metadata').glob('v*.metadata.json'),
                   key=lambda path: int(path.name[1:].split('.')[0]))
    snapshots = {s['snapshot-id'] for s in json.loads(metadata.read_text())['snapshots']}
    # The driver never expires versions. Include the cumulative metadata cost,
    # since each update can carry the history of the table.
    versions = sum(p.stat().st_size for p in metadata.parent.glob('v*.metadata.json'))
    avro = sum(p.stat().st_size for p in metadata.parent.glob('*.avro'))
    if snapshots != {s for _, s, _ in samples}:
        raise RuntimeError('acknowledged snapshot IDs differ from the snapshots in Iceberg')
    row_groups = None
    if args.verify_iceberg:
        import numpy as np
        from pyarrow.parquet import ParquetFile
        from pyiceberg.table import StaticTable
        tab = StaticTable.from_metadata(metadata.as_uri())
        seen = np.zeros(expected, dtype=np.bool_)
        row_count = 0
        row_groups = 0
        acknowledgements = np.array([snapshot for _, snapshot, _ in samples], dtype=np.int64)
        # Check each row against the snapshot reported to that particular caller.
        # The warehouse is append-only and no compactor runs during this test.
        for manifest in tab.current_snapshot().manifests(tab.io):
            for entry in manifest.fetch_manifest_entry(tab.io):
                with tab.io.new_input(entry.data_file.file_path).open() as src:
                    parquet = ParquetFile(src)
                    row_groups += parquet.num_row_groups
                    for batch in parquet.iter_batches(columns=['id']):
                        ids = batch.column(0).to_numpy()
                        if np.any(ids < 0) or np.any(ids >= expected):
                            raise RuntimeError('independent reader found unexpected IDs')
                        if np.any(acknowledgements[ids // args.rows] != entry.snapshot_id):
                            raise RuntimeError('row acknowledged in the wrong snapshot')
                        seen[ids] = True
                        row_count += len(ids)
        if row_count != expected or not seen.all():
            raise RuntimeError('independent reader found missing or duplicate rows')
    # Under overload a client can fall behind its intended send time. Count that
    # delay as part of paced latency even when requests have to wait at the client.
    scheduled = times([end - i / args.rate for i, (_, _, end) in enumerate(samples)]) if args.rate else None
    files = list(table.rglob('*.parquet'))
    file_sizes = sorted(f.stat().st_size for f in files)
    windows = commit_windows(samples, args.rows, args.window_commits) if args.window_commits else None
    return dict(rows=expected, windows=windows, seconds=round(duration, 3), rows_per_s=round(expected / duration),
                input_bytes=sum(map(len, payloads)), latest_metadata_bytes=metadata.stat().st_size,
                commits=len(snapshots), files=len(files), row_groups=row_groups,
                metadata_json_bytes=versions, metadata_avro_bytes=avro,
                parquet_bytes=sum(file_sizes), median_file_bytes=file_sizes[len(file_sizes) // 2],
                inserts=times([t for t, _, _ in samples]), scheduled=scheduled, scans=times(scans), cpu_s=cpu,
                peak_mib=server.peaks(), metrics=metrics)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('binary')
    ap.add_argument('--mode', choices=['local', 'cluster'], default='local')
    ap.add_argument('--clients', type=int, default=16)
    ap.add_argument('--requests', type=int, default=20, help='per client')
    ap.add_argument('--rows', type=int, default=128, help='per request')
    ap.add_argument('--format', choices=['ndjson', 'arrow'], default='ndjson')
    ap.add_argument('--wide', action='store_true', help='Arrow with random 96-byte strings and random keys')
    ap.add_argument('--ipc-batch-rows', type=int, help='rows per Arrow batch, default one batch per request')
    ap.add_argument('--no-reader', action='store_true', help='isolate writes, still check the final table')
    ap.add_argument('--rate', type=int, help='pace arrivals at this many requests/s across clients')
    ap.add_argument('--partitions', type=int, default=1)
    ap.add_argument('--maintained', action='store_true', help='apply file pressure without a compactor')
    ap.add_argument('--wait-ms', type=int)
    ap.add_argument('--batch-bytes', type=int)
    ap.add_argument('--write-bytes', type=int, help='table writer threshold, 0 disables staging')
    ap.add_argument('--commit-size', type=int, help='server threshold in bytes, useful for smaller load tests')
    ap.add_argument('--interval-ms', type=int, help='server interval in milliseconds')
    ap.add_argument('--batch-statements', type=int)
    ap.add_argument('--buffer-bytes', type=int)
    ap.add_argument('--bytes-per-encoder', type=int, help='opt in to the extra Parquet encoder trigger')
    ap.add_argument('--window-commits', type=int, help='report disjoint windows of N completed snapshots')
    ap.add_argument('--extra-metadata-files', type=int, default=0,
                    help='put N unrelated entries in the temporary metadata directory before timing')
    ap.add_argument('--verify-iceberg', action='store_true')
    args = ap.parse_args()
    if args.write_bytes is not None and args.write_bytes < 0:
        ap.error('write-bytes cannot be negative')
    if args.commit_size is not None and args.commit_size <= 0:
        ap.error('commit-size must be positive')
    if args.interval_ms is not None and args.interval_ms < 0:
        ap.error('interval-ms cannot be negative')
    if args.bytes_per_encoder is not None and args.bytes_per_encoder <= 0:
        ap.error('bytes-per-encoder must be positive')
    if args.window_commits is not None and args.window_commits <= 0:
        ap.error('window-commits must be positive')
    if args.extra_metadata_files < 0:
        ap.error('extra-metadata-files cannot be negative')
    if args.wide and args.format != 'arrow':
        ap.error('--wide requires --format arrow')
    if args.ipc_batch_rows is not None and (args.ipc_batch_rows <= 0 or args.format != 'arrow'):
        ap.error('--ipc-batch-rows requires --format arrow and a positive number of rows')
    if min(args.clients, args.requests, args.rows, args.partitions) <= 0 or (args.rate is not None and args.rate <= 0):
        ap.error('clients, requests, rate, rows and partitions must be positive')
    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp).resolve()
        warehouse = root / 'warehouse'
        (warehouse / 'default').mkdir(parents=True)
        config = root / 'config.toml'
        config.write_text('[catalog]\ndefault_catalog = "local"\n'
                          f'list = [{{name="local", type="iceberg_local", warehouse="{warehouse.as_uri()}"}}]\n')
        with config.open('a') as f:
            f.write('[insert]\n')
            for key in ('commit_size', 'interval_ms'):
                if (value := getattr(args, key)) is not None:
                    f.write(f'{key} = {value}\n')
        with servers.start(args.binary, args.mode, config, root, 'ingest') as server:
            print(json.dumps(dict(args=vars(args), **measure(server, warehouse, args))))


if __name__ == '__main__':
    main()
