"""Exercise concurrent buffered inserts against a temporary warehouse, locally or in a cluster.

python bench/writes/buffered.py /path/to/lakeserve --mode cluster --clients 32 --wait-ms 100
Payloads are prebuilt. Budget about 38 bytes per row for Arrow, 112 for --wide or 56 for NDJSON.
For bulk inserts install PyArrow. Add --wide for a seeded 96-byte random string per row.
python bench/writes/buffered.py /path/to/lakeserve --format arrow --clients 16 --requests 10 \
    --rows 100000 --wait-ms 500 --batch-statements 16 --no-reader --verify-iceberg
Compare --adaptive and --no-adaptive on the same binary without table triggers. Omit both for
older binaries. For an independent read of the final snapshot, install pyiceberg[pyarrow] and
pass --verify-iceberg. Compare automatic writer layout with --fanout and --no-fanout.
python bench/writes/buffered.py /path/to/lakeserve --format arrow --partitions 64 --clients 1 \
    --requests 1 --rows 65536 --body-bytes 240 --ipc-batch-rows 8192 --no-reader --verify-iceberg
For concurrent table writers, repeat with and without --worker-min-bytes on the same server build.
python bench/writes/buffered.py /path/to/lakeserve --mode cluster --workers 3 --tables 6 \
    --worker-min-bytes 8388608 --clients 6 --requests 5 --format arrow --wide --body-bytes 240 \
    --rows 32768 --interval-ms 0 --no-reader --verify-iceberg
No external services.
"""
import argparse
from collections import Counter
import concurrent.futures
import functools
import http.client
import json
import math
import pathlib
import queue
import statistics
import sys
import tempfile
import threading
import time
import uuid

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / 'modes'))
import servers  # noqa: E402


def request(port, path, data=None, *, conn=None, headers=None, count_refusals=False):
    own = conn is None
    if own:
        conn = http.client.HTTPConnection('127.0.0.1', port, timeout=120)
    try:
        try:
            conn.request('POST' if data is not None else 'GET', path, data, headers or {})
        except BrokenPipeError:
            # Admission can reply and close before the body finishes sending.
            # Require the full retryable refusal below. Never replay the body.
            if not count_refusals:
                raise
            response = conn.getresponse()
            if response.status != 503:
                raise
        else:
            response = conn.getresponse()
        body = response.read()
        if count_refusals and response.status == 503:
            error = json.loads(body)
            if (int(response.getheader('Retry-After', '0')) > 0 and error.get('retry_after_ms', 0) > 0
                    and not error.get('commit_state_unknown')):
                # Older servers may refuse admission before reading the body
                # and close the connection without a Connection: close header.
                if not own:
                    conn.close()
                return None
        if response.status != 200:
            raise RuntimeError(f'{response.status} {body[:500]}')
        return body
    finally:
        if own:
            conn.close()


def refresh_idle_connection(conn, idle_since):
    """Connect before the next send. Report only renewals due to idle time."""
    if conn.sock is None:
        conn.connect()
        return False
    # The HTTP listener closes idle connections after 30 s. Leave room for
    # scheduling delays, including when many clients are waiting for work.
    if time.monotonic() - idle_since < 15:
        return False
    conn.close()
    conn.connect()
    return True


@functools.lru_cache(maxsize=1)
def event_prefixes(width):
    """Repeated log fields followed by a unique 16-digit event ID."""
    import pyarrow as pa

    templates = []
    for source in range(64):
        fields = ' '.join(f'field_{i}={source * 17 + i}' for i in range(width // 8 + 1))
        templates.append((f'event source={source} {fields}')[:width - 16])
    return pa.array(templates)


def arrow_payload(index, args):
    import numpy as np
    import pyarrow as pa
    import pyarrow.compute as pc

    first = index * args.rows
    ids = np.arange(first, first + args.rows, dtype=np.int64)
    width = getattr(args, 'body_bytes', None)
    if args.wide:
        width = width or 96
        rng = np.random.default_rng(index)
        alphabet = np.frombuffer(b'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-', dtype='uint8')
        data = alphabet[rng.integers(0, len(alphabet), size=args.rows * width, dtype=np.uint8)]
        offsets = np.arange(args.rows + 1, dtype=np.int32) * width
        body = pa.Array.from_buffers(pa.string(), args.rows, [None, pa.py_buffer(offsets), pa.py_buffer(data)])
        keys = args.partitions if args.partitions > 1 else 100
        part = rng.integers(0, keys, size=args.rows, dtype=np.int32)
    else:
        part = (ids % args.partitions).astype(np.int32)
        digits = pc.utf8_lpad(pc.cast(pa.array(ids), pa.string()), width=16, padding='0')
        prefix = pc.take(event_prefixes(width), ids % 64) if width else 'event '
        body = pc.binary_join_element_wise(prefix, digits, '')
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


def read_schedule(path):
    """One timestamp per request, independent of the connection pool size."""
    try:
        offsets = json.loads(pathlib.Path(path).read_text())
    except (OSError, ValueError) as e:
        raise argparse.ArgumentTypeError(str(e)) from e
    if not isinstance(offsets, list) or not offsets:
        raise argparse.ArgumentTypeError('expected a nonempty JSON array of offsets in seconds')
    previous = 0
    for value in offsets:
        if type(value) not in (int, float) or value < previous or value > threading.TIMEOUT_MAX or not math.isfinite(value):
            raise argparse.ArgumentTypeError('arrival offsets must be finite, nonnegative and in order')
        previous = value
    return offsets


def commit_windows(samples, rows, size, files, schedule):
    """Disjoint intervals. Attribute a whole snapshot to the time of its last reply."""
    by_snapshot = {}
    for i, (latency, snapshot, end) in enumerate(samples):
        if snapshot is not None:
            by_snapshot.setdefault(snapshot, []).append((latency, end, i))
    completed = sorted((max(end for _, end, _ in group), snapshot, group)
                       for snapshot, group in by_snapshot.items())
    windows, start = [], 0
    for offset in range(0, len(completed), size):
        window = completed[offset:offset + size]
        end = window[-1][0]
        latencies = [latency for _, _, group in window for latency, _, _ in group]
        scheduled = times([reply - schedule[i] for _, _, group in window
                           for _, reply, i in group]) if schedule else None
        count = len(latencies) * rows
        windows.append(dict(commits_before=offset, commits=len(window), rows=count,
                            files=sum(files[snapshot] for _, snapshot, _ in window),
                            last_ack_s=round(end, 6), scheduled=scheduled,
                            seconds=round(end - start, 6),
                            rows_per_s=round(count / (end - start)) if end > start else None,
                            inserts=times(latencies)))
        start = end
    return windows


def verify_table(metadata, table, tables, samples, rows):
    """Requests go round-robin. Check every ID against its own table and snapshot."""
    import numpy as np
    from pyarrow.parquet import ParquetFile
    from pyiceberg.table import StaticTable

    tab = StaticTable.from_metadata(metadata.as_uri())
    requests = samples[table::tables]
    acknowledgements = np.array([key[1] if key else -1 for _, key, _ in requests], dtype=np.int64)
    seen = np.zeros((len(acknowledgements), rows), dtype=np.bool_)
    row_count = row_groups = 0
    current = tab.current_snapshot()
    manifests = current.manifests(tab.io) if current else []
    for manifest in manifests:
        for entry in manifest.fetch_manifest_entry(tab.io):
            with tab.io.new_input(entry.data_file.file_path).open() as src:
                parquet = ParquetFile(src)
                row_groups += parquet.num_row_groups
                for batch in parquet.iter_batches(columns=['id']):
                    ids = batch.column(0).to_numpy()
                    request = ids // rows
                    if np.any(ids < 0) or np.any(request >= len(samples)) or np.any(request % tables != table):
                        raise RuntimeError('independent reader found unexpected IDs')
                    if np.any(acknowledgements[request // tables] != entry.snapshot_id):
                        raise RuntimeError('row acknowledged in the wrong snapshot')
                    seen[request // tables, ids % rows] = True
                    row_count += len(ids)
    wanted = np.array([rows if key else 0 for _, key, _ in requests])
    if row_count != wanted.sum() or not np.array_equal(seen.sum(axis=1), wanted):
        raise RuntimeError('independent reader found missing, duplicate or refused rows')
    return row_groups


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
    if args.fanout is not None:
        props['write.spark.fanout.enabled'] = str(args.fanout).lower()
    if args.maintained:
        props['lakeserve.maintenance.enabled'] = 'true'
    settings = ','.join(f"'{k}'='{v}'" for k, v in props.items() if v is not None)
    partition = ' PARTITIONED BY (part)' if args.partitions > 1 else ''
    sql('SET lakeserve.max_staleness_secs = 0')
    tables = ['events'] if args.tables == 1 else [f'events{i}' for i in range(args.tables)]
    for name in tables:
        sql(f'CREATE TABLE {name} (id BIGINT, part INT, body STRING) USING iceberg' +
            partition + (f' TBLPROPERTIES ({settings})' if settings else ''))
        for i in range(args.extra_metadata_files):
            (warehouse / 'default' / name / 'metadata' / f'unreferenced-{i}.tmp').touch()
    # Keep client-side generation out of the measurements for both formats.
    arrow = args.format == 'arrow'
    encode = arrow_payload if arrow else ndjson_payload
    schedule = getattr(args, 'schedule', None)
    count_refusals = getattr(args, 'count_refusals', False)
    count = len(schedule) if schedule else args.clients * args.requests
    if args.rate:
        schedule = [i / args.rate for i in range(count)]
    payloads = [encode(i, args) for i in range(count)]
    input_bytes = sum(map(len, payloads))
    headers = {'Content-Type': 'application/vnd.apache.arrow.stream' if arrow else 'application/x-ndjson'}

    paths = [f'/v1/ingest?table={name}' for name in tables]
    producers = []
    if getattr(args, 'producer', False):
        producers = [str(uuid.uuid4()) for _ in range(args.clients)]
        uuids = [json.loads(request(server.http, f'{path}&producer={producers[0]}'))['table_uuid']
                 for path in paths]
    last = [{} for _ in range(args.clients)]

    def begin():
        nonlocal started
        started = time.monotonic()

    started = None
    start = threading.Barrier(args.clients + 1, action=begin, timeout=120)
    done = threading.Event()

    arrivals = queue.SimpleQueue()
    samples = [None] * len(payloads)
    reconnects = [0] * args.clients

    def write(client):
        conn = http.client.HTTPConnection('127.0.0.1', server.http, timeout=120)
        try:
            try:
                conn.connect()
                idle_since = time.monotonic()
            except OSError:
                start.abort()
                raise
            start.wait()
            # Scheduled producers never wait on a particular client's
            # acknowledgement. Any free connection can take the next arrival.
            indices = (iter(arrivals.get, None) if schedule
                       else range(client, len(payloads), args.clients))
            sequences = Counter()
            for index in indices:
                payload = payloads[index]
                if refresh_idle_connection(conn, idle_since):
                    reconnects[client] += 1
                t = time.monotonic()
                table = index % len(tables)
                target = paths[table]
                if producers:
                    table_uuid, sequence = uuids[table], sequences[table]
                    target += f'&producer={producers[client]}&table_uuid={table_uuid}&sequence={sequence}'
                body = request(server.http, target, payload, conn=conn, headers=headers,
                               count_refusals=count_refusals)
                snapshot = None
                if body is not None:
                    result = json.loads(body)
                    snapshot = result['snapshot_id']
                    if result['rows'] != args.rows or snapshot is None:
                        raise RuntimeError(result)
                    if producers:
                        if (result['producer'], result['table_uuid'], result['sequence']) != (
                                producers[client], table_uuid, sequence):
                            raise RuntimeError(result)
                        last[client][table] = target, index, result
                        sequences[table] += 1
                finished = time.monotonic()
                idle_since = finished
                # Snapshot IDs are local to a table.
                key = (table, snapshot) if snapshot is not None else None
                samples[index] = (finished - t, key, finished - started)
        finally:
            conn.close()

    observed = [[] for _ in tables]

    def read():
        samples = []
        while not done.wait(.05):
            table = len(samples) % len(tables)
            seen = observed[table][-1] if observed[table] else 0
            t = time.monotonic()
            count = int(sql(f'SELECT count(*), sum(id % 101) FROM {tables[table]}')[0][0])
            samples.append(time.monotonic() - t)
            if count < seen or count % args.rows:
                raise RuntimeError(f'partial or regressing read: {seen} -> {count}')
            observed[table].append(count)
        return samples

    before, cpu = counters(server), server.cpu()
    with concurrent.futures.ThreadPoolExecutor(args.clients + 1) as pool:
        writes = [pool.submit(write, client) for client in range(args.clients)]
        reads = None if args.no_reader else pool.submit(read)
        try:
            start.wait()
            if schedule:
                try:
                    for index, offset in enumerate(schedule):
                        delay = started + offset - time.monotonic()
                        if delay > 0:
                            time.sleep(delay)
                        arrivals.put(index)
                finally:
                    for _ in writes:
                        arrivals.put(None)
            for task in writes:
                task.result()
            duration = time.monotonic() - started
        finally:
            done.set()
        scans = reads.result() if reads else []
    cpu = [round(b - a, 3) for a, b in zip(cpu, server.cpu())]
    # Exclude the independent verification scan and its distinct-ID hash table.
    peaks = server.peaks()
    accepted = [i for i, (_, snapshot, _) in enumerate(samples) if snapshot is not None]
    accepted_bytes = sum(len(payloads[i]) for i in accepted)
    metrics = {k: round(v - before.get(k, 0), 6) for k, v in counters(server).items()
               if v != before.get(k, 0)}
    for target, index, original in (item for client in last for item in client.values()):
        replay = json.loads(request(server.http, target, payloads[index], headers=headers))
        if replay != original:
            raise RuntimeError(f'replay returned a different acknowledgement: {original} -> {replay}')
    del payloads
    expected = len(accepted) * args.rows
    added = {}
    versions = avro = latest = 0
    files = []
    row_groups = 0 if args.verify_iceberg or count_refusals else None
    for table, name in enumerate(tables):
        indices = [i for i in range(table, count, len(tables)) if samples[i][1] is not None]
        actual = sql(f'SELECT count(*), count(DISTINCT id), min(id), max(id) FROM {name}')
        if list(map(int, actual[0][:2])) != [len(indices) * args.rows] * 2:
            raise RuntimeError(f'missing or duplicate rows in {name}: {actual}')
        if indices and list(map(int, actual[0][2:])) != [indices[0] * args.rows, (indices[-1] + 1) * args.rows - 1]:
            raise RuntimeError(f'unexpected ID bounds in {name}: {actual}')
        directory = warehouse / 'default' / name
        metadata = max((directory / 'metadata').glob('v*.metadata.json'),
                       key=lambda path: int(path.name[1:].split('.')[0]))
        history = json.loads(metadata.read_text()).get('snapshots', [])
        added.update({(table, s['snapshot-id']): int(s['summary']['added-data-files']) for s in history})
        published_counts = {0} | {int(s['summary']['total-records']) for s in history}
        if any(count not in published_counts for count in observed[table]):
            raise RuntimeError(f'a reader observed rows outside a complete committed snapshot in {name}')
        latest += metadata.stat().st_size
        versions += sum(p.stat().st_size for p in metadata.parent.glob('v*.metadata.json'))
        avro += sum(p.stat().st_size for p in metadata.parent.glob('*.avro'))
        files.extend(directory.rglob('*.parquet'))
        if row_groups is not None:
            row_groups += verify_table(metadata, table, len(tables), samples, args.rows)
    if added.keys() != {samples[i][1] for i in accepted}:
        raise RuntimeError('acknowledged snapshot IDs differ from the snapshots in Iceberg')
    files_per_snapshot = Counter(added.values())
    # Under overload a client can fall behind its intended send time. Count that
    # delay as part of paced latency even when requests have to wait at the client.
    scheduled = times([samples[i][2] - schedule[i] for i in accepted]) if schedule else None
    refused = times([end - schedule[i] if schedule else latency
                     for i, (latency, snapshot, end) in enumerate(samples) if snapshot is None])
    send_lag = times([end - latency - schedule[i]
                      for i, (latency, _, end) in enumerate(samples)]) if schedule else None
    sends = [end - latency for latency, _, end in samples]
    events = [(t, 1) for t in sends] + [(end, -1) for _, _, end in samples]
    active = peak = 0
    for _, change in sorted(events):
        active += change
        peak = max(peak, active)
    file_sizes = [f.stat().st_size for f in files]
    windows = commit_windows(samples, args.rows, args.window_commits, added, schedule) if args.window_commits else None
    return dict(rows=expected, windows=windows, seconds=round(duration, 3), rows_per_s=round(expected / duration),
                accepted=len(accepted), refused=count - len(accepted), refusal_latency=refused, accepted_bytes=accepted_bytes,
                input_bytes=input_bytes, last_send_s=round(max(sends), 6),
                latest_metadata_bytes=latest,
                commits=len(added), files=len(files), row_groups=row_groups,
                files_per_snapshot=dict(sorted(files_per_snapshot.items())), reads=sum(map(len, observed)),
                metadata_json_bytes=versions, metadata_avro_bytes=avro,
                parquet_bytes=sum(file_sizes), median_file_bytes=statistics.median(file_sizes) if file_sizes else None,
                inserts=times([samples[i][0] for i in accepted]), scheduled=scheduled, send_lag=send_lag,
                peak_in_flight=peak, idle_reconnects=sum(reconnects), scans=times(scans), cpu_s=cpu,
                peak_mib=peaks, metrics=metrics)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('binary')
    ap.add_argument('--mode', choices=['local', 'cluster'], default='local')
    ap.add_argument('--workers', type=int, default=2, help='number of workers in cluster mode')
    ap.add_argument('--worker-min-bytes', type=int,
                    help='allow buffered jobs of this many fitted bytes on a worker of this shared warehouse')
    ap.add_argument('--tables', type=int, default=1, help='send requests round-robin across this many tables')
    ap.add_argument('--clients', type=int, default=16)
    ap.add_argument('--requests', type=int, help='total requests divided by client count (default 20)')
    ap.add_argument('--rows', type=int, default=128, help='per request')
    ap.add_argument('--format', choices=['ndjson', 'arrow'], default='ndjson')
    ap.add_argument('--wide', action='store_true', help='Arrow with random 96-byte strings and random keys')
    ap.add_argument('--body-bytes', type=int,
                    help='Arrow string length, using log templates or random text with --wide')
    ap.add_argument('--ipc-batch-rows', type=int, help='rows per Arrow batch, default one batch per request')
    ap.add_argument('--no-reader', action='store_true', help='isolate writes, still check the final table')
    paced = ap.add_mutually_exclusive_group()
    paced.add_argument('--rate', type=float, help='schedule independent arrivals at this many requests/s')
    paced.add_argument('--schedule', type=read_schedule, metavar='FILE',
                       help='replay a JSON array of request times in seconds from start, replacing --requests')
    ap.add_argument('--partitions', type=int, default=1)
    ap.add_argument('--fanout', action=argparse.BooleanOptionalAction,
                    help='force fanout or clustered writers (default automatic)')
    ap.add_argument('--maintained', action='store_true', help='apply file pressure without a compactor')
    ap.add_argument('--adaptive', action=argparse.BooleanOptionalAction,
                    help='override insert.adaptive (server default on). Explicit table triggers take precedence.')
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
    ap.add_argument('--producer', action='store_true',
                    help='sequence each client and replay its last success after timing')
    ap.add_argument('--count-refusals', action='store_true',
                    help='count retryable HTTP 503s without retrying and verify accepted and refused IDs with Iceberg')
    args = ap.parse_args()
    if args.count_refusals:
        args.verify_iceberg = True
    if args.schedule and args.requests is not None:
        ap.error('the schedule determines the number of requests')
    if not args.schedule and args.requests is None:
        args.requests = 20
    if not 1 <= args.tables <= (len(args.schedule) if args.schedule else args.clients * args.requests):
        ap.error('tables must be positive and no greater than the number of requests')
    if args.workers <= 0:
        ap.error('workers must be positive')
    if args.worker_min_bytes is not None and (args.mode != 'cluster' or args.worker_min_bytes < 0):
        ap.error('worker-min-bytes requires cluster mode and a nonnegative threshold')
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
    if args.body_bytes is not None and (args.format != 'arrow' or args.body_bytes < 22
                                       or args.rows * args.body_bytes >= 2**31):
        ap.error('--body-bytes requires Arrow, at least 22 bytes and less than 2 GiB per request')
    if args.ipc_batch_rows is not None and (args.ipc_batch_rows <= 0 or args.format != 'arrow'):
        ap.error('--ipc-batch-rows requires --format arrow and a positive number of rows')
    if min(args.clients, len(args.schedule) if args.schedule else args.requests, args.rows, args.partitions) <= 0 or (
            args.rate is not None and (not math.isfinite(args.rate) or args.rate <= 0)):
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
            if args.worker_min_bytes is not None:
                f.write(f'[session.lakeserve.distributed]\nbuffered_write_min_size = {args.worker_min_bytes}\n')
        env = {}
        if args.adaptive is not None:
            env['LAKESERVE_INSERT__ADAPTIVE'] = str(args.adaptive).lower()
        with servers.start(args.binary, args.mode, config, root, 'ingest', workers=args.workers, env=env) as server:
            print(json.dumps(dict(args=vars(args), **measure(server, warehouse, args))))


if __name__ == '__main__':
    main()
