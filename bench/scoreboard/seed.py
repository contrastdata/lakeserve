"""Builds the scoreboard's tables, once per data version: the same files every night.

seed.py WRITER WAREHOUSE WORK

Generates TPC-H at scale factors 1 and 10 and TPC-DS at 10 with DuckDB's generators, downloads
ClickBench's `hits.parquet`, and has the Lakeserve binary WRITER (a release, named in
config.json) write each table into the local Iceberg warehouse at WAREHOUSE with its defaults:
databases `tpch_sf1`, `tpch_sf10`, `tpcds_sf10` and `clickbench`. Iceberg metadata names files by
their absolute paths, so the warehouse must stay at the path it was written at. Writes
`MANIFEST.json` beside the databases: the writer, each table's rows, files and bytes.

Needs the `duckdb` Python package and about 60 GB of free disk under WORK.
"""
import http.client, json, os, pathlib, subprocess, sys, tempfile, time

WRITER, WAREHOUSE, WORK = sys.argv[1], pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3])
PORT = 18180
HITS = 'https://datasets.clickhouse.com/hits_compatible/hits.parquet'
# hits.parquet keeps strings as untyped binary, times as Unix seconds and dates as days since the
# epoch: they become STRING, TIMESTAMP and DATE, as in bench/datagen/clickbench.sql.
STRINGS = set('''Title URL Referer FlashMinor2 UserAgentMinor MobilePhoneModel Params SearchPhrase
PageCharset OriginalURL HitColor BrowserLanguage BrowserCountry SocialNetwork SocialAction
SocialSourcePage ParamOrderID ParamCurrency OpenstatServiceName OpenstatCampaignID OpenstatAdID
OpenstatSourceID UTMSource UTMMedium UTMCampaign UTMContent UTMTerm FromTag'''.split())
TIMES = {'EventTime', 'ClientEventTime', 'LocalEventTime'}


def query(sql, timeout=7200):
    conn = http.client.HTTPConnection('127.0.0.1', PORT, timeout=timeout)
    conn.request('POST', '/v1/query', body=json.dumps({'sql': sql}),
                 headers={'Content-Type': 'application/json'})
    resp = conn.getresponse()
    body = json.loads(resp.read())
    conn.close()
    if resp.status != 200 or 'rows' not in body:
        raise SystemExit(f'{sql[:120]}: {body}')
    return body


def generate(kind, sf, out):
    import duckdb
    out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute(f"SET memory_limit='20GB'; SET temp_directory='{WORK / 'duckdb-tmp'}'")
    con.execute(f'INSTALL {kind}; LOAD {kind}; CALL {"dbgen" if kind == "tpch" else "dsdgen"}(sf={sf})')
    for (table,) in con.execute('SHOW TABLES').fetchall():
        con.execute(f"COPY {table} TO '{out / table}.parquet' (FORMAT parquet, ROW_GROUP_SIZE 1000000)")
    con.close()


def hits_select(columns):
    def column(c, kind):
        if c in STRINGS:
            return f'CAST({c} AS STRING) AS {c}'
        if c in TIMES:
            return f'CAST(timestamp_seconds({c}) AS TIMESTAMP) AS {c}'
        if c == 'EventDate':
            return "date_add(DATE '1970-01-01', CAST(EventDate AS INT)) AS EventDate"
        return f'CAST({c} AS INT) AS {c}' if kind == 'Int16' else c
    return ', '.join(column(c['name'], c['type']) for c in columns)


def main():
    WAREHOUSE.mkdir(parents=True, exist_ok=True)
    sources = WORK / 'sources'
    for kind, sf, database in (('tpch', 1, 'tpch_sf1'), ('tpch', 10, 'tpch_sf10'), ('tpcds', 10, 'tpcds_sf10')):
        generate(kind, sf, sources / database)
        print('generated', database, flush=True)
    hits = sources / 'hits.parquet'
    # The host of the file refuses Python's own client.
    subprocess.run(['curl', '-sSfL', '--retry', '5', '-o', str(hits), HITS], check=True)
    print('downloaded hits.parquet', hits.stat().st_size, flush=True)

    home = pathlib.Path(tempfile.mkdtemp(dir=WORK))
    config = home / 'seed.toml'
    config.write_text('[catalog]\nlist = [{ name = "local", type = "iceberg_local", warehouse = '
                      f'"file://{WAREHOUSE}" }}]\ndefault_catalog = "local"\n')
    env = dict(os.environ, HOME=str(home), TMPDIR=str(home), LAKESERVE_MEMORY__LIMIT=str(20480 << 20))
    log = open(WORK / 'seed-server.log', 'w')
    server = subprocess.Popen([WRITER, '--config', str(config), 'coordinator',
                               '--http-address', f'127.0.0.1:{PORT}', '--address', '127.0.0.1:18102',
                               '--mesh-address', '127.0.0.1:18103', '--metrics-address', '127.0.0.1:18104'],
                              env=env, stdout=log, stderr=log)
    manifest = {'writer': subprocess.run([WRITER, '--version'], capture_output=True, text=True).stdout.strip(),
                'warehouse': str(WAREHOUSE), 'tables': {}}
    try:
        for _ in range(600):
            try:
                query('SELECT 1', 5)
                break
            except (OSError, SystemExit):
                time.sleep(.1)
        jobs = []
        for database in ('tpch_sf1', 'tpch_sf10', 'tpcds_sf10'):
            for file in sorted((sources / database).glob('*.parquet')):
                jobs.append((database, file.stem, f'SELECT * FROM parquet.`{file}`'))
        columns = query(f'SELECT * FROM parquet.`{hits}` LIMIT 1')['columns']
        jobs.append(('clickbench', 'hits', f'SELECT {hits_select(columns)} FROM parquet.`{hits}`'))
        for database, table, select in jobs:
            query(f'CREATE DATABASE IF NOT EXISTS {database}')
            began = time.monotonic()
            query(f'CREATE TABLE {database}.{table} USING iceberg AS {select}')
            rows = int(query(f'SELECT count(*) FROM {database}.{table}')['rows'][0][0])
            files = list((WAREHOUSE / database / table / 'data').rglob('*.parquet'))
            manifest['tables'][f'{database}.{table}'] = dict(
                rows=rows, files=len(files), bytes=sum(f.stat().st_size for f in files),
                write_seconds=round(time.monotonic() - began, 2))
            print(database, table, manifest['tables'][f'{database}.{table}'], flush=True)
    finally:
        server.terminate()
        server.wait(60)
    (WAREHOUSE / 'MANIFEST.json').write_text(json.dumps(manifest, indent=1))


if __name__ == '__main__':
    main()
