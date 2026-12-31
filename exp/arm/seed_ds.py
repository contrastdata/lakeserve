"""seed_ds.py BINARY WAREHOUSE WORK: TPC-DS SF10 from DuckDB's generator into tpcds_sf10 of the local Iceberg warehouse."""
import pathlib, sys, time
binary, w, work = sys.argv[1], pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3]); src = work / 'tpcds_sf10'
import duckdb
if not (src / 'done').exists():
    src.mkdir(parents=True, exist_ok=True); con = duckdb.connect()
    con.execute(f"SET memory_limit='8GB'; SET temp_directory='{work}/duckdb-tmp'"); con.execute('INSTALL tpcds; LOAD tpcds; CALL dsdgen(sf=10)')
    for (t,) in con.execute('SHOW TABLES').fetchall(): con.execute(f"COPY {t} TO '{src / t}.parquet' (FORMAT parquet, ROW_GROUP_SIZE 1000000)")
    con.close(); (src / 'done').touch()
sys.path.insert(0, 'bench/scoreboard'); sys.argv = ['seed.py', binary, str(w), str(work)]
import run, seed
cfg = work / 'seed-ds.toml'; cfg.write_text(run.config_text(w, None))
with run.start(binary, 'local', cfg, work / 'logs', 'seed-ds', dict(local=8192), {}, work) as srv:
    seed.PORT = srv.port; seed.query('CREATE DATABASE IF NOT EXISTS tpcds_sf10'); n = 0
    for f in sorted(src.glob('*.parquet')):
        seed.query(f'CREATE TABLE tpcds_sf10.{f.stem} USING iceberg AS SELECT * FROM parquet.`{f}`'); n += 1
        print(f.stem, seed.query(f'SELECT count(*) FROM tpcds_sf10.{f.stem}')['rows'][0][0], flush=True)
    print('TPC-DS seeded', n, 'tables', flush=True)
