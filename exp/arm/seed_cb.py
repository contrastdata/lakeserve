import pathlib, sys, time
binary, src, w, scratch = sys.argv[1], pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3]), pathlib.Path(sys.argv[4])
sys.path.insert(0, 'bench/scoreboard')
sys.argv = ['seed.py', binary, str(w), str(scratch)]  # seed.py reads argv when imported
import run, seed
w.mkdir(parents=True, exist_ok=True); scratch.mkdir(parents=True, exist_ok=True)
config = scratch / 'seed.toml'; config.write_text(run.config_text(w, None))
with run.start(binary, 'local', config, scratch / 'logs', 'seed', dict(local=10240), {}, scratch) as srv:
    seed.PORT = srv.port
    seed.query('CREATE DATABASE IF NOT EXISTS clickbench')
    cols = seed.query(f'SELECT * FROM parquet.`{src}/hits_0.parquet` LIMIT 1')['columns']
    t0 = time.monotonic()
    seed.query(f'CREATE TABLE clickbench.hits USING iceberg AS SELECT {seed.hits_select(cols)} FROM parquet.`{src}`')
    print('hits write s', round(time.monotonic() - t0, 1))
    print("rows", seed.query('SELECT count(*) FROM clickbench.hits')['rows'][0][0], flush=True)
    print('seeded', flush=True)
