"""Query suites over a local Iceberg warehouse: `tpch:<database>`, `tpcds:<database>`, `json:<file>`.

Each suite yields (name, sql) and the server configuration it needs.
"""
import json, os, pathlib, sys

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from workloads import tpcds, tpch  # noqa: E402

# The local Iceberg warehouse that holds the suites' databases, such as `tpch_sf10`.
WAREHOUSE = os.environ.get('MODES_WAREHOUSE', '')
# DataFusion's TPC-DS queries, in the fork checked out beside this repository.
TPCDS_QUERIES = pathlib.Path(os.environ.get(
    'TPCDS_QUERIES', HERE.parents[2] / 'datafusion' / 'datafusion' / 'core' / 'tests' / 'tpc-ds'))


def config_text(database=None, session=None):
    if not WAREHOUSE:
        raise SystemExit('set MODES_WAREHOUSE to the directory of the local Iceberg warehouse')
    lines = ['[catalog]',
             f'list = [{{ name = "local", type = "iceberg_local", warehouse = "file://{WAREHOUSE}" }}]',
             'default_catalog = "local"']
    if database:
        lines.append(f'default_database = ["{database}"]')
    if session:
        lines += ['', '[session]'] + [f'"{k}" = "{v}"' for k, v in session.items()]
    return '\n'.join(lines) + '\n'


def load(spec):
    """(name, queries, database) for a suite spec."""
    kind, _, arg = spec.partition(':')
    if kind == 'tpch':
        return spec, [(f'q{n}', sql) for n, sql in tpch(arg + '.{}', arg)], None
    if kind == 'tpcds':
        out = []
        for number in range(1, 100):
            for name, sql in tpcds(TPCDS_QUERIES, number):
                out.append((f'q{name}', sql.replace('{}', '').strip().rstrip(';')))
        return spec, out, arg
    if kind == 'json':
        return spec, [tuple(x) for x in json.load(open(arg))], None
    raise SystemExit(f'unknown suite {spec}')
