import boto3, os, pathlib, concurrent.futures as cf
from botocore.config import Config
C = pathlib.Path('.context'); os.environ.update(l.strip().split('=', 1) for l in open(C / 'minio/env'))
s = boto3.client('s3', endpoint_url=os.environ['AWS_ENDPOINT'], region_name='us-east-1', config=Config(s3={'addressing_style': 'path'}, max_pool_connections=16))
try: s.create_bucket(Bucket='bench')
except s.exceptions.BucketAlreadyOwnedByYou: pass
w = pathlib.Path('/home/runner/share/warehouse')
files = [(f, f'tpcds/{t.name}/{f.name}') for t in (w / 'tpcds_sf10').iterdir() for f in (t / 'data').glob('*.parquet')]
with cf.ThreadPoolExecutor(4) as ex: list(ex.map(lambda x: s.upload_file(str(x[0]), 'bench', x[1]), files))
got = {o['Key']: o['Size'] for p in s.get_paginator('list_objects_v2').paginate(Bucket='bench') for o in p['Contents']}
assert got == {k: f.stat().st_size for f, k in files}
print(len(got), 'objects', round(sum(got.values()) / 1e9, 2), 'GB', len({k.split('/')[1] for k in got if k.startswith('tpcds/')}), 'TPC-DS tables')
