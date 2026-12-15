"""Generate Iceberg data for remote lookup trials. Run from the Lakeserve root."""
import os, sys, json, http.client, pathlib, subprocess
root=pathlib.Path(os.environ['R'])
warehouse=root/'warehouse'
warehouse.mkdir(exist_ok=True)
os.environ['MODES_WAREHOUSE']=str(warehouse)
sys.path.insert(0,'bench/modes')
import servers, suites
tables={
    'dense':[49152]*128, 'sparse':[49152,1024,1024]*60,
    'partial':[150000]*24, 'tails':[150000]*96, 'shorts':[1024]*80,
    'singlekey':[196608]*24, 'uneven':([196608]*5+[49152]*5)*16,
    'off':[49152]*16, 'widekey':[786432]*12, 'mini':[49152]*24,
    'medium':[16384]*24,'mostly':[49152]*48+[1024]*48,
    'adjacent':[98304]*24, 'wrinkles':[49152,1024,1024]*32,
    'tiny':[1024]*24,'longtails':[108000]*24, 'big':[393216]*24,
}
def query(conn, sql):
    conn.request('POST','/v1/query',body=json.dumps({'sql':sql}),headers={'Content-Type':'application/json'})
    resp=conn.getresponse()
    payload=resp.read()
    if resp.status!=200: raise RuntimeError((resp.status,sql,payload[:900]))
    return json.loads(payload)
def main():
    cfg=root/'seed.toml'
    cfg.write_text(suites.config_text())
    with servers.start(root/'base','local',cfg,root/'logs','seed',scratch=root/'tmp') as server:
        conn=http.client.HTTPConnection('127.0.0.1',server.http,timeout=120)
        query(conn,'CREATE DATABASE IF NOT EXISTS bloom')
        for t in (sys.argv[1:] or tables):
            if (warehouse/'bloom'/t).is_dir():
                print('already seeded',t); continue
            keyonly=t in ('singlekey','adjacent','big','widekey')
            bloom='false' if t=='off' or keyonly else 'true'
            extra=", 'write.parquet.bloom-filter-enabled.column.k'='true'" if keyonly else ''
            size=60000000 if t in ('widekey','big') else 6000000
            query(conn,f"""CREATE TABLE bloom.{t} (k BIGINT,s STRING,v BIGINT) USING ICEBERG TBLPROPERTIES
                ('write.parquet.row-group-size-bytes'='{size}','write.parquet.bloom-filter-enabled.default'='{bloom}'{extra})""")
            for i,n in enumerate(tables[t]):
                query(conn,f"""INSERT INTO bloom.{t} SELECT id*2 + CASE WHEN id%10 < {i%10} THEN 1 ELSE 0 END,
                         md5(cast(id AS string)), id % 100 FROM range(0,{n},1,1)""")
            count=int(query(conn,f'select count(*) from bloom.{t}')['rows'][0][0])
            files=list((warehouse/'bloom'/t/'data').rglob('*.parquet'))
            assert count==sum(tables[t]) and len(files)==len(tables[t]),(t,count,len(files))
            print(t,len(files),count,flush=True)
        conn.close()
    import duckdb
    for path in sorted((warehouse/'bloom').iterdir()):
        t=path.name
        if t not in tables: continue
        f=next((path/'data').rglob('*.parquet'))
        print(t,f.stat().st_size,duckdb.sql(f"select row_group_num_rows,path_in_schema,bloom_filter_offset,bloom_filter_length from parquet_metadata('{f}') where bloom_filter_offset is not null order by 3 limit 16").fetchall(),flush=True)
if __name__=='__main__': main()
