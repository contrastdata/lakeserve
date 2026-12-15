from pathlib import Path
import os, duckdb
d=Path(os.environ['R'])/'warehouse/bloom'
q=duckdb.connect(config={'threads':1})
print("table n mixed small_only large_only max_large max_small cached_small_first_slice cached_small_last_8k")
for directory in sorted(d.iterdir()):
 t=directory.name
 sizes={str(f):f.stat().st_size for f in directory.rglob('*.parquet')}
 rows=q.sql(f"""select file_name,count(*)filter(bloom_filter_length>65536),count(*)filter(bloom_filter_length<=65536), min(bloom_filter_offset)filter(bloom_filter_length<=65536) from parquet_metadata('{directory}/data/**/*.parquet') where path_in_schema='k' group by 1""").fetchall()
 def held(k): return sum(1 for f,n,z,o in rows if z and o >= (sizes[f]-k)//65536*65536)
 print(t,len(rows),sum(1 for f,n,z,o in rows if n and z),sum(1 for f,n,z,o in rows if z and not n),sum(1 for f,n,z,o in rows if n and not z),max(n for f,n,z,o in rows),max(z for f,n,z,o in rows),held(1),held(8192))
