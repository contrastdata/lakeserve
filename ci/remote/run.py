"""A/B benchmark with a separate fresh cache per run. Run from the Lakeserve repository root."""
import os,sys,hashlib,statistics,fcntl,itertools,math,subprocess,http.client,time,json,contextlib,socket
from seed import tables,root,servers,query,warehouse
# Give every server a distinct port outside the automatic client port range.
ports=iter(range(20000,32000))
def next_port():
    for port in ports:
        try:
            with socket.socket() as check: check.bind(('127.0.0.1', port))
            return port
        except OSError: continue
    raise RuntimeError('out of server ports')
servers.free_port=next_port
base_env=dict(AWS_ACCESS_KEY_ID='test',AWS_SECRET_ACCESS_KEY='test',AWS_REGION='us-east-1',AWS_DEFAULT_REGION='us-east-1',AWS_ALLOW_HTTP='true',AWS_ENDPOINT='http://127.0.0.1:19764',AWS_ENDPOINT_URL_S3='http://127.0.0.1:19764',AWS_EC2_METADATA_DISABLED='true',NO_PROXY='127.0.0.1,localhost')
@contextlib.contextmanager
def storage(delay,rate):
    if delay<0:
        yield warehouse.as_uri(); return
    with open(root/'logs'/('store-%s.log'%name),'w') as out:
        p=subprocess.Popen([sys.executable,root/'bench/store.py',str(delay),str(rate)],stdout=out,stderr=out)
        try:
            for _ in range(200):
                time.sleep(.05)
                if p.poll()!=None: raise RuntimeError('store died')
                try:
                    with socket.create_connection(('127.0.0.1',19764),timeout=.2): break
                except OSError: continue
            else: raise RuntimeError('store not ready')
            yield (root/'s3-uri').read_text()
        finally: p.terminate(); p.wait()
def sqlcase(t,kind,i):
    h=lambda v:hashlib.md5(str(v).encode()).hexdigest()
    sizes=tables[t]
    n=len(sizes)
    j=40+30*(i%28)
    if kind.startswith('tail'): j=(sizes[0]//10)*10-30-(i%30)*10
    hits=lambda d:sum(k%10<=d and v>j+d for k,v in enumerate(sizes))
    many=[2*(j+9+10*k)+1 for k in range(8)]
    if kind=='eight_hit': many[-1]=2*(j+9)
    miss=2*(j+9)+1
    if kind.startswith('hit') and len(kind)>3:
        d=int(kind[3:])//10-1
        pred,want=f'k={2*(j+d)}',hits(d)
    else:
        opts={
            'text_miss':(f"s='{h(-j)}'",0),'text_hit':(f"s='{h(j)}'",n),
            'hit':(f'k={2*(j+9)}',n),'miss':(f'k={miss}',0),
            'tail':(f'k={2*(j+9)}',n),'tail_miss':(f'k={miss}',0),
            'eight':('k IN ('+','.join(map(str,many))+')',0),
            'eight_hit':('k IN ('+','.join(map(str,many))+')',n),
            'limit':(f'k={2*(j+9)}',1),
            'both':(f"k={2*j} AND s='{h(j)}'",hits(0)),
            'both_miss':(f"k={miss} AND s='{h(-j)}'",0),
            'both_hit':(f"k={2*(j+9)} AND s='{h(j+9)}'",n),
            'low':(f'v={j%100}',sum((x+99-j%100)//100 for x in sizes)),
        }
        pred,want=opts[kind]
    sql=f"select count(*) from bloom.{t} where {pred}"
    if kind=='limit':sql=f"select count(*) from (select k from bloom.{t} where {pred} limit 1)"
    return sql,want
def run(name, jobs,mode,cache,slots,r,side,f,passes,wh,delay,rate):
    env=base_env.copy()
    if cache!='default': env.update(LAKESERVE_MEMORY__REUSE_FRACTION='0',LAKESERVE_OPTIMIZER__HISTORY_STATISTICS__ENABLED='false')
    if cache=='off': env['LAKESERVE_BLOCK_CACHE__DISK__PATH']=''
    cfg=root/'lookup.toml'
    cfg.write_text(f'''[catalog]
list = [{{name="local",type="iceberg_local",warehouse="{wh}"}}]
default_catalog = "local"
[session]
'''+('"lakeserve.reuse.enabled"="false"\n' if cache!='default' else '')+('"lakeserve.distributed.single_worker_threshold"="0"\n' if mode=='fanout' else '')+(f'"datafusion.execution.meta_fetch_concurrency"="{slots}"\n' if slots else ''))
    with servers.start(root/side,'cluster' if mode=='fanout' else mode,cfg,root/'logs',f'{name}-{mode}-{cache}-{side}',env=env,scratch=root/'tmp') as srv:
        conn=http.client.HTTPConnection('127.0.0.1',srv.http,timeout=180)
        with open(root/'trace.jsonl' if delay>=0 else '/dev/null') as trace:
            trace.seek(0,2)
            if os.getenv("PRIME"):
                for table in dict(jobs):
                    got=query(conn,f"select count(*) from bloom.{table}")
                    assert int(got['rows'][0][0])==sum(tables[table])
                opened=[x for x in map(json.loads,trace) if x[2].endswith('.parquet')]
                assert not opened,opened[:3]
            if os.getenv('PROFILE'):
                data=root/'tmp'/f'{name}-{side}.perf'
                perf=subprocess.Popen(['perf','record','-q','-F','497','-e','task-clock:u','--call-graph','dwarf,8192','-p',','.join(str(p.pid) for p in srv.procs),'-o',data])
            for i in range(passes):
                for table,kind in jobs:
                    sql,want=sqlcase(table,kind,i+r*passes if os.getenv('OFFSET') else i)
                    cpu0=srv.cpu()
                    start=time.monotonic()
                    got=query(conn,sql)
                    stop=time.monotonic()
                    cpu=sum(srv.cpu())-sum(cpu0)
                    ms=round((stop-start)*1000,3)
                    assert int(got['rows'][0][0])==want,(side,sql,want,got['rows'][:1])
                    if delay>=0 and (i==0 or cache=='off'): time.sleep(max(.03,delay*.0015))
                    ranges=[json.loads(line) for line in trace]
                    gets=[item for item in ranges if item[1]=='GET' and item[2].endswith('.parquet')]
                    rec=dict(table=table,mode=mode,cache=cache,kind=kind,slots=slots,delay=delay,rate=rate,r=r,side=side,i=i,ms=ms,cpu=round(cpu*1000,1),want=want,total=len(ranges),gets=len(gets),size=sum(x[4] for x in gets))
                    if os.getenv('TRACE'):
                        rec['ranges']=[[round(1000*(x[0]-start),2),x[2],*x[3:]] for x in gets]
                    print(json.dumps(rec),file=f,flush=True)
                    if not i: print(r,table,mode,cache,slots,kind,side,ms,len(ranges),len(gets),rec['size'],flush=True)
        if os.getenv('PROFILE'):
            perf.send_signal(2)
            perf.wait(timeout=60)
            for kind,args in [('flat',['--no-children','-g','none']),('stack',['--children','-g','none'])]:
                with open(root/'ev'/f'{name}-{side}-{kind}.txt','w') as summary:
                    subprocess.run(['perf','report','--stdio','--percent-limit','.4','--sort','symbol','-i',data]+args,stdout=summary,check=True)
        conn.close()
if __name__=='__main__':
    lock=open('/tmp/lakeserve-modes.lock','a')
    fcntl.flock(lock,fcntl.LOCK_EX)
    name=sys.argv[1]
    rounds,passes=int(sys.argv[2]),int(sys.argv[3])
    sides=os.getenv('SIDES','base,cand').split(',')
    delay,rate=int(os.getenv('DELAY','10')),int(os.getenv('RATE','100'))
    jobs=list(itertools.product(sys.argv[4].split(','),sys.argv[7].split(','))) if ':' not in sys.argv[4] else [tuple(e.split(':')) for e in sys.argv[4].split(',')]
    groups=[jobs] if os.getenv('WARM') else [[e] for e in jobs]
    with storage(delay,rate) as wh,open(root/'ev'/(name+'.jsonl'),'w') as f:
        for r in range(rounds):
            for group,mode,cache,slots in itertools.product(groups,sys.argv[5].split(','),sys.argv[6].split(','),map(int,os.getenv('SLOTS','0').split(','))):
                for side in (sides[::-1] if r%2 else sides):
                    run(name,group,mode,cache,slots,r,side,f,passes,wh,delay,rate)
