# cover.py BINARY OUT.json HITS_DIR TPCH_DIR: the 4 KiB pages of code that run by SELECT 1, by the training queries, by ClickBench
import json,os,sys,time,pathlib,tempfile
here=pathlib.Path(__file__).resolve().parent; sys.path[:0]=[str(here),str(here.parent)]
import paired,workloads; from generic import GENERIC
binary,out,hits,tpch=sys.argv[1:5]; hits=pathlib.Path(hits).resolve(); tpch=pathlib.Path(tpch).resolve()
qs=[q.strip().rstrip(';') for q in workloads.clickbench() if q.strip()]
for f in ("extract(minute FROM {})","DATE_TRUNC('minute', {})"): qs=[q.replace(f.format('EventTime'),f.format('CAST(EventTime AS TIMESTAMP)')) for q in qs]
pre=open(here/'hits_columns.txt').read().format(data=hits)
train=[workloads.qualify(q,"parquet.`"+str(tpch)+"/{}.parquet`") for q in GENERIC+[(workloads.BENCH/'tpch'/'queries'/f'q{i}.sql').read_text() for i in range(1,23)]]
res={}
def go(name,todo):
    with tempfile.TemporaryDirectory() as home:
        os.environ['CODEPAGES']=f'{home}/pages'; os.environ['LD_PRELOAD']=os.path.abspath('codepages.so')
        s=paired.Server(name,binary,home,27200); bad=0
        del os.environ['LD_PRELOAD'],os.environ['CODEPAGES']
        def rec(k):
            b=open(f'{home}/pages','rb').read(); res[k]=[i for i,v in enumerate(b) if v]; print(f'{k:22} {len(res[k])*4096/1e6:6.1f} MB of {len(b)*4096/1e6:.0f}',flush=True)
        rec(name+' select1')
        for q in todo:
            try: s.ask(q.strip().rstrip(';'))
            except RuntimeError as e: bad+=1; print('failed',q[:60].replace('\n',' '),str(e)[:120])
        rec(name+' all'); s.process.terminate(); s.process.wait(60)
go('train',train); go('clickbench',[pre+q for q in qs])
t=set(res['train all']); c=set(res['clickbench all']); s=set(res['clickbench select1'])
print('ClickBench pages the training missed: %.1f MB; union %.1f MB; select1 missed %.1f'%(len(c-t)*4096/1e6,len(c|t)*4096/1e6,len(s-t)*4096/1e6))
json.dump(res,open(out,'w'))
