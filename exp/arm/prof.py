"""prof.py BINARY MIB QUERIES [explain|run] : a coordinator and two pinned workers of MIB over bare Parquet files of TPC-DS SF10"""
import sys, os, json, pathlib, http.client, uuid, time
os.umask(0o022); H=pathlib.Path.home(); R=pathlib.Path.cwd(); W=H/'prof'; [(W/d).mkdir(parents=True,exist_ok=True) for d in ('tmp','out/logs')]; sys.path.insert(0,str(R/'bench/scoreboard'))
import run
binary, mib, names, what = sys.argv[1], int(sys.argv[2]), sys.argv[3].split(','), sys.argv[4]; TAG=pathlib.Path(binary).name.split('-',1)[-1]
D=H/'share/warehouse/tpcds_sf10'; S=str(uuid.uuid4())
qs=dict(run.queries_of('tpcds',R/'bench',os.environ['TPCDS_QUERIES'])[0])
cfg=W/'tmp/prof.toml'; cfg.write_text('[catalog]\nlist = [{ name = "mem", type = "memory", initial_database = ["t"] }]\ndefault_catalog = "mem"\ndefault_database = ["t"]\n')
def ask(p,sql):
    c=http.client.HTTPConnection('127.0.0.1',p,timeout=600); c.request('POST','/v1/query',body=json.dumps(dict(sql=sql,session=S)),headers={'Content-Type':'application/json'})
    r=json.loads(c.getresponse().read()); c.close(); return r
env=dict(run.REUSE_OFF, **{k:v for k,v in os.environ.items() if k.startswith('LAKESERVE_') or k=='RUST_LOG'})
with run.start(binary,'cluster',cfg,W/'out/logs',f'prof-{TAG}-{mib}',dict(coordinator=3072,worker=mib),env,W/'tmp') as s:
    for t in sorted(p for p in D.iterdir() if (p/'data').is_dir()):
        r=ask(s.port,f"CREATE TABLE t.{t.name} USING parquet LOCATION '{t}/data/'"); assert 'rows' in r, r
    for q in names:
        perf=None
        for i in range(8 if os.environ.get('PERF') else 4):
            if i==1 and os.environ.get('PERF'):
                import subprocess, signal
                data=W/f'{TAG}-{q}-{mib}.perf'; perf=subprocess.Popen(['perf','record','-q','-F','799','-g','--call-graph','fp','-o',str(data)]+[x for p in s.procs[1:] for x in ('-p',str(p.pid))]); time.sleep(1)
            w0=[int(next(l for l in open(f'/proc/{p.pid}/io') if l.startswith('write_bytes')).split()[1]) for p in s.procs]; t0=time.time(); r=ask(s.port,qs[q]); dt=time.time()-t0
            w=[int(next(l for l in open(f'/proc/{p.pid}/io') if l.startswith('write_bytes')).split()[1])-a for p,a in zip(s.procs,w0)]
            print(TAG,q,i,f'{dt:.2f}s','wrote MB',[x>>20 for x in w],r.get('error','')[:200],len(r.get('rows',[])),flush=True)
        if perf:
            perf.send_signal(signal.SIGINT); perf.wait()
            for n,o in (('self',['--no-children','-g','none']),('children',['--children','-g','none']),('callers',['--no-children','-g','caller,0.5,callee,function,percent','--percent-limit','1.5'])):
                t=subprocess.run(['perf','report','--stdio','-i',str(data),'--sort','symbol',*o],capture_output=True,text=True); (W/f'out/perf-{TAG}-{q}-{mib}-{n}.txt').write_text((t.stdout or t.stderr)[:600000])
            data.unlink()
        for kind in ('EXPLAIN','EXPLAIN ANALYZE'):
            r=ask(s.port,f'{kind} {qs[q]}'); (W/f'out/{TAG}-{q}-{mib}-{kind.split()[-1].lower()}.txt').write_text('\n'.join(str(x) for row in r.get('rows',[[r]]) for x in (row if isinstance(row,list) else row.values())))
    print('peak',s.peak_mib())
