# ask.py BINARY SQLFILE: runs statements (separated by ;\n) one after the other and prints short answers
import sys,os,tempfile,json
sys.path[:0]=['./bench/arm','./bench']
import paired
with tempfile.TemporaryDirectory() as home:
    s=paired.Server('x',sys.argv[1],home,27500)
    for q in open(sys.argv[2]).read().replace('{home}',home).split(';\n'):
        if q.strip():
            try: t,a=s.ask(q); print('ok %.0f ms'%(1e3*t),q.strip()[:90].replace('\n',' '),str(a.get('rows'))[:110])
            except Exception as e: print('FAILED',q.strip()[:200],'\n   ',str(e)[:300])
    s.process.terminate(); s.process.wait(60)
