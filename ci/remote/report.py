import statistics as st,sys,json,os,pathlib,collections,math
d=pathlib.Path(os.getenv('R','.'))/'ev'
groups=collections.defaultdict(lambda:collections.defaultdict(list))
fields=os.getenv('GROUP','table mode cache slots kind delay').split()
sides=os.getenv('SIDES','base,cand').split(',')
for filename in sys.argv[1:]:
    for line in open(d/(filename+'.jsonl')):
        x=json.loads(line)
        k=tuple(str(x[p]) for p in fields)+('warm' if x['i'] else 'cold',)
        groups[k][x['side']].append(x)
stats=[]
for k,g in groups.items():
    if not all(s in g for s in sides): continue
    vs=[[st.median(x[f] for x in g[s]) for s in sides] for f in ('ms','gets','size','cpu')]
    ms,gets,size,cpu=vs
    delta=lambda v: round(100*(v[-1]/v[0]-1),1) if v[0] else 0
    print(' '.join(k),len(g[sides[0]]),'ms',*(round(v,2) for v in ms),delta(ms),'%','GET',*gets,'KiB',*(round(v/1024,1) for v in size),'cpu',*cpu)
    stats.append((k[-1],ms[-1]/ms[0],delta(gets),delta(size)))
for w in ['cold','warm']:
    rows=[x for x in stats if x[0]==w]
    if rows: print(w,len(rows),'cells',round(100*(st.geometric_mean(x[1] for x in rows)-1),2),'% time, worse',sum(x[1]>1.05 for x in rows),'better',sum(x[1]<.95 for x in rows))
