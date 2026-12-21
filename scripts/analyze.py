#!/usr/bin/env python3
"""Compute nearest-rank empirical quantiles from original session records."""
import json,sys,statistics,math,gzip
from pathlib import Path
from collections import defaultdict,Counter

def read(path):
    with (gzip.open(path,'rt') if path.suffix=='.gz' else path.open()) as f:
        for line in f:
            yield json.loads(line)

def stats(ns):
    a=sorted(x/1e6 for x in ns)
    if not a:return {'n':0}
    return dict(n=len(a),mean=statistics.mean(a),p50=statistics.median(a),
                p95=a[math.ceil(.95*len(a))-1],p99=a[math.ceil(.99*len(a))-1],
                min=a[0],max=a[-1],under_ms=sum(x<1 for x in a)/len(a))

def analyze(folder):
    values=defaultdict(list)
    errors=Counter()
    cache=Counter()
    total=good=tasks=0
    events=set()
    paths=Counter()
    for file in sorted(folder.glob('round-*.jsonl*')):
        for r in read(file):
            total+=1
            if not r['ok']:
                errors[r['error']]+=1
                continue
            good+=1
            rows=sorted((x['Task'] for x in r['tasks']),key=lambda t:t['TaskName'])
            seq=r['processes']
            paths[''.join(str(seq.index(x)+1) for x in seq)]+=1
            tasks+=len(rows)
            for row in rows:
                events.add(row['EventID'])
                t,l=row['T'],row['L']
                mode='cold' if l[2] else ('warm' if l[5] else 'hot')
                cache[mode]+=1
                for i in range(1,18):values[f'T{i:02}-T{i+1:02}'].append(t[i+1]-t[i])
                for i in range(1,7):
                    if l[i] and l[i+1]:values[f'L{i:02}-L{i+1:02}'].append(l[i+1]-l[i])
                for name,end,start in [('schedule',14,5),('start',17,5),('task_e2e',18,1),('loader',16,15)]:
                    values[name].append(t[end]-t[start])
                values[row['TaskName']+'_schedule'].append(t[14]-t[5])
            values['session'].append(max(x['T'][18] for x in rows)-rows[0]['T'][1])
            if len(rows)==2:
                b,c=[x['T'] for x in rows]
                assert b[1:6]==c[1:6]
                for name,v in dict(first=min(b[14],c[14])-b[5],both=max(b[14],c[14])-b[5],
                    queue_gap=abs(b[14]-c[14]),start_gap=abs(b[17]-c[17]),
                    both_started=max(b[17],c[17])-b[5],overlap=max(0,min(b[18],c[18])-max(b[17],c[17]))).items():
                    values[name].append(v)
    return dict(total=total,success=good,events=len(events),tasks=tasks,errors=errors,
                cache=cache,paths=paths,metrics={k:stats(v) for k,v in values.items()})

if __name__=='__main__':
    root=Path(sys.argv[1])
    result={p.name[:4]:{m:analyze(p/m) for m in ('cold','warm','hot')} for p in sorted(root.glob('tc0*'))}
    result['control']={s:stats([r['client_ns'] for r in read(next(root.glob('control-'+s+'.jsonl*'))) if r['ok']]) for s in ['off','on']}
    print(json.dumps(result,indent=2))
