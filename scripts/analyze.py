#!/usr/bin/env python3
"""Compute nearest-rank empirical quantiles from original session records."""
import csv,json,sys,statistics,math,gzip
from pathlib import Path
from collections import defaultdict,Counter

def read(path):
    with (gzip.open(path,'rt') if path.suffix=='.gz' else path.open()) as f:
        for line in f:
            yield json.loads(line)

def stats(ns):
    a=sorted(ns)
    n=len(a)
    return dict(n=n,mean=statistics.mean(a)/1e6,p50=statistics.median(a)/1e6,
                p95=a[math.ceil(.95*n)-1]/1e6,p99=a[math.ceil(.99*n)-1]/1e6,
                min=a[0]/1e6,max=a[-1]/1e6,stddev=statistics.pstdev(a)/1e6,
                under_ms=sum(x<1000000 for x in a)/n)

def analyze(files):
    counts=Counter()
    values=defaultdict(list)
    errors=Counter()
    cache=Counter()
    total=good=tasks=0
    events=set()
    paths=Counter()
    for file in files:
        for r in read(file):
            total+=1
            if not r['ok']:
                errors[r['error']]+=1
                continue
            good+=1;counts.update(r['counts'])
            rows=sorted((x['Task'] for x in r['tasks']),key=lambda t:t['func_name'])
            seq=r['processes']
            paths[''.join(str(seq.index(x)+1) for x in seq)]+=1
            tasks+=len(rows)
            for row in rows:
                events.add(row['event_context']['event_id'])
                t,l=row['T'],row['L']
                mode='cold' if l[2] else ('warm' if l[5] else 'hot')
                cache[mode]+=1
                for i in range(1 if row is rows[0] else 6,18):values[f'T{i:02}-T{i+1:02}'].append(t[i+1]-t[i])
                for i in range(1,7):
                    if l[i] and l[i+1]:values[f'L{i:02}-L{i+1:02}'].append(l[i+1]-l[i])
                for name,end,start in [('schedule',14,5),('start',17,5),('task_e2e',18,1),('loader',16,15)]:
                    values[name].append(t[end]-t[start])
                values[row['func_name']+'_schedule'].append(t[14]-t[5])
                values[row['func_name']+'_e2e'].append(t[18]-t[1])
            values['client'].append(r['client_ns'])
            values['session'].append(max(x['T'][18] for x in rows)-rows[0]['T'][1])
            if len(rows)==2:
                b,c=[x['T'] for x in rows]
                assert b[1:6]==c[1:6]
                for name,v in dict(first=min(b[14],c[14])-b[5],both=max(b[14],c[14])-b[5],
                    queue_gap=abs(b[14]-c[14]),start_gap=abs(b[17]-c[17]),
                    both_started=max(b[17],c[17])-b[5],overlap=max(0,min(b[18],c[18])-max(b[17],c[17]))).items():
                    values[name].append(v)
    return dict(total=total,success=good,counts=counts,events=counts["received"],input_events=len(events),failed=total-good,success_rate=good/total,tasks=tasks,errors=errors,
                cache=cache,paths=paths,metrics={k:stats(v) for k,v in values.items()})

if __name__=='__main__':
    root=Path(sys.argv[1])
    out=root/'summary'
    out.mkdir(exist_ok=True)
    result={}
    old=json.loads(Path('test-results/v1.3/kubernetes-single/summary.json').read_text())
    metrics=[];account=[];compare=[]
    for p in sorted(root.glob('tc0[12]-*')):
        key=p.name[:4]
        files=sorted((p/'hot').glob('round-*.jsonl*'))
        if not files:raise ValueError(p)
        result[key]=runs={f.name.split('.')[0]:analyze([f]) for f in files}
        runs['merged']=analyze(files)
        runs['prime']=analyze(sorted((p/'hot').glob('prime-*.jsonl*')))
        for label,r in runs.items():
            base=dict(scenario=key,run=label,sessions=r['total'],success=r['success'],failed=r['failed'],rate=r['success_rate'])
            account.append(dict(**base,**r['counts'],tasks=r['tasks']))
            for name,v in r['metrics'].items():
                metrics.append(dict(**base,metric=name,**v))
                ref=old[key]['hot']['metrics'].get(name)
                if ref and label=='merged':
                    for k in ('mean','p50','p95','p99'):
                        compare.append(dict(scenario=key,metric=name,stat=k,v13_ms=ref[k],v14_ms=v[k],delta_ms=v[k]-ref[k]))
    for file,data in [('summary',metrics),('latency-breakdown',[x for x in metrics if x['metric'].startswith(('T0','T1','L0'))]),('event-accounting',account),('comparison-v13',compare)]:
        with (out/(file+'.csv')).open('w',newline='') as f:
            writer=csv.DictWriter(f,fieldnames=data[0].keys(),lineterminator='\n')
            writer.writeheader();writer.writerows(data)
    (out/'summary.json').write_text(json.dumps(result,indent=2)+'\n')
