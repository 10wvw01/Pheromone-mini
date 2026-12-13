"""Run with python3 -B after v07-latency-analyze.py. No timing exclusions."""
import csv, gzip, json, runpy
from collections import defaultdict, Counter
from pathlib import Path

root = Path(__file__).resolve().parent
old = root.parent / 'chain-e2e-linux-20261212'
h = runpy.run_path(str(old / 'scheduling-report.py'))
a = h['ANALYZER']
sections = [('chain','整链','链',[('端到端','A.T01','D.T25'),('四段 READY 到领取合计','READY','receive')]),
            ('level','函数分段','ABCD',[(label,f'T{i:02}',f'T{j:02}') for label,(i,j) in a['LEVEL'].items()]),
            ('probe','来源资源检查','ABCD',[('资源检查','T05','T06')]), *h['SECTIONS']]
samples = defaultdict(list)
seen, ids = set(), set()
evidence = gzip.open(root/'admission.csv.gz','wt',newline='')
writer = csv.writer(evidence)
writer.writerow('group round phase session task function process stage result cpu_available memory_bytes sampled_ns age_us'.split())


def check(session, fn, stages, trace, snapshots, group, folder):
    task = session['tasks'][fn]
    tid = task['task_id']
    assert tid not in ids and task['execution_count']==1
    ids.add(tid)
    assert task['execution']=='business-'+('2' if fn=='B' else '1')
    assert task['output']==10+200010000*('ABCD'.index(fn)+1)
    for i in ([6,20] if fn in 'BC' else [6]):
        row = stages[i]
        proc = row['process_role']
        assert proc=='business-'+('2' if (fn,i) in [('B',20),('C',6)] else '1')
        snap = snapshots[proc,row['value']]
        cpu = snap['cpu_available']
        assert cpu==row.get('number',0) and snap['memory_available']>=8388608
        assert snap['cpu_limit']==(.4 if proc=='business-1' else .8)
        fail = fn=='B' and i==6
        assert (cpu < (.6 if fn=='B' else .2))==fail
        assert row['result']==('insufficient' if fail else 'passed')
        age = row['timestamp_ns']-row['value']
        assert age>=0
        writer.writerow([group,folder.name,session['sample_phase'],session['session_id'],tid,fn,proc,i,row['result'],cpu,snap['memory_available'],row['value'],age/1000])

def collect(folder,group):
    plane = json.loads((folder/'deployment.json').read_text())
    raw = folder/'raw-traces'
    trace = h['Trace'](raw,plane,'1')
    assert not trace.errors,trace.errors
    snapshots = {}
    logs = defaultdict(list)
    for proc in ('business-1','business-2'):
        for row in h['lines'](raw/(proc+'.log.gz')):
            if row["msg"] in ("Chain Worker started","Chain Worker calculated","Chain Worker finished"):
                logs[row["task_id"]].append((proc,row))
            if row['msg']=='Chain cached snapshot':
                snapshots[proc,row['sampled_at_monotonic_raw_ns']]=row
    cleanup=json.loads((folder/'run.json').read_text())['cleanup']
    assert all(cleanup[k] for k in ('cgroup_removed','sockets_removed','shm_removed','memfd_closed'))
    assert not any(cleanup['exit_codes'].values()) and cleanup['load_starts']==0
    counts = Counter()
    for x in h['lines'](folder/'sessions.ndjson.gz'):
        counts[x['sample_phase']]+=1
        assert x['status']=='PASS' and x['session_id'] not in seen
        seen.add(x['session_id'])
        assert x['final_result']==800040010 and x['data_reclaim']['free_slots']==32
        ts, prev = {},None
        for fn in 'ABCD':
            stages=trace.main_stages(x['tasks'][fn],fn)
            check(x,fn,stages,trace,snapshots,group,folder)
            task=x["tasks"][fn]
            entries=logs.pop(task["task_id"])
            assert [r["msg"].split()[-1] for p,r in entries]==["started","calculated","finished"]
            for p,r in entries:
                assert p==task["execution"] and r["session_id"]==x["session_id"] and r["func_name"]==fn
                assert r.get("deferred",False)==(group in ("G2","G4"))
                assert r.get("output",task["output"])==task["output"]
            if x['sample_phase']!='measurement':
                continue
            t=ts[fn]=h['task_timestamps'](trace,x,fn,stages,prev)
            prev=t['D15.finished']
            if fn in 'BC':
                for part in (h['CROSS_GROUPS'][:-1],h['CROSS_STEPS']):
                    assert sum(t[j]-t[i] for _,i,j in part)==t['T21']-t['T05']
        if not ts:
            continue
        for scope in ("all",folder.name):
            passed[group,scope].append(tuple(ts[f]["T21"]-ts[f]["T05"]<1000000 for f in "BC"))
        ts['链']={'A.T01':ts['A']['T01'],'D.T25':ts['D']['T25'],'READY':0,
                  'receive':sum(ts[f][j]-ts[f][i] for f in 'BC' for i,j in [('T10','T11'),('T18','T19')])}
        for section,_,functions,intervals in sections:
            for fn in functions:
                t=ts[fn]
                for label,i,j in intervals:
                    if (i not in t or j not in t) and {i,j}&h['OPTIONAL']:
                        continue
                    duration=t[j]-t[i]
                    assert duration>=0
                    for scope in ('all',folder.name):
                        samples[section,fn,label,scope,group].append(duration)
    print(group,folder.name,counts,flush=True)
    assert not logs and counts==dict(warmup=100,measurement=300)

passed=defaultdict(list)
groups=['G1','G2','G3','G4']
for g in groups:
    for n in range(1,4):
        collect(root/g/f'round-{n:02}',g)
evidence.close()
assert (len(ids),len(seen))==(19200,4800)
print(len(ids),'unique tasks,',len(seen),'sessions,',3*len(ids),'worker events')

import math,statistics
def summary(v):
    s=sorted(v)
    return [statistics.mean(v),s[0],*[s[math.ceil(len(v)*q/100)-1] for q in (50,95,99)],s[-1]]
headers='N Mean Min P50 P95 P99 Max'.split()
with (root/'latency-us.csv').open('w') as out:
    w=csv.writer(out)
    w.writerow(['section','function','metric','round','group',*headers])
    for k,v in sorted(samples.items()):
        w.writerow([*k,len(v),*[f'{x/1000:.3f}' for x in summary(v)]])
with (root/'pass.csv').open('w') as out:
    w=csv.writer(out)
    w.writerow(['group','round','N','B','C','both','B%','C%','both%','pooled%'])
    for k,v in sorted(passed.items()):
        b,c=map(sum,zip(*v))
        both=sum(map(all,v))
        w.writerow([*k,len(v),b,c,both,*[f'{100*x/len(v):.2f}' for x in (b,c,both,(b+c)/2)]])
with (root/'gap-us.csv').open('w') as out:
    w=csv.writer(out)
    w.writerow(['metric','group','stat','A','B','C','D','A-B','A-C','A-D','A-avg(BCD)'])
    for metric in list(a['LEVEL'])+['资源检查']+[x[0] for x in h['POOL']]:
        section='level' if metric in a['LEVEL'] else 'probe' if metric=='资源检查' else None
        for g in groups:
            vs=[samples[section or ('local_steps' if f in 'AD' else 'forwarded_local'),f,metric,'all',g] for f in 'ABCD']
            if all(vs):
                for stat,values in zip(headers[1:],zip(*map(summary,vs))):
                    x,*others=values
                    w.writerow([metric,g,stat,*[f'{y/1000:.3f}' for y in (*values,*(x-z for z in others),x-statistics.mean(others))]])
bench=defaultdict(list)
for line in ((root/'bench.log').read_text()+(root/'mark.log').read_text()).splitlines():
    if line.startswith('Benchmark'):
        name,iterations,value,unit,*_=line.split()
        assert unit=='ns/op'
        bench[name].append(float(value)/1000)
with (root/'bench-us.csv').open('w') as out:
    w=csv.writer(out)
    w.writerow(['benchmark',*headers])
    for name,v in bench.items():
        assert len(v)==30
        w.writerow([name,len(v),*[f'{x:.6f}' for x in summary(v)]])
