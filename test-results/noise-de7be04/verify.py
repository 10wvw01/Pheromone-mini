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
historical=root.parent/'chain-real-linux-20261213/formal'
reference=json.loads((historical/'environment.json').read_text())
chains=[]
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
    env=json.loads((folder.parent/'environment.json').read_text())
    for k in 'shm_pool payload_bytes data_backend requested_cpu_max requested_memory_max pool_capacities queue_backend unblocked direct_readable lock_wait capacity'.split():
        assert env[k]==reference[k],k
    assert (folder/'configs/app.json').read_bytes()==(historical/'round-01/configs/app.json').read_bytes()
    assert env['mode']==('main' if group>='G3' else '1')
    assert env['batch_trace'] and env['defer_worker_logs'] and env.get('defer_diagnostics',False)==(group>='G2')
    plane = json.loads((folder/'deployment.json').read_text())
    raw = folder/'raw-traces'
    trace = h['Trace'](raw,plane,'main' if group >= 'G3' else '1')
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
        assert len(x['settled_queues'])==3
        assert all(q['ready_count']==0 and q['available_slots']==q['capacity'] for q in x['settled_queues'])
        assert all(x['tasks'][f]['output_ack']['final_state']=='ACKED' for f in 'BC')
        assert x['gates']['placeholder']['result']=='Accepted'
        if group>='G2':
            flush=x['diagnostic_flush']
            assert len(flush)==len(x['diagnostic_start'])==4
            for p,row in flush.items():
                assert row['generation']==x['diagnostic_start'][p]['generation']==sum(counts.values())
                assert row['dropped']==row['write_failures']==0
                if p.startswith('business'):
                    assert row['count']>0
        ts, prev = {},None
        for fn in 'ABCD':
            stages=trace.main_stages(x['tasks'][fn],fn)
            check(x,fn,stages,trace,snapshots,group,folder)
            task=x["tasks"][fn]
            entries=logs.pop(task["task_id"])
            assert [r["msg"].split()[-1] for p,r in entries]==["started","calculated","finished"]
            for p,r in entries:
                assert p==task["execution"] and r["session_id"]==x["session_id"] and r["func_name"]==fn
                assert r.get("deferred",False) is True
                assert r.get("output",task["output"])==task["output"]
            t=ts[fn]={f"T{i:02}":row["timestamp_ns"] for i,row in stages.items()}
            if group<'G3':
                t.update(h['task_timestamps'](trace,x,fn,stages,prev))
                prev=t['D15.finished']
            if group!='G0':
                assert entries[1][1]['monotonic_raw_ns']==t['T24']
            if fn!='A':
                assert t['T02']==ts[chr(ord(fn)-1)]['T25']
            if fn in 'BC':
                for part in (h['CROSS_GROUPS'][:-1],h['CROSS_STEPS']):
                    assert sum(t[j]-t[i] for _,i,j in part)==t['T21']-t['T05']
        if x['sample_phase']!='measurement':
            continue
        parts={}
        for f,t in ts.items():
            stages=list(a['CROSS' if f in 'BC' else 'LOCAL'])
            if f!='A':
                stages=stages[1:]
            for i,j in zip(stages,stages[1:]):
                parts[f+'.T%02d-T%02d'%(i,j)]=t[f'T{j:02}']-t[f'T{i:02}']
        total=ts['D']['T25']-ts['A']['T01']
        assert min(parts.values())>=0 and sum(parts.values())==total
        peak=max(parts,key=parts.get)
        chains.append([group,folder.name,x['session_id'],total/1000,peak,parts[peak]/1000,*[v/1000 for v in parts.values()]])
        global columns
        columns=list(parts)
        for scope in ("all",folder.name):
            passed[group,scope].append(tuple(ts[f]["T21"]-ts[f]["T05"]<1000000 for f in "BC"))
        ts['链']={'A.T01':ts['A']['T01'],'D.T25':ts['D']['T25'],'READY':0,
                  'receive':sum(ts[f][j]-ts[f][i] for f in 'BC' for i,j in [('T10','T11'),('T18','T19')])}
        for section,_,functions,intervals in sections:
            for fn in functions:
                t=ts[fn]
                for label,i,j in intervals:
                    if (i not in t or j not in t) and (group>='G3' or {i,j}&h['OPTIONAL']):
                        continue
                    duration=t[j]-t[i]
                    assert duration>=0
                    for scope in ('all',folder.name):
                        samples[section,fn,label,scope,group].append(duration)
    print(group,folder.name,counts,flush=True)
    assert not logs and counts==dict(warmup=100,measurement=300)

passed=defaultdict(list)
groups=['G0','G1','G2','G3','G4']
for g in groups:
    for n in range(1,4):
        collect(root/g/f'round-{n:02}',g)
evidence.close()
with gzip.open(root/'chains-us.csv.gz','wt',newline='') as out:
    w=csv.writer(out)
    w.writerow(['group','round','session','total','largest_stage','largest_us',*columns])
    w.writerows(chains)
assert len(chains)==4500
assert (len(ids),len(seen))==(24000,6000)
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
    w.writerow(['group','round','N','B','C','both','B%','C%','both%','pooled%','chain','chain%'])
    for k,v in sorted(passed.items()):
        b,c=map(sum,zip(*v))
        both=sum(map(all,v))
        g,scope=k
        chain=sum(x<1000000 for x in samples['chain','链','端到端',scope,g])
        w.writerow([*k,len(v),b,c,both,*[f'{100*x/len(v):.2f}' for x in (b,c,both,(b+c)/2)],chain,f'{100*chain/len(v):.2f}'])
with (root/'gap-us.csv').open('w') as out:
    w=csv.writer(out)
    w.writerow(['section','metric','group','pair','stat','left','right','abs_us','abs_pct_of_right'])
    for section,_,functions,intervals in sections:
        for metric,i,j in intervals:
            for pair in ['AD','BC']:
                if not set(pair)<=set(functions):
                    continue
                for g in groups:
                    vs=[samples.get((section,f,metric,'all',g)) for f in pair]
                    if not all(vs):
                        w.writerow([section,metric,g,pair,*['N/A']*5])
                        continue
                    for stat,(l,r) in zip(headers[1:],zip(*map(summary,vs))):
                        w.writerow([section,metric,g,pair,stat,*[f'{v/1000:.3f}' for v in (l,r,abs(l-r))],f'{100*abs(l-r)/r:.2f}' if r else 'N/A'])
bench=defaultdict(list)
for variant in ('base','new','libc'):
    for line in (root/(variant+'.bench')).read_text().splitlines():
        if line.startswith('Benchmark'):
            name,iterations,value,unit,*_=line.split()
            assert unit=='ns/op'
            if variant=='base' and '/main/' in name:
                continue
            bench[variant,name].append(float(value)/1000)
assert len(bench)==18
with (root/'bench-us.csv').open('w') as out:
    w=csv.writer(out)
    w.writerow(['build','benchmark',*headers])
    for k,v in bench.items():
        assert len(v)==30
        w.writerow([*k,len(v),*[f'{x:.6f}' for x in summary(v)]])
