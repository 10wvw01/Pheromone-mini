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
writer.writerow('group round phase session task function process stage result cpu_available memory_bytes sampled_ns age_us D02_cache_hit'.split())
hits = Counter()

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
        hit = ''
        if group=='detail':
            events = [r['stage'] for r in trace.task[tid] if r.get('operation')==row['operation']]
            for key in ('D02.start','D02.end','D02.evaluate_end'):
                assert events.count(key)==1
            hit = events.count('D02.cache_hit')
            hits[fn,i,hit]+=1
        writer.writerow([group,folder.name,session['sample_phase'],session['session_id'],tid,fn,proc,i,row['result'],cpu,snap['memory_available'],row['value'],age/1000,hit])

def collect(folder,group):
    plane = json.loads((folder/'deployment.json').read_text())
    raw = folder/'raw-traces'
    trace = h['Trace'](raw,plane,'detail' if group=='detail' else '1')
    assert not trace.errors,trace.errors
    snapshots = {}
    if group!='old':
        for proc in ('business-1','business-2'):
            for row in h['lines'](raw/(proc+'.log.gz')):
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
            if group!='old':
                check(x,fn,stages,trace,snapshots,group,folder)
            if group=='detail' or x['sample_phase']!='measurement':
                continue
            t=ts[fn]=h['task_timestamps'](trace,x,fn,stages,prev)
            prev=t['D15.finished']
            if fn in 'BC':
                for part in (h['CROSS_GROUPS'][:-1],h['CROSS_STEPS']):
                    assert sum(t[j]-t[i] for _,i,j in part)==t['T21']-t['T05']
        if not ts:
            continue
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
    assert counts['measurement']==dict(old=100,formal=1000,detail=50)[group]

for group,path in [('detail',root/'detail'),('old',old/'latest-unblocked'),('formal',root/'formal')]:
    for folder in sorted(path.glob('round-*/run.json')):
        collect(folder.parent,group)
evidence.close()
print(hits,len(ids),len(seen))
assert len(ids)==3360*4 and len(seen)==3810
keys='mean min p50 p95 p99 max'.split()
with (root/'comparison.csv').open('w') as csvfile,(root/'scheduling-breakdown.md').open('w') as md:
    w=csv.writer(csvfile)
    w.writerow(['section','function','metric','from','to','scope','group','n','over_1ms','over_pct']+
               [k+'_us' for k in keys]+['delta_'+k+'_us' for k in keys])
    print('# 无屏障逐项对照\n\n单位 µs。每格为 P50 / P99，变化为本次减历史。括号为可关联样本数，— 表示无匹配。完整六项统计和逐轮差值见 [CSV](comparison.csv)。逐轮仅按序号并列，非配对实验。\n',file=md)
    for section,title,functions,intervals in sections:
        for fn in functions:
            print(f'\n## {fn} · {title}\n\n|步骤|区间|12 月 12 日|12 月 13 日|变化|\n|---|---|---:|---:|---:|',file=md)
            for label,i,j in intervals:
                for scope in ('all','round-01','round-02','round-03'):
                    cells=[]
                    prior={}
                    for group,n in [('old',300),('formal',3000)]:
                        xs=samples[section,fn,label,scope,group]
                        s=h['stats'](xs)
                        if not {i,j}&h['OPTIONAL']:
                            assert len(xs)==(n if scope=='all' else n//3)
                        over=sum(v>1000000 for v in xs)
                        budget=[over,100*over/len(xs)] if i=='A.T01' else ['','']
                        delta={k:s[k]-prior[k] for k in keys} if prior and s else {}
                        w.writerow([section,fn,label,i,j,scope,group,len(xs),*budget]+
                                   [round(d[k]/1000,6) if d else '' for d in (s,delta) for k in keys])
                        def pair(d):
                            return ' / '.join(f'{d[k]/1000:.3f}' for k in ('p50','p99')) if d else '—'
                        cells.append(pair(s)+(f' ({len(xs)})' if s and len(xs)!=n else ''))
                        prior=s
                    if scope=='all':
                        print('|'+ '|'.join([label,i+'→'+j,*cells,pair(delta)])+'|',file=md)

# Preserve the analyzer's original output and expose all latency summaries in µs.
for group in ('formal','detail'):
    with (root/group/'summary.csv').open() as src,(root/group/'summary-us.csv').open('w') as dst:
        w=csv.writer(dst)
        w.writerow(['round','family','function','metric','n',*[k+'_us' for k in keys]])
        for row in csv.DictReader(src):
            w.writerow([row[k] for k in ('round','family','function','metric','n')]+
                       [round(float(row[k])/1000,6) for k in keys])

with (root/'comparison.csv').open() as src,(root/'tables.md').open('w') as out:
    rows=list(csv.DictReader(src))
    for title,section,metric in [('整链','chain','端到端'),('来源资源检查 T05→T06','probe','资源检查'),
                                 ('函数 T01→T25','level','through_output'),('跨进程 T05→T21','cross_groups','跨进程调度总计')]:
        print(f'\n## {title}\n\n|组别|对象|N|Mean|Min|P50|P95|P99|Max|'+('超过 1 ms|' if section=='chain' else ''),file=out)
        print('|---|---|'+'---:|'*(8 if section=='chain' else 7),file=out)
        for row in rows:
            if row['section']!=section or row['metric']!=metric:
                continue
            if row['scope']!='all' and (section!='chain' or row['group']=='old'):
                continue
            label='12-12' if row['group']=='old' else '12-13'
            values=[f"{float(row[k+'_us']):.3f}" for k in keys]
            if section=='chain':
                values.append(f"{row['over_1ms']} ({float(row['over_pct']):.2f}%)")
            print('|'+'|'.join([label,row['scope'] if section=='chain' else row['function'],row['n'],*values])+'|',file=out)
