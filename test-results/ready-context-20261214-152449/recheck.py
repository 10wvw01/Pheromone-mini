import csv, gzip, math, json
from collections import Counter
from pathlib import Path
with gzip.open('samples.csv.gz','rt') as f:
    rows=list(csv.DictReader(f))
groups='E1 E2 E3 E4 V1-A V1-D V2-A V2-D'.split()
assert Counter((r['group'],r['round'],r['phase']) for r in rows)=={(g,n,p):count for g in groups for n in '123' for p,count in [('measurement',300),('warmup',100)]}
assert len(set((r['group'],r['session_id']) for r in rows))==len(rows)
for r in rows:
    assert int(r['T03'])-int(r['T02'])==int(r['latency_ns'])>=0
    assert int(r['T01'])<=int(r['T02'])
for v in ['V1','V2']:
    def sessions(fn):
        return {(r['session_id'],r['round'],r['phase']) for r in rows if r['group']==v+'-'+fn}
    assert sessions('A')==sessions('D')
print('PASS 9600 intervals, 2400 warmup, 7200 measured, T03-T02 and session pairing')
summary=list(csv.DictReader(open('summary-us.csv')))
assert len(summary)==32
for s in summary:
    selected=[r for r in rows if r['phase']=='measurement' and r['group']==s['group'] and s['round'] in ('all',r['round'])]
    values=sorted(int(r['T03'])-int(r['T02']) for r in selected)
    n=len(values)
    assert n==int(s['N'])
    for k,x in zip(['Mean','P50','P95','P99','Max'],[sum(values)/n]+[values[(n*p-1)//100] for p in (50,95,99,100)]):
        assert math.isclose(float(s[k]),x/1000)
    if s['round']=='all' and s['group'].startswith('E'):
        print(s['group'],'median preceding gap (ns)', sorted(int(r['preceding_gap_ns']) for r in selected)[449])
print('PASS all 32 summary rows and 160 latency statistics')
for path in sorted(Path('.').rglob('*.gz')):
    with gzip.open(path) as f:
        while f.read(1048576): pass
print('PASS gzip integrity')
runs=list(Path('.').glob('*/round-*/run.json'))
assert len(runs)==9
for path in runs:
    run=json.loads(path.read_text())
    c=run['cleanup']
    assert all(c[k] for k in ('cgroup_removed','sockets_removed','shm_removed','memfd_closed'))
    assert list(c['exit_codes'].values())==[0]*4
    for count in run['counts'].values():
        assert count['functional_pass']==count['planned']==count['attempted'] and not count['failed']
    assert len(list((path.parent/'raw-traces').glob('*.gz')))==8
print('PASS 9 deployments, functional counts, 36 process exits, cleanup and 72 raw log/trace files')
