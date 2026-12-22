#!/bin/bash
# Offline validation of the required Kubernetes evidence.
set -euo pipefail
root=${1:-test-results/v1.4}
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
for file in verify-k8s.py analyze.py;do
 git show b46e805eaf9114cb09c853bd61abfcaa8cc315d6:scripts/"$file" >"$tmp/$file"
done
ROUNDS=3 WARMUP=50 SAMPLES=500 python3 "$tmp/verify-k8s.py" "$root" >"$tmp/verified.json"
diff -u "$root/verified.json" "$tmp/verified.json"
for dir in "$root"/tc0[12]-*; do ln -s "$(realpath "$dir")" "$tmp/"; done
python3 "$tmp/analyze.py" "$tmp"
for f in summary.csv summary.json latency-breakdown.csv comparison-v13.csv event-accounting.csv;do
 cmp "$root/summary/$f" "$tmp/summary/$f"
done
python3 - "$root" <<'PY'
import json,sys,re,gzip
from pathlib import Path
root=Path(sys.argv[1])
def check(ok,msg):
    if not ok:raise ValueError(msg)
def read(path):
    path=path if path.exists() else path.with_suffix('.jsonl.gz')
    with (gzip.open(path,'rt') if path.suffix=='.gz' else path.open()) as f:
        return [json.loads(line) for line in f]
v=json.loads((root/'verified.json').read_text())
check(v['verified']==dict(pods=6,containers=6,RuntimeID=6,ProcessID=6,sessions=3000,tasks=4500,input_events=3000),v)
check(v['counts']==dict(committed=7500,published=7500,received=7500,matched=3000,missed=4500,created=4500),v)
for key in ('tc01','tc02'):
    directory,=root.glob(key+'-*')
    d=directory/'hot'
    for i in (1,2,3):
        uid,_,container=(d/f'pods-{i}.txt').read_text().split()
        clock=(d/f'clock-{i}.txt').read_text()
        check(uid in clock and container.split('://')[-1] in clock and '100000 100000\n536870912' in clock,uid)
        snap=read(d/f'resources-{i}.jsonl')[0][0]
        for label in ('prime','pre'):
            for r in read(d/f'{label}-{i}.jsonl'):
                for x in r['tasks']:
                    t=x['Task']
                    check(t['Target']['ProcessID']==snap['ProcessID'] and x['State']=='SUCCEEDED',uid)
                    check([bool(n) for n in t['L'][1:]]==([True]*7 if label=='prime' else [True]+[False]*6),uid)
for f,n in [('e2e-results',3),('restart',3),('recheck',3),('local-restart',3)]:
    a=read(root/'acceptance'/(f+'.jsonl'))
    check(len(a)==n and all(r['ok'] for r in a),f)
for f in ('primitives','primitives-restart'):
    a=read(root/'acceptance'/(f+'.jsonl'))
    check([[(x['Task']['func_name'],x['State']) for x in r['tasks']] for r in a]==
          [[('Validate','SUCCEEDED')],[('Fallback','SUCCEEDED')],[('Fallback','SUCCEEDED')],[('Validate','SUCCEEDED')],[],[('Blocked','FAILED')]],f)
print('Verified 6 independent pods, 300 warmups, 3000 sessions, 7500 events, 4500 tasks and matching statistics')
PY
