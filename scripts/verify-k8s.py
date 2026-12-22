#!/usr/bin/env python3
"""Check the recorded single-Runtime Kubernetes experiments, including cache state."""
from collections import Counter
from pathlib import Path
import json
import sys

from analyze import read


def require(test, why):
    if not test:
        raise ValueError(why)


def rows(path):
    return list(read(path if path.exists() else path.with_suffix('.jsonl.gz')))


def unique(values, key, context):
    require(key and key not in values, f"{context}: repeated or missing {key!r}")
    values.add(key)


def check_run(base, bucket, mode, index, identities, totals):
    d = base / mode
    context = f'{bucket} {mode} {index}'
    n = 1 if mode == 'hot' else 10
    count = 1000 if mode == 'hot' else 10
    pods = (d / f'pods-{index}.txt').read_text().splitlines()
    snapshots = rows(d / f'resources-{index}.jsonl')
    sessions = rows(d / f'round-{index}.jsonl')
    require(len(pods) == len(snapshots) == n and len(sessions) == count, context)
    names = {'task_a'} if bucket == 'single_test' else {'task_b', 'task_c'}
    if mode == 'hot':
        for label, amount in [('pre', 50), ('prime', 1)]:
            warmup = rows(d / f'{label}-{index}.jsonl')
            require(len(warmup) == amount and all(x['ok'] for x in warmup), context + label)
    for pod, snap in zip(pods, snapshots):
        uid, _, container = pod.split()
        unique(identities['pods'], uid, context)
        unique(identities['containers'], container, context)
        require(len(snap) == 1, context)
        p = snap[0]
        for key in ('RuntimeID', 'ProcessID'):
            unique(identities[key], p[key], context)
        require(p['State'] == 'READY' and p['Workers'] == 2 and
                p['Limit'] == dict(CPU=1000, Memory=512*1024*1024, Queue=32), context)
    for i, session in enumerate(sessions):
        info = f'{context} sample {i}'
        require(session['ok'] and session['bucket'] == bucket, info)
        unique(identities['sessions'], session['session'], info)
        p = snapshots[0 if mode == 'hot' else i][0]
        records = session['tasks']
        tasks = [r['Task'] for r in records]
        require(len(tasks) == len(names) and {t['TaskName'] for t in tasks} == names, info)
        require(all(r['State'] == 'SUCCEEDED' and r['Accepted'] for r in records), info)
        require(len({t['DataRef'] for t in tasks}) == 1, info)
        event = tasks[0]['EventID']
        unique(identities['events'], event, info)
        for t in tasks:
            unique(identities['tasks'], t['TaskID'], info)
            require(t['SessionID'] == session['session'] and t['EventID'] == event and
                    t['EventName'] == bucket + '.input_ready' and t['Bucket'] == bucket and
                    t['Key'] == 'input' and t['DataRef'] and t['WorkerID'] in (1, 2), info)
            require(all(t['Target'][k] == p[k] for k in ('ProcessID','RuntimeID','SchedulerEpoch')), info)
            stamps = t['T'][1:]
            require(len(stamps) == 18 and min(stamps)>0 and stamps == sorted(stamps)
                    and t['T'][1:7] == tasks[0]['T'][1:7], info)
            loads = t['L'][1:]
            expected = {'cold': '1111111', 'warm': '1001111', 'hot': '1000000'}[mode]
            require(''.join(str(int(v>0)) for v in loads) == expected, info+' cache')
            ordered = [v for v in loads if v]
            require(ordered == sorted(ordered) and stamps[14] <= ordered[0] <= ordered[-1] <= stamps[15], info)
        totals[context] += 1


def main(root):
    ids = {k:set() for k in ('pods','containers','ProcessID','RuntimeID','sessions','events','tasks')}
    totals = Counter()
    for key,bucket in [('tc01','single_test'),('tc02','dual_test')]:
        folder, = root.glob(key+'-*')
        for mode in ('cold','warm','hot'):
            for i in (1,2,3):
                check_run(folder,bucket,mode,i,ids,totals)
    for state in ('on','off'):
        batch = rows(root / f'control-{state}.jsonl')
        require(len(batch)==100 and all(r['ok'] for r in batch),state)
        require(all(bool(r['tasks'][0]['Task']['T'][1]) == (state=='on') for r in batch),state)
    print(json.dumps(dict(verified={k:len(v) for k,v in ids.items()},rounds=totals),indent=2))


if __name__ == '__main__':
    main(Path(sys.argv[1]))
