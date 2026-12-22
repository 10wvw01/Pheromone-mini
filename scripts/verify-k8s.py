#!/usr/bin/env python3
"""Check the recorded single-Runtime Kubernetes experiments, including cache state."""
from collections import Counter
from pathlib import Path
import json
import sys,os,re
SAMPLES=int(os.getenv("SAMPLES","500"))
ROUNDS=int(os.getenv("ROUNDS","3"))
WARMUP=int(os.getenv("WARMUP","50"))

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
    count = SAMPLES if mode == 'hot' else 10
    pods = (d / f'pods-{index}.txt').read_text().splitlines()
    snapshots = rows(d / f'resources-{index}.jsonl')
    sessions = rows(d / f'round-{index}.jsonl')
    require(len(pods) == len(snapshots) == n and len(sessions) == count, context)
    names = {'TaskA'} if bucket == 'single_test' else {'TaskB', 'TaskC'}
    if mode == 'hot':
        for label, amount in [('pre', WARMUP), ('prime', 1)]:
            warmup = rows(d / f'{label}-{index}.jsonl')
            require(len(warmup) == amount and all(x['ok'] for x in warmup), context + label)
        end,=rows(d/f'end-{index}.jsonl')
        v,=end
        require(v['process_id']==snapshots[0][0]['process_id'] and not v['busy'] and not v['active'] and all(not any(v[k].values()) for k in ('committed','pending')),context+' settlement')
        clock=d/f'clock-{index}.txt'
        if clock.exists():
            times=re.findall(r'time:\[(\d+)\]',clock.read_text())
            require(len(times)==5 and len(set(times))==1,context+' time namespace')
    for pod, snap in zip(pods, snapshots):
        uid, _, container = pod.split()
        unique(identities['pods'], uid, context)
        unique(identities['containers'], container, context)
        require(len(snap) == 1, context)
        p = snap[0]
        for key in ('runtime_id', 'process_id'):
            unique(identities[key], p[key], context)
        require(p['state'] == 'READY' and p['workers'] == 2 and
                p['limit'] == dict(cpu=1000, memory=512*1024*1024, queue=32), context)
    for i, session in enumerate(sessions):
        info = f'{context} sample {i}'
        require(session['ok'] and session['bucket'] == bucket, info)
        unique(identities['sessions'], session['session'], info)
        m=len(names)
        require(session['counts']==dict(committed=m+1,published=m+1,received=m+1,matched=1,missed=m,created=m),info+' event accounting')
        require(session['index']==i and len(session['refs'])==m+1,info)
        p = snapshots[0 if mode == 'hot' else i][0]
        records = session['tasks']
        tasks = [r['task'] for r in records]
        require(len(tasks) == len(names) and {t['func_name'] for t in tasks} == names, info)
        require(all(r['state'] == 'SUCCEEDED' and r['accepted'] for r in records), info)
        require(len({t['event_context']['data_ref'] for t in tasks}) == 1, info)
        event = tasks[0]['event_context']['event_id']
        unique(identities['events'], event, info)
        for t in tasks:
            unique(identities['tasks'], t['task_id'], info)
            require(t['event_context']['session_id'] == session['session'] and t['event_context']['event_id'] == event and
                    t['app_name'] == bucket and t['event_context']['bucket'] == bucket and
                    t['event_context']['key'] == 'input' and t['event_context']['data_ref'] and t['worker_id'] in (1, 2), info)
            require(all(t['target'][k] == p[k] for k in ('process_id','runtime_id','scheduler_epoch')), info)
            require(t['artifact']['abi_version']=='task-abi-v2' and t['artifact']['build_id']=='v1.4.1' and t['event_context']['data_ref']==session['refs']['input'],info)
            stamps = t['t'][1:]
            require(len(stamps) == 18 and min(stamps)>0 and stamps == sorted(stamps)
                    and t['t'][1:7] == tasks[0]['t'][1:7], info)
            loads = t['l'][1:]
            expected = {'cold': '1111111', 'warm': '1001111', 'hot': '1000000'}[mode]
            require(''.join(str(int(v>0)) for v in loads) == expected, info+' cache')
            ordered = [v for v in loads if v]
            require(ordered == sorted(ordered) and stamps[14] <= ordered[0] <= ordered[-1] <= stamps[15], info)
        totals[context] += 1


def main(root):
    ids = {k:set() for k in ('pods','containers','process_id','runtime_id','sessions','events','tasks')}
    totals = Counter()
    for key,bucket in [('tc01','single_test'),('tc02','dual_test')]:
        folder, = root.glob(key+'-*')
        for mode in ('hot',):
            for i in range(1,ROUNDS+1):
                check_run(folder,bucket,mode,i,ids,totals)
    ids['input_events']=ids.pop('events')
    actual=Counter()
    for file in root.glob('tc0*/hot/round-*.jsonl*'):
        for r in read(file):
            actual.update(r['counts'])
    require(actual['received']==actual['published']==actual['committed']==len(ids['input_events'])+len(ids['tasks']),'totals')
    print(json.dumps(dict(verified={k:len(v) for k,v in ids.items()},rounds=totals,counts=actual),indent=2))


if __name__ == '__main__':
    main(Path(sys.argv[1]))
