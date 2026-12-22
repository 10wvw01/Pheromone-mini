"""TC01/TC02 admission checks on a dedicated single-runtime deployment."""
import base64
import http.client
import json
import os
import sys
import time
import uuid
from urllib.parse import urlsplit

sys.path.insert(0,'scripts')
from session import call, check

payload=b'x'*10240
encoded=base64.b64encode(payload).decode()


def wait_until(query, desc):
    end=time.monotonic()+6
    while time.monotonic()<end:
        result=query()
        if result:
            return result
        time.sleep(.003)
    raise TimeoutError(desc)


def emit(name, key):
    s=uuid.uuid4().hex
    data=call('POOL','/v1/data',dict(session_id=s,bucket='long',key=key,payload=encoded))
    check(data['committed'] and data['event_publish_status']=='PUBLISHED',data)
    return dict(session_id=s,bucket='long',key=key,data_ref=data['data_ref'])

def tasks(e):
    return call('NODE','/v1/tasks?session_id='+e['session_id']) or []


def state(e, expected):
    rows=tasks(e)
    return rows if sorted(r['state'] for r in rows)==sorted(expected) else None


def idle():
    views=[x for x in call('NODE','/v1/resources') if x['state']=='READY']
    if len(views)==1:
        v=views[0]
        if v['busy']==0 and v['available']['cpu']>=800 and v['available']['queue']==32 and all(
                not any(v[k].values()) for k in ('committed','pending')):
            return v


def verify(e, expected):
    rows=wait_until(lambda:state(e,expected),'terminal '+str(tasks(e)))
    check(len({x['task']['event_context']['event_id'] for x in rows})==1,'event')
    refs=call('POOL','/internal/v1/sessions/'+e['session_id'])
    check(len(refs)==1+expected.count('SUCCEEDED'),refs)
    for row in rows:
        t=row['task']
        check(all(t['event_context'][x]==e[k] for x,k in [
              ('data_ref','data_ref'),('bucket','bucket'),('key','key'),('session_id','session_id')]),t)
        if row['state']=='FAILED':
            check(row['reason']=='NO_RESOURCE',row)
        else:
            ref=refs[t['func_name'][-1].lower()+'_output']
            want=payload+f"|{t['func_name']}:{t['task_id']}:200010000".encode()
            check(call('POOL','/v1/data/'+ref,raw=True)==want,'payload')
    print(json.dumps(dict(event=e,verified=rows)))
    return rows


if __name__=='__main__':
    print(json.dumps(dict(before=wait_until(idle,'resources'))))
    first=emit('dual_test','different-input')
    wait_until(lambda:state(first,['RUNNING','RUNNING']),'both workers busy')
    single=emit('single_test','changed-key')
    wait_until(lambda:state(single,['QUEUED']),'admission while busy')
    partial=emit('dual_test','partial')
    split=wait_until(lambda:state(partial,['QUEUED','FAILED']),'independent admission')
    print(json.dumps(dict(split=split)))
    pair=verify(first,['SUCCEEDED','SUCCEEDED'])
    a=verify(single,['SUCCEEDED'])[0]['task']
    verify(partial,['FAILED','SUCCEEDED'])
    ts=[r['task']['t'] for r in pair]
    check(len({r['task']['worker_id'] for r in pair})==2,'workers')
    check(max(x[17] for x in ts)<a['t'][14]<min(x[18] for x in ts)<=a['t'][15],'queue timing')
    print(json.dumps(dict(after=wait_until(idle,'settlement'))))
