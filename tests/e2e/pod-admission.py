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
    # Publish only after obtaining an actual readable, untriggered DataRef.
    s=uuid.uuid4().hex
    data=call('POOL','/v1/data',dict(session_id=s,bucket='long',key=key,payload=encoded))
    check(data['committed'] and data['event_publish_status']=='SKIPPED',data)
    e=dict(event_id=uuid.uuid4().hex,event_name=name+'.input_ready',
           session_id=s,bucket='long',key=key,data_ref=data['data_ref'])
    bus=urlsplit(os.environ['BUS'])
    c=http.client.HTTPConnection(bus.hostname,bus.port,timeout=3)
    c.request('POST','/v1/events/publish',json.dumps(e),{'Content-Type':'application/json'})
    r=c.getresponse()
    check(r.status==200,r.read())
    c.close()
    return e


def tasks(e):
    return call('NODE','/v1/tasks?session_id='+e['session_id']) or []


def state(e, expected):
    rows=tasks(e)
    return rows if sorted(r['State'] for r in rows)==sorted(expected) else None


def idle():
    views=[x for x in call('NODE','/v1/resources') if x['State']=='READY']
    if len(views)==1:
        v=views[0]
        if v['Busy']==0 and v['Available']['CPU']>=800 and v['Available']['Queue']==32 and all(
                not any(v[k].values()) for k in ('Committed','Pending')):
            return v


def verify(e, expected):
    rows=wait_until(lambda:state(e,expected),'terminal '+str(tasks(e)))
    refs=call('POOL','/internal/v1/sessions/'+e['session_id'])
    check(len(refs)==1+expected.count('SUCCEEDED'),refs)
    for row in rows:
        t=row['Task']
        check(all(t[x]==e[k] for x,k in [('EventID','event_id'),('EventName','event_name'),
              ('DataRef','data_ref'),('Bucket','bucket'),('Key','key'),('SessionID','session_id')]),t)
        if row['State']=='FAILED':
            check(row['Reason']=='NO_RESOURCE',row)
        else:
            ref=refs[t['TaskName'][-1]+'_output']
            want=payload+f"|{t['TaskName']}:{t['TaskID']}:200010000".encode()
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
    a=verify(single,['SUCCEEDED'])[0]['Task']
    verify(partial,['FAILED','SUCCEEDED'])
    ts=[r['Task']['T'] for r in pair]
    check(len({r['Task']['WorkerID'] for r in pair})==2,'workers')
    check(max(x[17] for x in ts)<a['T'][14]<min(x[18] for x in ts)<=a['T'][15],'queue timing')
    print(json.dumps(dict(after=wait_until(idle,'settlement'))))
