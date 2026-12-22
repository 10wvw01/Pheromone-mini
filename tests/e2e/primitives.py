"""AT-09 on an isolated, serial V1.4 installation after the hot benchmark."""
import base64
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import urllib.request
import uuid

sys.path.insert(0, 'scripts')
from session import call, counters, check

node = os.environ['NODE']
token = (Path(os.environ['NS_HOME']) / 'admin').read_text().strip()
headers = {'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json'}
app = dict(app_name='isolated_probe', functions=[], triggers=[])
name='probe.so'
subprocess.run(['go','build','-buildmode=plugin','-o','build/'+name,'./tests/integration/probe'],check=True)
subprocess.run(['curl', '-fsS', '-H', '@-', node + '/v1/artifacts',
                '-F', 'app_name=isolated_probe', '-F', 'file=@build/' + name,
                '-F', 'abi_version=task-abi-v2', '-F', 'build_id=v1.4.1',
                '-F', 'go_version=' + subprocess.check_output(['go','env','GOVERSION'],text=True).strip(),
                '-F', 'os=linux', '-F', 'arch=amd64'], check=True,
               input=('Authorization: Bearer '+token+'\n').encode(), stdout=subprocess.DEVNULL)
for func,cpu in [('Validate',.2),('Fallback',.2),('Blocked',2)]:
    app['functions'].append(dict(so_name=name,func_name=func,
                                 resource=dict(cpu_cores=cpu,memory_mb=32)))
for key, func in [('ready','Validate'), ('blocked','Blocked'), ('again','Validate'), (None,'Fallback')]:
    primitive=dict(functions=[func])
    if key:
        primitive['key_name']=key
    app['triggers'].append(dict(bucket='probe_input', trigger_name=key or 'fallback',
                                primitive_type='BY_NAME' if key else 'IMMEDIATE', primitive=primitive))
for _ in range(2):
    with urllib.request.urlopen(urllib.request.Request(node+'/v1/apps', json.dumps(app).encode(),headers),timeout=10) as r:
        check(json.load(r)['data']['state']=='ACTIVE','register')
detail=call('NODE','/v1/apps/isolated_probe')
check(all(detail[k]==v for k,v in app.items()),detail)
for bucket,key,func in [('probe_input','ready','Validate'),('probe_input','Ready','Fallback'),
                        ('probe_input','other','Fallback'),('probe_input','again','Validate'),
                        ('unknown','ready',None),('probe_input','blocked','Blocked')]:
    sid=uuid.uuid4().hex
    start=counters()
    data=call('POOL','/v1/data',dict(session_id=sid,bucket=bucket,key=key,payload=base64.b64encode(b'x'*10240).decode()))
    check(data['committed'] and data['event_publish_status']=='PUBLISHED',data)
    deadline=time.monotonic()+6
    success=func is not None and key!='blocked'
    target=1+int(success)
    while True:
        rows=call('NODE','/v1/tasks?session_id='+sid) or []
        delta={k:v-start[k] for k,v in counters().items()}
        if delta['received']>=target and delta['matched']+delta['missed']>=target and len(rows)>=int(bool(func)) and all(r['state'] in ('FAILED','SUCCEEDED') for r in rows):
            break
        check(time.monotonic()<deadline,(rows,delta))
        time.sleep(.002)
    check(delta==dict(committed=target,published=target,received=target,matched=int(bool(func)),
                      missed=target-int(bool(func)),created=int(bool(func))),delta)
    check(len(rows)==int(bool(func)),rows)
    if func:
        row,=rows
        check(row['task']['func_name']==func and (row['state']=='SUCCEEDED' if success else row['reason']=='NO_RESOURCE'),row)
    print(json.dumps(dict(bucket=bucket,key=key,tasks=rows,counts=delta)))
    call('POOL','/internal/v1/sessions/'+sid,method='DELETE')
