"""Only run against a dedicated scripts/local.sh installation."""
import base64, json, os, subprocess, sys, time, urllib.request as u, uuid
from pathlib import Path
sys.path.insert(0,'scripts')
from session import call,check,clients
home=Path(os.environ['NS_HOME'])
prefix=subprocess.check_output(['scripts/local.sh','prefix'],text=True).strip()
token=(home/'admin').read_text().strip()
def req(path,body=None,code=200,auth=False,port=8080):
    headers={'Content-Type':'application/json'}
    if auth:headers['Authorization']='Bearer '+token
    try:r=u.urlopen(u.Request('http://127.0.0.1:%d%s'%(port,path),None if body is None else json.dumps(body).encode(),headers),timeout=20)
    except u.HTTPError as e:r=e
    b=r.read()
    check(r.status==code,(path,r.status,b[:200]))
    return json.loads(b)
def wait(fn):
    end=time.monotonic()+6
    while time.monotonic()<end:
        x=fn()
        if x:return x
        time.sleep(.01)
    raise RuntimeError('condition timeout')
def ctl(action,unit):
    subprocess.run(['sudo','-n','systemctl',action,prefix+'-'+unit],check=True)
def sid():return uuid.uuid4().hex
def tasks(s):return call('NODE','/v1/tasks?session_id='+s) or []
def event(name,bucket,key):
    s=sid()
    data=dict(session_id=s,bucket=bucket,key=key,payload='eA==')
    ref=call('POOL','/v1/data',data)['data_ref']
    return dict(session_id=s,event_id=sid(),event_name=name,bucket=bucket,key=key,data_ref=ref)
def publish(e):
    try:return req('/v1/events/publish',e,port=8083)
    except (ValueError,OSError):return None
def completed(s):
    rows=tasks(s)
    return rows if rows and all(r['State'] in ('SUCCEEDED','FAILED') for r in rows) else None
group=json.load(open('examples/scenarios/single_test.json'))
path='/v1/event-task-groups'
req(path,group,401)
req(path,group,auth=True)
group['event_task_mappings'][0]['bucket']='forbidden'
req(path,group,400,True)
print('PASS anonymous write denied, idempotence and forbidden field')
g=json.load(open('examples/scenarios/single_test.json'))
g['group_name']='missing'
req(path,g,404,True)
print('PASS missing SO')
g['group_name']='badentry'
g['tasks']=g['tasks'][:1];g['tasks'][0]['func_name']='NotAnEntry'
g['event_task_mappings']=[dict(event_name='badentry.start',target_tasks=['task_a'])]
subprocess.run(['bash','-ec','''curl -fsS -H @<(printf "Authorization: Bearer %s\\n" "$(cat "$NS_HOME/admin")") http://127.0.0.1:8080/v1/artifacts -F group_name=badentry -F file=@build/task_a.so -F abi_version=task-abi-v1 -F build_id=v1.3 -F go_version="$(go env GOVERSION)" -F os=linux -F arch=amd64 >/dev/null'''],check=True)
req(path,g,auth=True)
e=event('badentry.start','opaque','a');check(publish(e),'publish')
row=wait(lambda:completed(e['session_id']))[0]
check(row['Reason']=='FUNCTION_NOT_FOUND',row)
print('PASS missing function',row['Task']['TaskID'])
ctl('restart','bus')
for b,k in [('other','different'),('alt','x/y')]:
    e=event('single_test.input_ready',b,k)
    wait(lambda:publish(e))
    rows=wait(lambda:completed(e['session_id']))
    t=rows[0]['Task']
    check(len(rows)==1 and rows[0]['State']=='SUCCEEDED' and (t['Bucket'],t['Key'])==(b,k),rows)
    print('PASS resubscription and passthrough',b,k,t['TaskID'])
req('/v1/events/publish',event('unknown','opaque','k'),429,port=8083)
print('PASS no subscribers')
wait(lambda:all(not any(p[k][a] for k in ('Pending','Committed') for a in ('Memory','CPU','Queue')) for p in call('NODE','/v1/resources')))
print('PASS settled',json.dumps(call('NODE','/v1/resources')))
def long_tasks():
    s=sid()
    call('ENDPOINT','/v1/messages',dict(session_id=s,bucket='long',key='input',payload='AA=='))
    wait(lambda:len(tasks(s))==2 and all(r['State']=='RUNNING' for r in tasks(s)))
    return s
s=long_tasks()
ctl('stop','p1')
clients.pop('ENDPOINT').close()
rows=wait(lambda:completed(s))
check(all(x['State']=='SUCCEEDED' for x in rows),rows)
print('PASS SIGTERM drain',s)
subprocess.run(['scripts/local.sh','runtimes'],check=True)
s=long_tasks()
subprocess.run(['sudo','-n','systemctl','kill','--kill-whom=main','--signal=SIGKILL',prefix+'-p1'],check=True)
rows=wait(lambda:completed(s))
check(all(x['Reason']=='OFFLINE' for x in rows),rows)
print('PASS SIGKILL offline settlement',s)
ctl('stop','minio')
req('/v1/artifacts/single_test/task_a.so',code=503)
print('PASS MinIO unavailable')
