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
def event(bucket,key):
    s=sid()
    data=call('POOL','/v1/data',dict(session_id=s,bucket=bucket,key=key,payload='eA=='))
    check(data['event_publish_status']=='PUBLISHED',data)
    return s
def completed(s):
    rows=tasks(s)
    return rows if rows and all(r['state'] in ('SUCCEEDED','FAILED') for r in rows) else None
app=json.load(open('examples/single_test/app.json'))
path='/v1/apps'
req(path,app,401)
req(path,app,auth=True)
app['triggers'][0]['extra']='forbidden'
req(path,app,400,True)
print('PASS anonymous write denied, idempotence and forbidden field')
g=json.load(open('examples/single_test/app.json'))
g['app_name']='missing'
req(path,g,404,True)
print('PASS missing SO')
g['app_name']='badentry'
g['functions']=g['functions'][:1];g['functions'][0]['func_name']='NotAnEntry'
g['triggers'][0]['bucket']='badentry'
g['triggers'][0]['primitive']['functions']=['NotAnEntry']
subprocess.run(['bash','-ec','''curl -fsS -H @<(printf "Authorization: Bearer %s\\n" "$(cat "$NS_HOME/admin")") http://127.0.0.1:8080/v1/artifacts -F app_name=badentry -F file=@build/task_a.so -F abi_version=task-abi-v2 -F build_id=v1.4.1 -F go_version="$(go env GOVERSION)" -F os=linux -F arch=amd64 >/dev/null'''],check=True)
req(path,g,auth=True)
bad=event('badentry','input')
row=wait(lambda:completed(bad))[0]
check(row['reason']=='FUNCTION_NOT_FOUND',row)
print('PASS missing function',row['task']['task_id'])
ctl('restart','bus')
def ready():
    try:return req('/readyz')['data']
    except (ValueError,OSError):return False
wait(ready)
s=event('single_test','input')
rows=wait(lambda:completed(s))
check(len(rows)==1 and rows[0]['state']=='SUCCEEDED','resubscription')
for b,k in [('other','different'),('single_test','INPUT')]:
    n=call('NODE','/internal/v1/counts')['missed']
    s=event(b,k)
    wait(lambda:call('NODE','/internal/v1/counts')['missed']>n)
    check(not tasks(s),'unexpected match')
print('PASS resubscription and misses')
wait(lambda:all(not any(p[k][a] for k in ('pending','committed') for a in ('memory','cpu','queue')) for p in call('NODE','/v1/resources')))
print('PASS settled',json.dumps(call('NODE','/v1/resources')))
def long_tasks():
    s=sid()
    call('ENDPOINT','/v1/messages',dict(session_id=s,bucket='long',key='input',payload='AA=='))
    wait(lambda:len(tasks(s))==2 and all(r['state']=='RUNNING' for r in tasks(s)))
    return s
s=long_tasks()
ctl('stop','p1')
clients.pop('ENDPOINT').close()
rows=wait(lambda:completed(s))
check(all(x['state']=='SUCCEEDED' for x in rows),rows)
print('PASS SIGTERM drain',s)
subprocess.run(['scripts/local.sh','runtimes'],check=True)
s=long_tasks()
subprocess.run(['sudo','-n','systemctl','kill','--kill-whom=main','--signal=SIGKILL',prefix+'-p1'],check=True)
rows=wait(lambda:completed(s))
check(all(x['reason']=='OFFLINE' for x in rows),rows)
print('PASS SIGKILL offline settlement',s)
ctl('stop','minio')
req('/v1/artifacts/single_test/task_a.so',code=503)
print('PASS MinIO unavailable')
