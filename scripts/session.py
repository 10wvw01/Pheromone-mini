import os,json,http.client,base64,time,uuid,sys,urllib.parse
clients={}
def call(service,path,data=None,raw=False,method=None):
    default=dict(NODE=8080,POOL=8082,ENDPOINT=18081)
    if service not in clients:
        url=urllib.parse.urlsplit(os.getenv(service,'http://127.0.0.1:'+str(default[service])))
        clients[service]=http.client.HTTPConnection(url.hostname,url.port,timeout=4)
    c=clients[service]
    c.request(method or ('POST' if data else 'GET'),path,json.dumps(data) if data else None,{'Content-Type':'application/json'})
    r=c.getresponse()
    b=r.read()
    if r.status!=200: raise ValueError((r.status,b[:300]))
    return b if raw else json.loads(b)['data']
def check(x,msg):
    if not x:raise ValueError(msg)
def counters():
    return {k:v for service in ('POOL','NODE') for k,v in call(service,'/internal/v1/counts').items()}
def run(bucket,record):
    before=counters()
    names={'single_test':'a','dual_test':'bc','long':'bc'}[bucket]
    session=uuid.uuid4().hex
    record.update(session=session,bucket=bucket)
    data=b'x'*10240
    call('ENDPOINT','/v1/messages',dict(session_id=session,bucket=bucket,key='input',payload=base64.b64encode(data).decode()))
    deadline=time.monotonic()+6
    while True:
        rows=call('NODE','/v1/tasks?session_id='+session) or []
        record['tasks']=rows
        if any(x['state']=='FAILED' for x in rows) and all(x['state'] in ('FAILED','SUCCEEDED') for x in rows) and len(rows)==len(names):
            raise ValueError([(x['state'],x['reason']) for x in rows])
        if len(rows)==len(names) and all(x['state']=='SUCCEEDED' for x in rows):break
        check(time.monotonic()<deadline,'timeout')
        time.sleep(.001)
    tasks=sorted([x['task'] for x in rows],key=lambda t:t['func_name'])
    refs=call('POOL','/internal/v1/sessions/'+session)
    check(len(set(t['task_id'] for t in tasks))==len(names),'duplicate')
    check(len(refs)==len(tasks)+1,'output count')
    check(call('POOL','/v1/data/'+refs['input'],raw=True)==data,'input readback')
    record['refs']=refs
    key='input'
    for n,t in zip(names,tasks):
        check(t['func_name']=='Task'+n.upper() and t['event_context']['session_id']==session and t['event_context']['bucket']==bucket and t['event_context']['key']==key and t['event_context']['data_ref']==refs[key],'context')
        if os.getenv("TRACE")!="off":check(all(t['t'][i]>0 and t['t'][i]<=t['t'][i+1] for i in range(1,18)),'clock order')
        expected=data+f"|Task{n.upper()}:{t['task_id']}:200010000".encode()
        out=n+'_output'
        check(call('POOL','/v1/data/'+refs[out],raw=True)==expected,'incorrect output')
    procs=[t['target']['process_id'] for t in tasks]
    record['processes']=procs
    if names=='bc':
        check(len(set(procs))==1 and all(tasks[0]['event_context'][k]==tasks[1]['event_context'][k] for k in ['event_id','data_ref','session_id','key','bucket']),'fanout')
        if bucket=='long':
            check(len(set(t['worker_id'] for t in tasks))==2 and min(t['t'][18] for t in tasks)>max(t['t'][17] for t in tasks),'concurrency')
    n=len(names)
    expected=dict(committed=n+1,published=n+1,received=n+1,matched=1,missed=n,created=n)
    while True:
        delta={k:v-before[k] for k,v in counters().items()}
        record['counts']=delta
        if delta==expected:break
        check(time.monotonic()<deadline and all(v<=expected[k] for k,v in delta.items()),delta)
        time.sleep(.001)
    check(len(call('NODE','/v1/tasks?session_id='+session))==n,'extra tasks')
    call('POOL','/internal/v1/sessions/'+session,method='DELETE')
    check(not call('POOL','/internal/v1/sessions/'+session),'cleanup')
    record['ok']=True
if __name__=='__main__':
    failed=0
    for i in range(int(sys.argv[2])):
        r=dict(index=i,ok=False)
        try:
            start=time.perf_counter_ns();run(sys.argv[1],r);r["client_ns"]=time.perf_counter_ns()-start
        except Exception as e:
            failed+=1;r['error']=str(e);clients.clear()
        print(json.dumps(r,separators=(',',':')),flush=True)
    sys.exit(bool(failed))
