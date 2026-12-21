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
def run(bucket,record):
    names={'single_test':'a','dual_test':'bc','long':'bc','demo':'abcd'}[bucket]
    session=uuid.uuid4().hex
    record.update(session=session,bucket=bucket)
    data=b'x'*10240
    call('ENDPOINT','/v1/messages',dict(session_id=session,bucket=bucket,key='input',payload=base64.b64encode(data).decode()))
    deadline=time.monotonic()+6
    while True:
        rows=call('NODE','/v1/tasks?session_id='+session) or []
        record['tasks']=rows
        if any(x['State']=='FAILED' for x in rows) and all(x['State'] in ('FAILED','SUCCEEDED') for x in rows) and (bucket=='demo' or len(rows)==len(names)):
            raise ValueError([(x['State'],x['Reason']) for x in rows])
        if len(rows)==len(names) and all(x['State']=='SUCCEEDED' for x in rows):break
        check(time.monotonic()<deadline,'timeout')
        time.sleep(.001)
    tasks=sorted([x['Task'] for x in rows],key=lambda t:t['TaskName'])
    refs=call('POOL','/internal/v1/sessions/'+session)
    check(len(set(t['TaskID'] for t in tasks))==len(names),'duplicate')
    check(len(refs)==len(tasks)+1,'output count')
    key='input'
    for n,t in zip(names,tasks):
        check(t['TaskName']=='task_'+n and t['SessionID']==session and t['Bucket']==bucket and t['Key']==key and t['DataRef']==refs[key],'context')
        if os.getenv("TRACE")!="off":check(all(t['T'][i]>0 and t['T'][i]<=t['T'][i+1] for i in range(1,18)),'clock order')
        expected=data+f"|task_{n}:{t['TaskID']}:200010000".encode()
        out=n+'_output'
        check(call('POOL','/v1/data/'+refs[out],raw=True)==expected,'incorrect output')
        if bucket=='demo':data,key=expected,out
    procs=[t['Target']['ProcessID'] for t in tasks]
    record['processes']=procs
    if names=='bc':
        check(len(set(procs))==1 and all(tasks[0][k]==tasks[1][k] for k in ['EventID','EventName','DataRef','SessionID','Key','Bucket']),'fanout')
        if bucket=='long':
            check(len(set(t['WorkerID'] for t in tasks))==2 and min(t['T'][18] for t in tasks)>max(t['T'][17] for t in tasks),'concurrency')
    if bucket=='demo':check(len(set(procs))>1,'no cross-process dispatch')
    call('POOL','/internal/v1/sessions/'+session,method='DELETE')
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
