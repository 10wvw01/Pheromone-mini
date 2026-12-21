from session import call,uuid,time
sid=uuid.uuid4().hex
call('ENDPOINT','/v1/messages',dict(session_id=sid,bucket='load',key='start',payload='AQ=='))
end=time.monotonic()+5
while time.monotonic()<end:
    rows=call('NODE','/v1/tasks?session_id='+sid) or []
    if rows and rows[0]['State']=='RUNNING':
        print(sid);break
    time.sleep(.01)
else:raise SystemExit('load did not start')
