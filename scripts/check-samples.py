"""Wait for two fresh, idle-enough CPU snapshots following plugin initialization."""
import time,sys,json
from session import call
previous={}
end=time.monotonic()+8
while time.monotonic()<end:
    views=[v for v in (call('NODE','/v1/resources') or []) if v['state']=='READY']
    if len(views)==int(sys.argv[1]) and all(v['available']['cpu']>=600 and v['available']['queue']==32 and not v['busy'] and not v['active'] and all(not any(v[k].values()) for k in ('committed','pending')) for v in views):
        if previous and all(v['sequence']>previous.get(v['process_id'],1<<60) for v in views):
            print(json.dumps(views))
            break
        if not previous:previous={v['process_id']:v['sequence'] for v in views}
    else:previous={}
    time.sleep(.02)
else:raise SystemExit('resources did not stabilize')
