"""Wait for two fresh, idle-enough CPU snapshots following plugin initialization."""
import time,sys,json
from session import call
previous={}
end=time.monotonic()+8
while time.monotonic()<end:
    views=[v for v in (call('NODE','/v1/resources') or []) if v['State']=='READY']
    if len(views)==int(sys.argv[1]) and all(v['Available']['CPU']>=600 and v['Available']['Queue']==32 and not v['Busy'] and not v['Active'] and all(not any(v[k].values()) for k in ('Committed','Pending')) for v in views):
        if previous and all(v['Sequence']>previous.get(v['ProcessID'],1<<60) for v in views):
            print(json.dumps(views))
            break
        if not previous:previous={v['ProcessID']:v['Sequence'] for v in views}
    else:previous={}
    time.sleep(.02)
else:raise SystemExit('resources did not stabilize')
