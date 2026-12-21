from session import call
for p in call('NODE','/v1/processes') or []:
    if p['State']=='OFFLINE':continue
    identity={k:p[k] for k in ('RuntimeID','ProcessID','SchedulerEpoch')}
    for op in ['drain','unregister']:
        call('NODE','/internal/v1/processes/'+p['ProcessID']+'/'+op,identity)
