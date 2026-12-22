from session import call
for p in call('NODE','/v1/processes') or []:
    if p['state']=='OFFLINE':continue
    identity={k:p[k] for k in ('runtime_id','process_id','scheduler_epoch')}
    for op in ['drain','unregister']:
        call('NODE','/internal/v1/processes/'+p['process_id']+'/'+op,identity)
