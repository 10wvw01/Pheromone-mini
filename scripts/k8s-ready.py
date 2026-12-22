"""Wait for the service route after Pod replacement, without submitting a message."""
import os, time, urllib.request, json
deadline=time.monotonic()+30
while time.monotonic()<deadline:
    try:
        with urllib.request.urlopen(os.getenv('ENDPOINT','http://127.0.0.1:18081')+'/readyz',timeout=1) as r:
            if json.load(r)['data'] is True:
                break
    except OSError:
        pass
    time.sleep(.05)
else:
    raise SystemExit('Runtime Service did not become ready')
