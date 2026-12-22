"""Exercise multiple retention windows and capture cgroup memory and Arena use."""
import gzip
import time
from e2e import OUT, ROLES, logs, shell, k


def sample():
    fields = [str(int(time.time()))]
    for role in ROLES:
        fields.append(shell(role, "/bin/busybox cat /sys/fs/cgroup/memory.current").strip())
    print(",".join(fields), flush=True)


before = {r: logs(r) for r in ROLES}
print("unix_s,"+",".join(ROLES))
sample()
for i in range(24):
    name = f"soak{i:02d}"
    shell("source", f"echo {name} 100 >/tmp/in; /bin/busybox mv /tmp/in /tmp/run")
    for _ in range(15):
        time.sleep(1)
        if "end_round="+name in k("logs", "deploy/source", "--tail=6"):
            break
    else:
        raise TimeoutError(name)
    sample()
    time.sleep(2)
for _ in range(8):
    time.sleep(4)
    sample()
for role in ROLES:
    full = logs(role)
    assert full.startswith(before[role])
    raw = full[len(before[role]):]
    with gzip.open(OUT/(role+".log.gz"), "wt") as f:
        f.write(raw)
    if role == "pool":
        assert " used=0 " in raw.splitlines()[-1]
        assert raw.count("ack=true") == 4800
    elif role == "source":
        assert raw.count("metric=e2e") == 2400
    elif role == "node":
        assert raw.count("state=SUCCEEDED reason=") == 2400
        assert raw.count("result=<nil>") == 2400
