"""Exercise the three real deployments. Run from the project root on the K3s host."""
import collections
import json
import math
import os
from pathlib import Path
import re
import statistics
import subprocess
import time

OUT = Path(os.getenv("OUT", "build/v150-results"))
OUT.mkdir(parents=True, exist_ok=True)
ROLES = ("node", "pool", "source")


def k(*args):
    return subprocess.check_output(["sudo", "k3s", "kubectl", "-n", "pheromone-v150", *args],
                                   timeout=120, text=True)


def shell(role, command):
    return k("exec", "deploy/"+role, "--", "/bin/busybox", "sh", "-ec", command)


def logs(role):
    return k("logs", "deploy/"+role)


def restart(role):
    k("rollout", "restart", "deploy/"+role)
    print(k("rollout", "status", "deploy/"+role, "--timeout=90s"), flush=True)
    time.sleep(1)


def evidence(path):
    path.mkdir(exist_ok=True)
    pods = json.loads(k("get", "pods", "-l", "app=pheromone-mini", "-o", "json"))["items"]
    assert len(pods) == len(ROLES) and len({p["spec"]["nodeName"] for p in pods}) == 1
    (path/"pods.json").write_text(json.dumps(pods, indent=1))
    for role in ROLES:
        p = next(p for p in pods if p["metadata"]["labels"]["role"] == role)
        spec = p["spec"]
        assert p["status"]["containerStatuses"][0]["ready"]
        assert not spec.get("hostIPC") and not spec.get("hostNetwork")
        assert not spec["containers"][0]["securityContext"].get("privileged")
        cmd = """
        /bin/busybox id
        /bin/busybox ls -l /run/pheromone/ipc /run/pheromone/ipc/runtime /proc/1/fd
        /bin/busybox grep -E 'ipc|/opt/pheromone' /proc/mounts
        /bin/busybox cat /proc/net/unix /sys/fs/cgroup/memory.current
        for f in /proc/net/tcp /proc/net/tcp6; do
          /bin/busybox cat "$f"
          test "$(/bin/busybox wc -l < "$f")" -eq 1
        done
        for f in /opt/pheromone/config/app.json /opt/pheromone/so/libvoicetask.so; do
          if test -e "$f"; then test ! -w "$f"; /bin/busybox sha256sum "$f"; fi
        done
        """
        if role == "pool":
            cmd += "\n/bin/busybox grep memfd:pheromone-arena /proc/1/maps"
        out = shell(role, cmd)
        (path/(role+".txt")).write_text(out)
        assert "uid=15000" in out
        assert ("app.json" in out) == (role in ("pool", "node"))
        assert ("libvoicetask.so" in out) == (role != "pool")
    for file in ("app.json", "libvoicetask.so"):
        assert len({m for f in path.glob("*.txt")
                    for m in re.findall(r"([0-9a-f]{64})  .*"+file, f.read_text())}) == 1


def run(name, count, path, strict=True):
    before = {role: logs(role) for role in ROLES}
    shell("source", f"echo {name} {count} >/tmp/in; /bin/busybox mv /tmp/in /tmp/run")
    for _ in range(120):
        time.sleep(.25)
        if "end_round="+name in logs("source")[len(before["source"]):]:
            break
    time.sleep(1.2)
    out = {}
    path.mkdir(exist_ok=True, parents=True)
    for role in ROLES:
        full = logs(role)
        assert full.startswith(before[role]), "logs rotated "+role
        out[role] = full[len(before[role]):]
        (path/(role+".log")).write_text(out[role])
    sessions = re.findall(r"session="+name+r"-(\d+) ref=", out["source"])
    assert list(map(int, sessions)) == list(range(count)), (name, len(sessions))
    assert out["node"].count("state=SUCCEEDED reason=") == count
    assert out["node"].count("result=<nil>") == count
    if strict:
        assert out["source"].count("metric=execution") == count
        assert out["source"].count("ack=true") == count
        assert out["pool"].count("ack=true") == 2*count
        assert "owners=0 " in out["pool"].splitlines()[-1]
    print(name, len(sessions), flush=True)
    return out


def summarize():
    data = collections.defaultdict(list)
    for i in range(1, 4):
        for phase, count in (("cold", 1), ("hot", 500)):
            raw = OUT/str(i)/phase
            group = collections.defaultdict(list)
            for file in raw.glob("*.log"):
                for line in file.read_text().splitlines():
                    m = re.search(r"metric=(\w+) ns=(\d+)", line)
                    if not m:
                        continue
                    key = m[1]
                    if key == "stage":
                        key += "_"+re.search(r"category=(\w+)", line)[1]
                    if key == "load":
                        assert ("cold=true" in line) == (phase == "cold")
                    group[key].append(int(m[2]))
            for key in ("put", "get", "store", "build", "notify", "stage_task", "stage_actor",
                        "schedule", "dispatch", "load", "execution", "e2e"):
                samples = group[key]
                n = count * (3 if key == "get" else 2 if key in ("put","store","build","notify") else 1)
                assert len(samples) == n, (i, key, len(samples), n)
                data[f"{phase}/{i}/{key}"] = samples
                data[f"{phase}/all/{key}"].extend(samples)
    rows = ["phase,round,metric,n,mean_us,p50_us,p95_us,p99_us,min_us,max_us"]
    for key, samples in sorted(data.items()):
        x = sorted(samples)
        stats = [statistics.mean(x), *(x[math.ceil(p*len(x))-1] for p in (.5,.95,.99)), x[0], x[-1]]
        rows.append(key.replace("/", ",")+","+str(len(x))+","+",".join(f"{v/1000:.3f}" for v in stats))
    (OUT/"latency.csv").write_text("\n".join(rows)+"\n")


if __name__ == "__main__":
    for i in range(1, 4):
        restart("source")
        path = OUT/str(i)
        path.mkdir(exist_ok=True)
        evidence(path/"environment")
        for role in ROLES:
            (path/(role+".startup")).write_text(k("logs", "deploy/"+role).split("metric=")[0][:2400])
        for phase, count in (("cold",1), ("warmup",50), ("hot",500)):
            run(f"{phase}{i}", count, path/phase)
    summarize()
