"""Recompute timing percentiles and cross-check linked Pod evidence offline."""
from pathlib import Path
import gzip
import json
import os
import re
import tempfile
import shutil
import e2e

root = Path(os.getenv("RESULTS", "build/ack-e2e"))
for name in ("go-test.log", "go-race.log"):
    text = (root/name).read_text()
    assert "FAIL" not in text and "SKIP" not in text and "DATA RACE" not in text
    tests = re.findall("^--- PASS: (.+?) ", text, re.M)
    assert len(tests) == 32 and len(re.findall(r"^ok\s+", text, re.M)) == 11
    print(name, len(tests))

perf = root/"performance"
with tempfile.TemporaryDirectory() as d:
    e2e.OUT = Path(d)
    for i in ("1", "2", "3"):
        shutil.copytree(perf/i, e2e.OUT/i)
    e2e.summarize()
    assert (perf/"latency.csv").read_bytes() == (e2e.OUT/"latency.csv").read_bytes()
for i in ("1", "2", "3"):
    pods = json.loads((perf/i/"environment/pods.json").read_text())
    assert len(pods) == 3 and {p["metadata"]["labels"]["role"] for p in pods} == set(e2e.ROLES)
    assert len({p["spec"]["nodeName"] for p in pods}) == 1
    startup = (perf/i/"source.startup").read_text()
    pid = re.findall(r"ProcessID:(\w+) RuntimeID:source", startup)[-1]
    for phase, n in (("cold", 1), ("warmup", 50), ("hot", 500)):
        path = perf/i/phase
        node, pool, source = [(path/(r+".log")).read_text() for r in e2e.ROLES]
        def ids(pattern, log):
            values = re.findall(pattern, log)
            assert len(values) == len(set(values)) == n, (path, pattern, len(values))
            return set(values)
        tasks = ids(r"terminal=(\w+) state=SUCCEEDED", node)
        assert tasks == ids(r"metric=execution ns=\d+ task=(\w+)", source)
        assert tasks == ids(r"metric=dispatch ns=\d+ task=(\w+) state=QUEUED", node)
        messages = ids(r"message=(\w+) pid=\w+ result=<nil>", node)
        assert messages == ids(r"message=(\w+) pid=\w+ ack=true", source)
        inputs = ids(r"metric=e2e .*?ref=(\w+)", source)
        assert inputs == ids(r"category=task ref=(\w+)", node)
        results = ids(r"category=actor ref=(\w+)", node)
        for op in ("put", "get"):
            refs = re.findall(r"metric="+op+r" ns=\d+ ref=(\w+)", source)
            assert len(refs) == 2*n and set(refs) == inputs | results
        assert results == ids(r"metric=get ns=\d+ ref=(\w+)", node)
        assert not inputs.intersection(results)
        assert inputs | results == set(re.findall(r"ref=(\w+) ack=true", pool))
        assert tasks == ids(r"metric=schedule ns=\d+ task=(\w+) target="+pid, node)
        assert tasks == ids(r"metric=load .*?task=(\w+) source="+pid+" target="+pid, source)
        assert messages == ids(r"message=(\w+) pid="+pid+" ack=true", source)
        assert messages == ids(r"message=(\w+) pid="+pid+" result=<nil>", node)
        print("linked", i, phase, n)
reclaimed = (perf/"reclamation.log").read_text().splitlines()[-1]
assert "used=0 " in reclaimed and "objects=0 owners=0 reclaimed=3306" in reclaimed
assert "pending=false puts=3306 gets=4959 errors=0 pressure=0 full=0 notify_errors=0" in reclaimed
print("performance pool reclaimed, zero pressure")
assert "fault checks passed" in (root/"faults.log").read_text()
assert "after_crash 1" in (root/"resolve.log").read_text()
assert "after_queue 1" in (root/"queue.log").read_text()
assert "QUEUE_FULL" in (root/"queue.log").read_text()
for role, key, n in [("pool", "ack=true", 4800), ("node", "state=SUCCEEDED reason=", 2400),
                     ("source", "metric=e2e", 2400)]:
    with gzip.open(root/"soak"/(role+".log.gz"), "rt") as f:
        assert f.read().count(key) == n


def soak(role):
    with gzip.open(root/"soak"/(role+".log.gz"), "rt") as f:
        return f.read()


assigned = re.findall(r"metric=schedule ns=\d+ task=(\w+) target=(\w+)", soak("node"))
pool = soak("pool")
assert "EVENT_BACKPRESSURE" not in pool
assert " used=0 " in pool.splitlines()[-1] and "objects=0 owners=0" in pool.splitlines()[-1]
raw = soak("source")
assert "timeout session=" not in raw and "put error=" not in raw
loads = re.findall(r"metric=load .*?task=(\w+) source=(\w+) target=(\w+)", raw)
pids = {target for _, _, target in loads}
assert len(pids) == 1 and all(origin == target for _, origin, target in loads)
pid = pids.pop()
received = re.findall(r"message=(\w+) pid="+pid+" ack=true", raw)
delivered = re.findall(r"message=(\w+) pid="+pid+" result=<nil>", soak("node"))
assert len(received) == len(set(received)) == 2400 and sorted(received) == sorted(delivered)
sessions = re.findall(r"metric=e2e ns=\d+ session=(\S+) ref=", raw)
assert sessions == [f"soak{i:02d}-{j}" for i in range(24) for j in range(100)]
print("linked soak messages and sessions", len(received))
executed = [(task, target) for task, _, target in loads]
assert sorted(x[0] for x in loads) == sorted(re.findall(r"metric=execution ns=\d+ task=(\w+)", raw))
print("source executions", len(loads))
assert sorted(assigned) == sorted(executed) and len(set(assigned)) == len(assigned) == 2400
assert set(x[0] for x in assigned) == set(re.findall(r"terminal=(\w+) state=SUCCEEDED", soak("node")))
print("offline checks passed")
