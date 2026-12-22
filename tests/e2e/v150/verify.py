"""Recompute timing percentiles and cross-check linked Pod evidence offline."""
from pathlib import Path
import gzip
import os
import re
import tempfile
import shutil
import e2e

root = Path(os.getenv("RESULTS", "test-results/v1.5.0"))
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
    for phase, n in (("cold", 1), ("warmup", 50), ("hot", 500)):
        path = perf/i/phase
        node, pool, worker, source = [(path/(r+".log")).read_text() for r in e2e.ROLES]
        def ids(pattern, log):
            values = re.findall(pattern, log)
            assert len(values) == len(set(values)) == n, (path, pattern, len(values))
            return set(values)
        tasks = ids(r"terminal=(\w+) state=SUCCEEDED", node)
        assert tasks == ids(r"metric=execution ns=\d+ task=(\w+)", worker)
        assert tasks == ids(r"metric=dispatch ns=\d+ task=(\w+) state=QUEUED", node)
        messages = ids(r"message=(\w+) pid=\w+ result=<nil>", node)
        assert messages == ids(r"message=(\w+) pid=\w+ ack=true", source)
        inputs = ids(r"metric=e2e .*?ref=(\w+)", source)
        assert inputs == ids(r"metric=get ns=\d+ ref=(\w+)", worker)
        assert inputs == ids(r"category=task ref=(\w+)", node)
        results = ids(r"metric=put ns=\d+ ref=(\w+)", worker)
        assert results == ids(r"category=actor ref=(\w+)", node)
        assert results == ids(r"metric=get ns=\d+ ref=(\w+)", source)
        assert results == ids(r"metric=get ns=\d+ ref=(\w+)", node)
        assert not inputs.intersection(results)
        assert inputs | results == set(re.findall(r"ref=(\w+) ack=true", pool))
        pids = set(re.findall(r"source=(\w+) target=(\w+)", worker))
        assert len(pids) == 1
        orig, dest = pids.pop()
        assert orig != dest and source.count("pid="+orig+" ack=true") == n
        print("linked", i, phase, n)
assert "objects=0 owners=0 reclaimed=3306" in (perf/"reclamation.log").read_text()
assert "fault checks passed" in (root/"faults.log").read_text()
assert "after_crash 1" in (root/"resolve.log").read_text()
assert "after_queue 1" in (root/"queue.log").read_text()
assert "QUEUE_FULL" in (root/"queue.log").read_text()
for role, key, n in [("pool", "ack=true", 4800), ("node", "state=SUCCEEDED reason=", 2400),
                     ("source", "metric=e2e", 2400)]:
    with gzip.open(root/"soak"/(role+".log.gz"), "rt") as f:
        assert f.read().count(key) == n
# A Runtime can be both source and target. Verify every target against
# its own execution log and Node decision, including resource fallbacks.
def soak(role):
    with gzip.open(root/"soak"/(role+".log.gz"), "rt") as f:
        return f.read()


assigned = re.findall(r"metric=schedule ns=\d+ task=(\w+) target=(\w+)", soak("node"))
executed = []
for role in ("source", "worker"):
    raw = soak(role)
    loads = re.findall(r"metric=load .*?task=(\w+) source=\w+ target=(\w+)", raw)
    assert sorted(x[0] for x in loads) == sorted(re.findall(r"metric=execution ns=\d+ task=(\w+)", raw))
    executed.extend(loads)
    print(role, "executions", len(loads))
assert sorted(assigned) == sorted(executed) and len(set(assigned)) == len(assigned) == 2400
assert set(x[0] for x in assigned) == set(re.findall(r"terminal=(\w+) state=SUCCEEDED", soak("node")))
print("offline checks passed")
