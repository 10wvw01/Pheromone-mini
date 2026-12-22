"""Fill a real one-slot Task Queue while the first worker blocks on SDK Get."""
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import time
import uuid
from e2e import OUT, run, logs, restart, k
from faults import APP, command, connect, epoch, identity, receive, send


def call(kind, payload):
    f = dict(version="ipc-v1", request_id=uuid.uuid4().hex, app_name=APP,
             type=kind, payload=payload)
    with connect("runtime/source.sock") as s:
        send(s, json.dumps(f).encode())
        reply = json.loads(receive(s))
        assert reply["request_id"] == f["request_id"]
        return reply["payload"]


def capacity(single):
    args = ["WORKERS=1", "TASK_QUEUE_CAPACITY=1"] if single else ["WORKERS-", "TASK_QUEUE_CAPACITY-"]
    k("set", "env", "deploy/source", *args)
    k("rollout", "status", "deploy/source", "--timeout=90s")
    time.sleep(1)


def test():
    data = run("queue_input", 1, OUT/"input")
    ref = re.search(r"session=queue_input-0 ref=(\w+)", data["source"])[1]
    pid = identity("source")
    restart("source")
    assert identity("source") != pid
    target = dict(scheduler_epoch=epoch("node"), runtime_id="source", process_id=identity("source"))
    sha = hashlib.sha256(Path("/srv/pheromone-mini/v1.5.0/so/libvoicetask.so").read_bytes()).hexdigest()
    task = dict(so_name="libvoicetask.so", func_name="TaskA", pid=dict(process_id=pid),
                objs=[dict(id=ref, type="SessionDataA")])
    ids = [uuid.uuid4().hex for _ in range(3)]

    def dispatch(i):
        deadline = time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)+500000000
        job = dict(task_id=ids[i], app_name=APP, task=task, target=target, revision=1,
                   deadline_ns=deadline, artifact_sha256=sha, resource=dict(cpu_cores=.5, memory_mb=64))
        return call("TASK_DISPATCH", job)

    def resolve(i):
        return call("TASK_RESOLVE", dict(task_id=ids[i], target=target))

    pool = command("pool")
    assert os.readlink(f"/proc/{pool}/exe").endswith("/data-pool")
    os.kill(pool, signal.SIGSTOP)
    try:
        first = dispatch(0)
        for _ in range(30):
            if resolve(0)["state"] == "RUNNING":
                break
            time.sleep(.001)
        second, third = dispatch(1), dispatch(2)
    finally:
        os.kill(pool, signal.SIGCONT)
    print(first, second, third)
    assert first["accepted"] and second["accepted"]
    assert not third["accepted"] and third["reason"] == "QUEUE_FULL"
    time.sleep(2)
    for i in range(2):
        status = resolve(i)
        print("resolved", ids[i], status["state"])
        assert status["state"] == "SUCCEEDED"
    node = logs("node")
    assert node.count("pid="+pid+" result=PROCESS_OFFLINE") == 2
    (OUT/"offline.log").write_text("\n".join(x for x in node.splitlines() if "pid="+pid in x))
    (OUT/"source.log").write_text(logs("source"))


if __name__ == "__main__":
    try:
        capacity(True)
        test()
    finally:
        capacity(False)
    run("after_queue", 1, OUT/"after")
