"""Controlled faults against only the V1.5.0 acceptance namespace. Run with sudo."""
import base64
import concurrent.futures
import json
import os
import re
import signal
import socket
import struct
import subprocess
import time
import uuid
from e2e import OUT, k, logs, restart, run, evidence

IPC = '/run/pheromone-mini/v1.5.0/ipc/'
APP = 'smf-demo'


def receive(s):
    with s.makefile("rb") as stream:
        size, = struct.unpack(">I", stream.read(4))
        assert 0 < size <= 24 << 20
        body = stream.read(size)
        assert len(body) == size
        return body


def send(s, body):
    s.sendall(struct.pack(">I", len(body))+body)


def connect(name):
    s = socket.socket(socket.AF_UNIX)
    s.settimeout(4)
    s.connect(IPC+name)
    return s


def rpc(kind, **kw):
    rid = uuid.uuid4().hex
    payload = dict(request_id=rid, app_name=APP, **kw)
    frame = dict(version="ipc-v1", type=kind, app_name=APP, request_id=rid, payload=payload)
    with connect("datapool.sock") as s:
        send(s, json.dumps(frame).encode())
        reply = json.loads(receive(s))
        assert reply["request_id"] == rid
        return reply


def identity(role):
    return re.findall(r"ProcessID:(\w+) RuntimeID:"+role, logs(role))[-1]


def epoch(role):
    return re.search(("pool" if role == "pool" else "scheduler")+r"_epoch=(\w+)", logs(role))[1]


def command(role):
    cid = k("get", "pod", "-l", "role="+role, "-o",
            "jsonpath={.items[0].status.containerStatuses[0].containerID}").split("://")[1]
    info = json.loads(subprocess.check_output(["k3s", "crictl", "inspect", cid]))
    pid = info["info"]["pid"]
    assert info["status"]["metadata"]["name"] == role
    return pid


def put(pid):
    data = base64.b64encode(json.dumps(dict(SessionID="late", Result="")).encode()).decode()
    return rpc("PUT_OBJECT", source_pid=dict(process_id=pid), object_type="ResultDataB", data=data)


def pause(pid):
    node = command("node")
    assert os.readlink(f"/proc/{node}/exe").endswith("/node-scheduler")
    os.kill(node, signal.SIGSTOP)
    try:
        with concurrent.futures.ThreadPoolExecutor() as ex:
            pending = ex.submit(put, pid)
            time.sleep(.1)
            rejected = put(pid)
            late = pending.result()
        print("paused", late, rejected)
        assert rejected["error"]["code"] == "EVENT_BACKPRESSURE"
        assert not rejected["payload"]["obj_ref"]["id"]
        assert late["error"]["code"] == "NOTIFY_ERROR"
        ref = late["payload"]["obj_ref"]
        assert ref["id"] and rpc("GET_OBJECT", obj_ref=ref)["payload"]["data"]
    finally:
        os.kill(node, signal.SIGCONT)
    time.sleep(2)
    assert logs("node").count("category=actor ref="+ref["id"]) <= 1
    return ref


def lose_ack():
    # Forward dispatch and both deliveries to the running Pod without changing bytes. Only
    # the first response is discarded. Always restore the real UDS pathname.
    path = IPC+"runtime/source.sock"
    real = path+".origin"
    assert not os.path.exists(real)
    os.rename(path, real)
    try:
        with socket.socket(socket.AF_UNIX) as listener:
            listener.bind(path)
            os.chown(path, 15000, 15000)
            os.chmod(path, 0o660)
            listener.listen()
            listener.settimeout(8)
            with concurrent.futures.ThreadPoolExecutor() as ex:
                future = ex.submit(run, "lost_ack", 1, OUT/"lost_ack", False)
                ids = []
                for kind in ("TASK_DISPATCH", "MESSAGE_DELIVER", "MESSAGE_DELIVER"):
                    client, _ = listener.accept()
                    with client, connect("runtime/source.sock.origin") as upstream:
                        req = receive(client)
                        send(upstream, req)
                        ack = receive(upstream)
                        assert json.loads(req)["type"] == kind
                        if kind == "TASK_DISPATCH":
                            send(client, ack)
                            continue
                        ids.append(json.loads(req)["payload"]["message_id"])
                        assert json.loads(ack)["payload"]["success"]
                        if len(ids) == 2:
                            send(client, ack)
                result = future.result()
                print("delivered twice", ids)
                assert ids[0] == ids[1] and result["source"].count("ack=true") == 2
    finally:
        os.replace(real, path)


def main():
    evidence(OUT/"before")
    old = identity("source")
    restart("source")
    new = identity("source")
    print("source restart", old, new)
    assert old != new
    ref = pause(old)
    run("resumed", 1, OUT/"resumed")
    p = epoch("pool")
    restart("pool")
    expired = rpc("GET_OBJECT", obj_ref=ref)
    print("pool restart", p, epoch("pool"), expired)
    assert expired["error"]["code"] == "OBJECT_EXPIRED" and p != epoch("pool")
    run("pool_restart", 1, OUT/"pool_restart")
    n = epoch("node")
    ids = identity("source")
    (OUT/"node-before.log").write_text(logs("node"))
    restart("node")
    newids = identity("source")
    print("node restart", n, epoch("node"), ids, newids)
    assert n != epoch("node") and ids != newids
    run("node_restart", 1, OUT/"node_restart")
    lose_ack()
    run("restored", 1, OUT/"restored")
    evidence(OUT/"after")
    for role in ("source", "node", "pool"):
        (OUT/(role+"-after.log")).write_text(logs(role))
    print("fault checks passed")


if __name__ == "__main__":
    main()
