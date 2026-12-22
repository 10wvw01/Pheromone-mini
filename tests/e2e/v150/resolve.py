"""Delay a real dispatch past its RPC deadline. Drop the ACK and forward Resolve."""
import concurrent.futures
import json
import os
import signal
import socket
import time
from e2e import OUT, k, run, logs
from faults import IPC, command, connect, identity, receive, send


def timeout():
    path = IPC+"runtime/source.sock"
    real = path+".origin"
    assert not os.path.exists(real)
    os.rename(path, real)
    try:
        with socket.socket(socket.AF_UNIX) as server:
            server.bind(path)
            os.chown(path, 15000, 15000)
            os.chmod(path, 0o660)
            server.listen()
            server.settimeout(4)
            with concurrent.futures.ThreadPoolExecutor() as ex:
                result = ex.submit(run, "unknown", 1, OUT/"unknown")
                downstream, _ = server.accept()
                with downstream:
                    request = receive(downstream)
                    task = json.loads(request)
                    assert task["type"] == "TASK_DISPATCH"
                    tid = task["payload"]["task_id"]
                    resolver, _ = server.accept()
                    with resolver, connect("runtime/source.sock.origin") as target:
                        query = receive(resolver)
                        assert json.loads(query)["type"] == "TASK_RESOLVE"
                        assert json.loads(query)["payload"]["task_id"] == tid
                        # Message delivery now uses the same socket as dispatch.
                        os.replace(real, path)
                        send(target, request)
                        ack = json.loads(receive(target))
                        print("discard", tid, ack["type"], ack["payload"]["state"])
                        assert ack["payload"]["accepted"]
                        with connect("runtime/source.sock") as lookup:
                            send(lookup, query)
                            state = receive(lookup)
                            print("resolve", json.loads(state)["payload"]["state"])
                            send(resolver, state)
                out = result.result()
                assert out["node"].count("metric=dispatch") == 1
                assert "resolve="+tid in out["node"]
    finally:
        if os.path.exists(real):
            os.replace(real, path)


def crash():
    old = identity("source")
    pid = command("source")
    assert os.readlink(f"/proc/{pid}/exe").endswith("/business-runtime")
    os.kill(pid, signal.SIGKILL)
    time.sleep(2)
    for _ in range(45):
        try:
            new = identity("source")
            if new != old:
                break
        except Exception:
            pass
        time.sleep(1)
    else:
        raise RuntimeError("no new identity")
    print("source killed", pid, old, new)
    k("wait", "pod", "-l", "role=source", "--for=condition=Ready", "--timeout=60s")
    time.sleep(1)
    (OUT/"restarted-source.log").write_text(logs("source"))
    (OUT/"pods.txt").write_text(k("get", "pods", "-o", "wide"))
    run("after_crash", 1, OUT/"after_crash")


if __name__ == "__main__":
    timeout()
    crash()
