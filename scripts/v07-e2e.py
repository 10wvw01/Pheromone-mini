import argparse
import grp
import hashlib
import json
import os
import pathlib
import signal
import subprocess
import time


def configure(root, run):
    group = grp.getgrgid(os.getgid()).gr_name
    for name in ("queue.yaml", "node_scheduler.yaml"):
        text = (root / "config" / name).read_text()
        text = text.replace("/tmp/pheromone-v07-e2e", str(run))
        text = text.replace("socket_group: pheromone", f"socket_group: {group}")
        text = text.replace("pheromone_v07_e2e_control", run.name + "_control")
        text = text.replace("max_client_instances: 128", "max_client_instances: 16")
        text = text.replace("request_result_cache_entries_per_client: 128", "request_result_cache_entries_per_client: 64")
        (run / name).write_text(text)
    app = json.loads((root / "config" / "app.json").read_text())
    for fn in app["functions"]:
        fn["resource"]["cpu_cores"] = 0.01
    (run / "app.json").write_text(json.dumps(app))


class Deployment:
    def __init__(self, run):
        self.run = run
        self.env = dict(os.environ, PHEROMONE_NODE_CONFIG=str(run / "node_scheduler.yaml"))
        self.processes = []

    def start(self, role, name, *args):
        with (self.run / f"{name}.log").open("w") as log:
            p = subprocess.Popen(
                [str(self.run / role), *args],
                stdin=subprocess.PIPE if role == "business-process" else subprocess.DEVNULL,
                stdout=log, stderr=subprocess.STDOUT, env=self.env, text=True,
            )
        self.processes.append(p)
        print(f"{name} PID={p.pid}", flush=True)
        return p

    def wait(self, predicate, description):
        end = time.monotonic() + 10
        while time.monotonic() < end:
            observed = predicate()
            if observed:
                return observed
            time.sleep(0.02)
        raise RuntimeError(f"timed out waiting for {description}")

    def socket(self, name):
        self.wait(lambda: (self.run / name).is_socket(), name)

    def record(self, name, message, after=0, **fields):
        path = self.run / f"{name}.log"

        def find():
            for line in path.read_bytes()[after:].decode(errors="replace").splitlines():
                if not line.startswith("{"):
                    continue
                try:
                    data = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if data.get("msg") == message and all(data.get(k) == v for k, v in fields.items()):
                    return data
            return None

        return self.wait(find, f"{name}: {message} {fields}")

    def business(self, name, capacity):
        child = self.start("business-process", name, "--data-dir", str(self.run / "data"), "--pool-capacity", str(capacity))
        self.record(name, "Local process state", state="READY")
        return child

    @staticmethod
    def submit(child, session, values):
        request = {"app_name": "ingest", "bucket": "input", "key": "ready", "session_id": session, "values": values}
        child.stdin.write(json.dumps(request) + "\n")
        child.stdin.flush()

    def forwarded(self, source, target_name, session, values):
        begin = time.monotonic_ns()
        self.submit(source, session, values)
        execution = self.record(target_name, "business task executed", session_id=session)
        admission = self.record(target_name, "Local admitted forwarded task", task_id=execution["task_id"])
        ack = self.record(target_name, "Local acknowledged forwarded task", task_id=execution["task_id"])
        source_name = "business-a"
        submission = self.record(source_name, "business input accepted", session_id=session)
        assert execution["data_addr"] == admission["data_addr"] == submission["data_addr"], (execution, admission, submission)
        assert execution["values"] == values and execution["sum"] == sum(values), execution
        assert admission["source_process_id"] != admission["target_process_id"]
        print(json.dumps({
            "chain": "forwarded", "source_pid": source.pid, "target_pid": execution["pid"],
            "task_id": execution["task_id"], "session_id": session, "data_addr": execution["data_addr"],
            "source_process_id": admission["source_process_id"], "target_process_id": admission["target_process_id"],
            "values": execution["values"], "sum": execution["sum"], "delivery_id": ack["delivery_id"],
            "observed_ms": (time.monotonic_ns() - begin) / 1e6,
        }), flush=True)

    @staticmethod
    def stop(child, kill=False):
        if child.poll() is None:
            child.send_signal(signal.SIGKILL if kill else signal.SIGTERM)
            try:
                child.wait(timeout=8)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=5)
        return child.returncode

    def cleanup(self):
        for child in reversed(self.processes):
            self.stop(child)
        control = "/" + self.run.name + "_control"
        names = [control, "/" + self.run.name + "_task_input"]
        for path in self.run.glob("business-*.log"):
            for line in path.read_text().splitlines():
                if not line.startswith("{"):
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if record.get("msg") == "Local registered":
                    digest = hashlib.sha256(f"{control}\0{record['process_id']}".encode()).hexdigest()
                    names.extend([f"/pheromone_output_{digest}", f"/pheromone_output_{digest}_creating"])
        for name in names:
            (pathlib.Path("/dev/shm") / name.lstrip("/")).unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("run", type=pathlib.Path)
    parser.add_argument("--recovery", action="store_true")
    args = parser.parse_args()
    run = args.run.absolute()
    configure(pathlib.Path.cwd(), run)
    d = Deployment(run)
    print(f"Evidence directory {run}", flush=True)
    try:
        queue = d.start("queue-process", "queue", "--config", str(run / "queue.yaml"))
        d.socket("queue.sock")
        node = d.start("node-scheduler", "node")
        d.socket("node.sock")
        a = d.business("business-a", 0)
        b = d.business("business-b", 16)
        d.submit(b, "local", [1, 3, 6])
        local = d.record("business-b", "business task executed", session_id="local")
        local_id = d.record("business-b", "Local registered")["process_id"]
        assert local["sum"] == 10 and local["values"] == [1, 3, 6]
        print(json.dumps({
            "chain": "local", "pid": b.pid, "process_id": local_id, "task_id": local["task_id"],
            "session_id": local["session_id"], "data_addr": local["data_addr"], "sum": local["sum"],
        }), flush=True)
        d.forwarded(a, "business-b", "cross-process", [11, 21, 34])
        if args.recovery:
            a_offset = (run / "business-a.log").stat().st_size
            b_offset = (run / "business-b.log").stat().st_size
            assert d.stop(node, kill=True) == -signal.SIGKILL
            d.start("node-scheduler", "node-restarted")
            d.record("business-a", "Local registered", after=a_offset)
            recovered = d.record("business-b", "Local registered", after=b_offset)
            assert recovered["process_id"] == local_id
            assert recovered["queue_generation"] == d.record("business-b", "Local registered")["queue_generation"]
            d.forwarded(a, "business-b", "node-restart", [5, 7])
            assert d.stop(queue, kill=True) == -signal.SIGKILL
            d.start("queue-process", "queue-restarted", "--config", str(run / "queue.yaml"))
            d.forwarded(a, "business-b", "queue-restart", [19, 23])
            assert d.stop(b, kill=True) == -signal.SIGKILL
            d.business("business-b-restarted", 16)
            replacement = d.record("business-b-restarted", "Local registered")["process_id"]
            assert replacement != local_id
            d.forwarded(a, "business-b-restarted", "business-restart", [13, 17])
        print("Four-process E2E passed", flush=True)
    finally:
        d.cleanup()


if __name__ == "__main__":
    main()
