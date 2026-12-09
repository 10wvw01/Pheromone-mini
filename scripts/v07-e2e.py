import argparse
import grp
import hashlib
import json
import os
import pathlib
import signal
import socket
import statistics
import struct
import subprocess
import time
import uuid


def configure(root, run, delegated_path, ack_cut, recovery=False):
    group = grp.getgrgid(os.getgid()).gr_name
    for name in ("queue.yaml", "node_scheduler.yaml"):
        text = (root / "config" / name).read_text()
        text = text.replace("/tmp/pheromone-v07-e2e", str(run))
        text = text.replace("socket_group: pheromone", f"socket_group: {group}")
        text = text.replace("pheromone_v07_e2e_control", run.name + "_control")
        text = text.replace("max_client_instances: 128", "max_client_instances: 16")
        text = text.replace("request_result_cache_entries_per_client: 128", "request_result_cache_entries_per_client: 64")
        if delegated_path and name == "node_scheduler.yaml":
            managed = "\n".join((
                "mode: NODE_MANAGED", f"    delegated_path: {delegated_path}",
                "    cpu_period_us: 100000", "    cpu_quota_us: 400000",
                "    memory_max_bytes: 1073741824",
            ))
            text = text.replace("mode: EXTERNAL_MANAGED", managed)
        if recovery and name == "node_scheduler.yaml":
            text = text.replace("max_tasks: 128", "max_tasks: 3")
        if ack_cut and name == "queue.yaml":
            text = text.replace("lease_duration_ms: 3000", "lease_duration_ms: 600")
            text = text.replace("renew_interval_ms: 500", "renew_interval_ms: 150")
        (run / name).write_text(text)
    app = json.loads((root / "config" / "app.json").read_text())
    for fn in app["functions"]:
        fn["resource"]["cpu_cores"] = 0.01
    if recovery:
        for fn in ("normalize", "validate", "enrich"):
            app["triggers"].append({"bucket": "fan", "trigger_name": "fan-" + fn,
                                    "primitive_type": "IMMEDIATE", "primitive": {"function": fn}})
    (run / "app.json").write_text(json.dumps(app))


class Deployment:
    def __init__(self, run, delegated_path):
        self.run = run
        self.delegated_path = delegated_path
        self.env = dict(os.environ, PHEROMONE_NODE_CONFIG=str(run / "node_scheduler.yaml"))
        self.processes = []

    def start(self, role, name, *args, env=None, input_file=None):
        with (self.run / f"{name}.log").open("w") as log:
            p = subprocess.Popen(
                [str(self.run / role), *args],
                stdin=(input_file if input_file is not None else subprocess.PIPE) if role == "business-process" else subprocess.DEVNULL,
                stdout=log, stderr=subprocess.STDOUT, env=dict(self.env, **(env or {})), text=True,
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

    def business(self, name, capacity, serve=False):
        fifo = self.run / f"{name}.in"
        if serve:
            os.mkfifo(fifo, 0o600)
            fd = os.open(fifo, os.O_RDWR)
        try:
            child = self.start("business-process", name, "--data-dir", str(self.run / "data"), "--pool-capacity", str(capacity),
                               input_file=fd if serve else None)
        finally:
            if serve:
                os.close(fd)
        self.record(name, "Local process state", state="READY")
        membership = pathlib.Path(f"/proc/{child.pid}/cgroup").read_text().strip()
        print(f"{name} {membership}", flush=True)
        if self.delegated_path:
            assert "pheromone-" + self.record(name, "Local registered")["process_id"] in membership, membership
        return child

    @staticmethod
    def submit(child, session, values, bucket="input"):
        request = {"app_name": "ingest", "bucket": bucket, "key": "ready", "session_id": session, "values": values}
        child.stdin.write(json.dumps(request) + "\n")
        child.stdin.flush()

    def raw_queue_write(self, task):
        client = uuid.uuid4().hex
        request = {
            "protocol_version": 1, "client_instance_id": client, "request_sequence": 1,
            "request_created_monotonic_raw_ns": time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW),
            "request_id": client + ":1", "message_type": "TRY_WRITE",
            "payload": {"queue_id": "pq://v1/task-input", "queue_generation": 1, "task": task},
        }
        wire = json.dumps(request).encode()
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
            conn.settimeout(2)
            conn.connect(str(self.run / "queue.sock"))
            conn.sendall(struct.pack(">I", len(wire)) + wire)
            with conn.makefile("rb") as response:
                size = struct.unpack(">I", response.read(4))[0]
                result = json.loads(response.read(size))
        assert result["success"] and not result["payload"]["duplicate"], result

    def measure(self, a, b, samples):
        before = {proc.pid: process_usage(proc.pid) for proc in self.processes if proc.poll() is None}
        paths = [("local", b), ("forwarded", a)]
        for name, source in paths:
            durations = []
            total_start = time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)
            for i in range(samples):
                session = f"benchmark-{name}-{i}"
                start = time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)
                self.submit(source, session, [i, 3])
                result = self.record("business-b", "business task executed", session_id=session)
                assert result["sum"] == i + 3, result
                durations.append((result["completed_monotonic_raw_ns"] - start) / 1e6)
            elapsed = (time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW) - total_start) / 1e9
            ordered = sorted(durations)
            def percentile(fraction):
                return ordered[max(0, int(len(ordered) * fraction + .9999999) - 1)]
            print(json.dumps({"benchmark": name, "samples": samples, "mean_ms": statistics.mean(durations),
                              "p50_ms": percentile(.50), "p95_ms": percentile(.95), "p99_ms": percentile(.99),
                              "serial_observed_tasks_per_sec": samples / elapsed}), flush=True)
        for pid, (cpu_before, rss_before) in before.items():
            cpu, rss = process_usage(pid)
            print(json.dumps({"pid": pid, "benchmark_cpu_s": cpu - cpu_before,
                              "rss_before_bytes": rss_before, "rss_after_bytes": rss}), flush=True)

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
                    if self.delegated_path:
                        child_cgroup = self.delegated_path / ("pheromone-" + record["process_id"])
                        if child_cgroup.exists():
                            child_cgroup.rmdir()
        for name in names:
            (pathlib.Path("/dev/shm") / name.lstrip("/")).unlink(missing_ok=True)


def process_usage(pid):
    root = pathlib.Path(f"/proc/{pid}")
    stat = (root / "stat").read_text().rsplit(")", 1)[1].split()
    ticks = int(stat[11]) + int(stat[12])
    for line in (root / "status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return ticks / os.sysconf("SC_CLK_TCK"), int(line.split()[1]) * 1024
    raise RuntimeError(f"RSS unavailable for {pid}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("run", type=pathlib.Path)
    parser.add_argument("--recovery", action="store_true")
    parser.add_argument("--ack-cut", action="store_true")
    parser.add_argument("--delegated-path", type=pathlib.Path)
    parser.add_argument("--samples", type=int, default=0)
    parser.add_argument("--serve", action="store_true")
    parser.add_argument("--check-socket-acl", action="store_true")
    parser.add_argument("--node-contract", action="store_true")
    args = parser.parse_args()
    run = args.run.absolute()
    configure(pathlib.Path.cwd(), run, args.delegated_path, args.ack_cut, args.recovery)
    d = Deployment(run, args.delegated_path)
    def shutdown(_signum, _frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, shutdown)
    if args.serve:
        stat = pathlib.Path("/proc/self/stat").read_text().rsplit(")", 1)[1].split()
        (run / "supervisor.json").write_text(json.dumps({"pid": os.getpid(), "start_ticks": stat[19]}))
    print(f"Evidence directory {run}", flush=True)
    try:
        if args.ack_cut:
            marker = run / "before-ack"
            queue = d.start("queue-fault-test", "queue", "-test.run=^TestQueueTransferHelper$", env={
                "PHEROMONE_CUT_QUEUE_YAML": str(run / "queue.yaml"),
                "PHEROMONE_CUT_BEFORE_ACK": "1", "PHEROMONE_CUT_MARKER": str(marker),
            })
        else:
            queue = d.start("queue-process", "queue", "--config", str(run / "queue.yaml"))
        d.socket("queue.sock")
        node = d.start("node-scheduler", "node")
        d.socket("node.sock")
        if args.check_socket_acl:
            for name in ("queue.sock", "node.sock"):
                denied = subprocess.run(["runuser", "-u", "nobody", "--", "python3", "-c",
                                         "import socket,sys; socket.socket(socket.AF_UNIX).connect(sys.argv[1])",
                                         str(run / name)], capture_output=True, text=True)
                assert denied.returncode != 0 and "PermissionError" in denied.stderr, denied
                print(f"OS denied nobody access to {name}", flush=True)
        a = d.business("business-a", 0, serve=args.serve)
        b = d.business("business-b", 16, serve=args.serve)
        if args.node_contract:
            subprocess.run(["python3", "scripts/v07-node-check.py", str(run)], check=True)
        if args.serve:
            print(f"Running. Submit JSON lines to {run}/business-a.in or {run}/business-b.in", flush=True)
            while all(p.poll() is None for p in d.processes):
                time.sleep(.2)
            raise RuntimeError("a role exited during serve mode")
        d.submit(b, "local", [1, 3, 6])
        local = d.record("business-b", "business task executed", session_id="local")
        local_id = d.record("business-b", "Local registered")["process_id"]
        assert local["sum"] == 10 and local["values"] == [1, 3, 6]
        print(json.dumps({
            "chain": "local", "pid": b.pid, "process_id": local_id, "task_id": local["task_id"],
            "session_id": local["session_id"], "data_addr": local["data_addr"], "sum": local["sum"],
        }), flush=True)
        if args.ack_cut:
            d.submit(a, "ack-cut", [11, 21, 34])
            executed = d.record("business-b", "business task executed", session_id="ack-cut")
            d.wait(marker.exists, "Queue stopped before ACK")
            assert d.stop(queue, kill=True) == -signal.SIGKILL
            queue = d.start("queue-process", "queue-after-ack-cut", "--config", str(run / "queue.yaml"))
            duplicate = d.record("business-b", "Local suppressed duplicate task admission", task_id=executed["task_id"])
            ack = d.record("business-b", "Local acknowledged forwarded task", task_id=executed["task_id"])
            assert duplicate["attempt"] >= 2 and ack["delivery_id"] == duplicate["delivery_id"], (ack, duplicate)
            assert sum(1 for line in (run / "business-b.log").read_text().splitlines()
                       if '"msg":"business task executed"' in line and executed["task_id"] in line) == 1
            print(json.dumps({"chain": "ack-cut", "execution": executed, "redelivery": duplicate, "ack": ack}), flush=True)
            # Re-accepting the same TaskID after the terminal ACK must be
            # possible and must reach the pool once as a new active task.
            late_offset = (run / "business-b.log").stat().st_size
            registered_source = d.record("business-a", "Local registered")["process_id"]
            task = {k: executed[k] for k in ("task_id", "app_name", "func_name", "so_name", "data_addr", "session_id")}
            task.update(source_process_id=registered_source, target_process_id="")
            d.raw_queue_write(task)
            reaccepted = d.record("business-b", "business task executed", after=late_offset, task_id=executed["task_id"])
            d.record("business-b", "Local acknowledged forwarded task", after=late_offset, task_id=executed["task_id"])
            assert reaccepted["values"] == executed["values"], reaccepted
            print(json.dumps({"chain": "active-task-id-reclaimed", "task_id": executed["task_id"]}), flush=True)
        d.forwarded(a, "business-b", "cross-process", [11, 21, 34])
        if args.samples:
            d.measure(a, b, args.samples)
        if args.recovery:
            a_offset = (run / "business-a.log").stat().st_size
            b_offset = (run / "business-b.log").stat().st_size
            assert d.stop(node, kill=True) == -signal.SIGKILL
            d.submit(a, "node-offline", [17])
            unavailable = d.record("business-a", "business input failed", session_id="node-offline")
            assert "1006:" in unavailable["error"], unavailable
            d.submit(b, "local-while-node-offline", [37])
            assert d.record("business-b", "business task executed", session_id="local-while-node-offline")["sum"] == 37
            d.start("node-scheduler", "node-restarted")
            d.record("business-a", "Local registered", after=a_offset)
            recovered = d.record("business-b", "Local registered", after=b_offset)
            assert recovered["process_id"] == local_id
            assert recovered["queue_generation"] == d.record("business-b", "Local registered")["queue_generation"]
            d.forwarded(a, "business-b", "node-restart", [5, 7])
            assert d.stop(queue, kill=True) == -signal.SIGKILL
            for i in range(2):
                d.submit(a, f"pending-{i}", [i + 50])
                d.record("business-a", "business input accepted", session_id=f"pending-{i}")
            d.submit(a, "partial-fanout", [71], bucket="fan")
            full = d.record("business-a", "business input failed", session_id="partial-fanout")
            assert "1007:" in full["error"] and "task_id=" in full["error"], full
            queue = d.start("queue-process", "queue-restarted", "--config", str(run / "queue.yaml"))
            restored = [d.record("business-b", "business task executed", session_id=session)
                        for session in ("pending-0", "pending-1", "partial-fanout")]
            assert [task["sum"] for task in restored] == [50, 51, 71], restored
            assert restored[0]["completed_monotonic_raw_ns"] < restored[1]["completed_monotonic_raw_ns"] < restored[2]["completed_monotonic_raw_ns"]
            print(json.dumps({"chain": "source-pending", "completed": restored, "backpressure": full}), flush=True)
            d.forwarded(a, "business-b", "queue-restart", [19, 23])
            assert d.stop(b, kill=True) == -signal.SIGKILL
            d.business("business-b-restarted", 16)
            replacement = d.record("business-b-restarted", "Local registered")
            assert replacement["process_id"] != local_id
            assert replacement["queue_generation"] > d.record("business-b", "Local registered")["queue_generation"]
            d.forwarded(a, "business-b-restarted", "business-restart", [13, 17])
        print("Four-process E2E passed", flush=True)
    except KeyboardInterrupt:
        if not args.serve:
            raise
    finally:
        d.cleanup()
        for fifo in ("business-a.in", "business-b.in"):
            (run / fifo).unlink(missing_ok=True)
        (run / "supervisor.json").unlink(missing_ok=True)


if __name__ == "__main__":
    main()
