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
import threading
import time
import uuid

from v07_node_gap import NodeEventGap


# 按运行参数生成部署配置及资源配额。
# 参数：root 为工程或证据根目录；run 为本轮运行目录；args 为命令行选项或转发给子进程的参数；cpu_quota_us 为每个计费周期可用的 CPU 微秒数。
def configure(root, run, args, cpu_quota_us=400000):
    short_lease = args.ack_cut or args.advanced or args.historical_source
    group = grp.getgrgid(os.getgid()).gr_name
    for name in ("queue.yaml", "node_scheduler.yaml"):
        text = (root / "config" / name).read_text()
        text = text.replace("/tmp/pheromone-v07-e2e", str(run))
        text = text.replace("socket_group: pheromone", f"socket_group: {group}")
        text = text.replace("pheromone_v07_e2e_control", run.name + "_control")
        text = text.replace("max_client_instances: 128", "max_client_instances: 16")
        text = text.replace("request_result_cache_entries_per_client: 128", "request_result_cache_entries_per_client: 64")
        if args.delegated_path and name == "node_scheduler.yaml":
            managed = "\n".join((
                "mode: NODE_MANAGED", f"    delegated_path: {args.delegated_path}",
                "    cpu_period_us: 100000", f"    cpu_quota_us: {cpu_quota_us}",
                f"    memory_max_bytes: {args.child_memory_max_bytes}",
            ))
            text = text.replace("mode: EXTERNAL_MANAGED", managed)
        if args.recovery and name == "node_scheduler.yaml":
            text = text.replace("max_tasks: 128", "max_tasks: 3")
        if args.pending_bytes:
            if name == "node_scheduler.yaml":
                text = text.replace("max_bytes: 524288", "max_bytes: 480")
                text = text.replace("shutdown_timeout_ms: 5000", "shutdown_timeout_ms: 800")
            else:
                text = text.replace("max_payload_bytes: 4096", "max_payload_bytes: 480")
        if args.input_full and name == "queue.yaml":
            text = text.replace("capacity_slots: 128", "capacity_slots: 2")
            text = text.replace("max_inflight: 16", "max_inflight: 2")
        if args.source_expired and name == "queue.yaml":
            text = text.replace("request_result_retention_ms: 30000", "request_result_retention_ms: 1800")
        if short_lease and name == "queue.yaml":
            text = text.replace("lease_duration_ms: 3000", "lease_duration_ms: 600")
            text = text.replace("renew_interval_ms: 500", "renew_interval_ms: 150")
        (run / name).write_text(text)
    app = json.loads((root / "config" / "app.json").read_text())
    for fn in app["functions"]:
        fn["resource"]["cpu_cores"] = 0.02
    if args.advanced:
        app["functions"].append({"so_name": "unavailable.so", "func_name": "unavailable",
                                 "resource": {"cpu_cores": 1000000, "memory_mb": 8}})
        app["triggers"].append({"bucket": "blocked", "trigger_name": "blocked",
                                "primitive_type": "IMMEDIATE", "primitive": {"function": "unavailable"}})
    if args.recovery:
        for fn in ("normalize", "validate", "enrich"):
            app["triggers"].append({"bucket": "fan", "trigger_name": "fan-" + fn,
                                    "primitive_type": "IMMEDIATE", "primitive": {"function": fn}})
    (run / "app.json").write_text(json.dumps(app))


class Deployment:
    # 初始化端到端进程管理状态。
    # 参数：run 为本轮运行目录；delegated_path 为委派 cgroup 的路径。
    def __init__(self, run, delegated_path, log_level="DEBUG"):
        self.run = run
        self.delegated_path = delegated_path
        self.env = dict(os.environ, PHEROMONE_NODE_CONFIG=str(run / "node_scheduler.yaml"),
                        PHEROMONE_LOG_LEVEL=log_level, PHEROMONE_CHAIN_CONTROL="0")
        self.processes = []
        self.raw_id = uuid.uuid4().hex
        self.raw_sequence = 0
        self.batch_fd = None

    # 启动指定角色的子进程并配置环境和描述符。
    # 参数：role 为执行该阶段的角色；name 为角色、套接字或输出的名称；env 为传给子进程的环境变量；input_file 为转接到子进程标准输入的文件；pass_fds 为需要由子进程继承的文件描述符；args 为命令行选项或转发给子进程的参数。
    # 返回：启动指定角色的子进程并配置环境和描述符所得的结果。
    def start(self, role, name, *args, env=None, input_file=None, pass_fds=()):
        with (self.run / f"{name}.log").open("w") as log:
            p = subprocess.Popen(
                [str(self.run / role), *args],
                stdin=(input_file if input_file is not None else subprocess.PIPE) if role == "business-process" else subprocess.DEVNULL,
                stdout=log, stderr=subprocess.STDOUT, env=dict(self.env, **(env or {})), text=True, pass_fds=pass_fds,
            )
        self.processes.append(p)
        print(f"{name} PID={p.pid}", flush=True)
        return p

    # 轮询指定条件直到成功或超时。
    # 参数：predicate 为每次轮询执行的判定回调；description 为条件失败时使用的诊断说明。
    # 返回：轮询指定条件直到成功或超时所得的结果。
    def wait(self, predicate, description):
        end = time.monotonic() + 10
        while time.monotonic() < end:
            observed = predicate()
            if observed:
                return observed
            time.sleep(0.02)
        raise RuntimeError(f"timed out waiting for {description}")

    # 等待并返回指定 Unix 套接字地址。
    # 参数：name 为角色、套接字或输出的名称。
    def socket(self, name):
        # 探测套接字是否已开始接受连接。
        # 返回：探测套接字是否已开始接受连接所得的结果。
        def accepts_connection():
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
                try:
                    conn.connect(str(self.run / name))
                    return True
                except OSError:
                    return False
        self.wait(accepts_connection, name)

    # 查找指定进程输出的结构化日志。
    # 参数：name 为角色、套接字或输出的名称；message 为结构化日志的消息名；after 为只纳入此位置或时刻之后的记录；fields 为需要匹配或随控制消息传递的字段。
    # 返回：查找指定进程输出的结构化日志所得的结果。
    def record(self, name, message, after=0, **fields):
        path = self.run / f"{name}.log"

        # 遍历当前日志寻找匹配记录。
        # 返回：遍历当前日志寻找匹配记录所得的结果。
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

    # 启动业务进程并等待指定模式就绪。
    # 参数：name 为角色、套接字或输出的名称；capacity 为业务任务池的最大容量；serve 为是否让进程持续监听控制输入。
    # 返回：启动业务进程并等待指定模式就绪所得的结果。
    def business(self, name, capacity, serve=False):
        init = ()
        if self.batch_fd is None:
            self.batch_fd = os.memfd_create("pheromone-e2e-batches", os.MFD_CLOEXEC)
            init = ("--shm-init",)
        fifo = self.run / f"{name}.in"
        if serve:
            os.mkfifo(fifo, 0o600)
            fd = os.open(fifo, os.O_RDWR)
        try:
            child = self.start("business-process", name, "--shm-fd", str(self.batch_fd), *init,
                               "--pool-capacity", str(capacity), input_file=fd if serve else None,
                               pass_fds=(self.batch_fd,))
        finally:
            if serve:
                os.close(fd)
        self.record(name, "Local process state", state="READY")
        membership = pathlib.Path(f"/proc/{child.pid}/cgroup").read_text().strip()
        print(f"{name} {membership}", flush=True)
        if self.delegated_path:
            assert "pheromone-" + self.record(name, "Local registered")["process_id"] in membership, membership
        return child

    # 通过进程标准输入提交批次或仅存储对象。
    # 参数：child 为被管理的子进程；session 为任务链路会话标识或记录；values 为提交的批次数据或采样值集合；bucket 为接收数据的桶名；store_only 为是否只存储对象而延后发送通知。
    @staticmethod
    def submit(child, session, values, bucket="input", store_only=False):
        request = {"app_name": "ingest", "bucket": bucket, "key": "ready", "session_id": session,
                   "values": values, "store_only": store_only}
        child.stdin.write(json.dumps(request) + "\n")
        child.stdin.flush()

    # 构造并发送原始 Queue IPC 请求。
    # 参数：method 为Queue 操作名称；payload 为请求的业务字段。
    # 返回：构造并发送原始 Queue IPC 请求所得的结果。
    def raw_queue_request(self, method, payload, *, expect_error=None):
        self.raw_sequence += 1
        request = {
            "protocol_version": 1, "client_instance_id": self.raw_id, "request_sequence": self.raw_sequence,
            "request_created_monotonic_raw_ns": time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW),
            "request_id": f"{self.raw_id}:{self.raw_sequence}", "message_type": method, "payload": payload,
        }
        wire = json.dumps(request).encode()
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
            conn.settimeout(2)
            conn.connect(str(self.run / "queue.sock"))
            conn.sendall(struct.pack(">I", len(wire)) + wire)
            with conn.makefile("rb") as response:
                size = struct.unpack(">I", response.read(4))[0]
                result = json.loads(response.read(size))
        if expect_error is not None:
            assert not result["success"] and result["error_code"] == expect_error, result
            return result
        assert result["success"], result
        return result["payload"]

    # 通过 Queue 协议直接写入给定任务。
    # 参数：task 为任务标识或待处理的任务记录。
    def raw_queue_write(self, task):
        result = self.raw_queue_request("TRY_WRITE", {"queue_id": "pq://v1/task-input", "queue_generation": 1, "task": task})
        assert result["accepted"] and not result["duplicate"], result

    # 逐次提交样本并测量任务链路。
    # 参数：a 为第一个阶段或源业务进程；b 为第二个阶段或目标业务进程；samples 为样本集合或预期样本数量。
    def measure(self, a, b, samples):
        before = {proc.pid: process_usage(proc.pid) for proc in self.processes if proc.poll() is None}
        paths = [("local", b), ("forwarded", a)]
        report_log = self.run / "business-b.log"
        for name, source in paths:
            durations, rejections = [], {}
            total_start = time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)
            for i in range(samples):
                session = f"benchmark-{name}-{i}"
                start = time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)
                offset = report_log.stat().st_size
                self.submit(source, session, [i, 3])

                # 从收集结果识别本次提交的处理结果。
                # 返回：从收集结果识别本次提交的处理结果所得的结果。
                def outcome():
                    for line in report_log.read_bytes()[offset:].splitlines():
                        try:
                            record = json.loads(line)
                        except json.JSONDecodeError:
                            continue
                        if record.get("session_id") != session:
                            continue
                        if record["msg"] in ("business task executed", "Local rejected forwarded task"):
                            return record
                        if name == "local" and record["msg"] in ("RESOURCE_INSUFFICIENT", "RESOURCE_PROBE_FAILED"):
                            return record
                    return None

                result = self.wait(outcome, session)
                if result["msg"] == "business task executed":
                    assert result["sum"] == i + 3, result
                    durations.append((result["completed_monotonic_raw_ns"] - start) / 1e6)
                else:
                    reason = result.get("reason", result["msg"])
                    assert reason in ("RESOURCE_INSUFFICIENT", "RESOURCE_PROBE_FAILED"), result
                    rejections[reason] = rejections.get(reason, 0) + 1
            elapsed = (time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW) - total_start) / 1e9
            ordered = sorted(durations)
            assert ordered, f"no successful {name} sample"
            # 从有序样本计算给定位置的百分位值。
            # 参数：fraction 为目标分位比例。
            # 返回：从有序样本计算给定位置的百分位值所得的结果。
            def percentile(fraction):
                return ordered[max(0, int(len(ordered) * fraction + .9999999) - 1)]
            print(json.dumps({"benchmark": name, "attempted": samples, "samples": len(ordered),
                              "resource_refusals": rejections, "mean_ms": statistics.mean(durations),
                              "p50_ms": percentile(.50), "p95_ms": percentile(.95), "p99_ms": percentile(.99),
                              "serial_observed_tasks_per_sec": len(ordered) / elapsed}), flush=True)
        for pid, (cpu_before, rss_before) in before.items():
            cpu, rss = process_usage(pid)
            print(json.dumps({"pid": pid, "benchmark_cpu_s": cpu - cpu_before,
                              "rss_before_bytes": rss_before, "rss_after_bytes": rss}), flush=True)

    # 突发提交任务并汇总通过或背压结果。
    # 参数：source 为输入文件或来源进程；count 为任务数或样本数。
    def measure_burst(self, source, count):
        result_log = self.run / "business-b.log"
        offset = result_log.stat().st_size
        wave_size = 12
        captured = {}
        begin = time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)
        for start in range(0, count, wave_size):
            end = min(start + wave_size, count)
            sessions = [f"burst-{i}" for i in range(start, end)]
            for i, session in zip(range(start, end), sessions):
                self.submit(source, session, [i, 5])

            # 收集突发提交后的可观察状态。
            # 返回：收集突发提交后的可观察状态所得的结果。
            def collect():
                nonlocal offset
                with result_log.open("rb") as log:
                    log.seek(offset)
                    for line in log:
                        if not line.endswith(b"\n"):
                            break
                        offset += len(line)
                        record = json.loads(line)
                        session = record.get("session_id", "")
                        if record["msg"] in ("business task executed", "Local rejected forwarded task") and session.startswith("burst-"):
                            assert session not in captured, record
                            captured[session] = record
                return all(session in captured for session in sessions)

            self.wait(collect, f"burst completion to {end}")
        completed = [record for record in captured.values() if record["msg"] == "business task executed"]
        assert completed, "no burst task executed"
        end = time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)
        for i in range(count):
            record = captured[f"burst-{i}"]
            if record["msg"] == "business task executed":
                assert record["sum"] == i + 5, record
            else:
                assert record["reason"] in ("RESOURCE_INSUFFICIENT", "RESOURCE_PROBE_FAILED"), record
        task_ids = {record["task_id"] for record in completed}
        assert len(task_ids) == len(completed)
        assert len({record["task_id"] for record in captured.values()}) == count

        # 检查突发提交对应的任务是否都已确认。
        # 返回：检查突发提交对应的任务是否都已确认所得的结果。
        def all_acked():
            acks = {record.get("task_id") for line in result_log.read_text().splitlines()
                    if (record := json.loads(line))["msg"] == "Local acknowledged forwarded task"}
            return task_ids.issubset(acks)

        self.wait(all_acked, "ACK of every burst task")
        print(json.dumps({"benchmark": "cross-process-windowed", "attempted": count, "samples": len(completed), "window": wave_size,
                          "execution_tasks_per_sec": len(completed) / ((end - begin) / 1e9),
                          "unique_task_ids": count, "acknowledged": len(completed),
                          "resource_rejections": count - len(completed)}), flush=True)

    # 从来源提交数据并等待指定目标执行。
    # 参数：source 为输入文件或来源进程；target_name 为预期执行业务任务的进程名称；session 为任务链路会话标识或记录；values 为提交的批次数据或采样值集合。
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

    # 停止指定子进程并等待退出。
    # 参数：child 为被管理的子进程；kill 为是否强制终止子进程。
    # 返回：停止指定子进程并等待退出所得的结果。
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

    # 清理部署进程、套接字和共享资源。
    def cleanup(self):
        if self.batch_fd is not None:
            os.close(self.batch_fd)
            self.batch_fd = None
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
        protocol_owner = self.run / "node-contract-owner"
        if protocol_owner.exists():
            owner = protocol_owner.read_text()
            digest = hashlib.sha256(f"{control}\0{owner}".encode()).hexdigest()
            names.extend([f"/pheromone_output_{digest}", f"/pheromone_output_{digest}_creating"])
            if self.delegated_path:
                leaf = self.delegated_path / ("pheromone-" + owner)
                if leaf.exists():
                    leaf.rmdir()
        for name in names:
            (pathlib.Path("/dev/shm") / name.lstrip("/")).unlink(missing_ok=True)


# 读取指定进程用于统计的资源计数。
# 参数：pid 为目标进程号。
# 返回：读取指定进程用于统计的资源计数所得的结果。
def process_usage(pid):
    root = pathlib.Path(f"/proc/{pid}")
    stat = (root / "stat").read_text().rsplit(")", 1)[1].split()
    ticks = int(stat[11]) + int(stat[12])
    for line in (root / "status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return ticks / os.sysconf("SC_CLK_TCK"), int(line.split()[1]) * 1024
    raise RuntimeError(f"RSS unavailable for {pid}")


# 构建和启动部署并执行所选验收场景。
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("run", type=pathlib.Path)
    parser.add_argument("--recovery", action="store_true")
    parser.add_argument("--ack-cut", action="store_true")
    parser.add_argument("--delegated-path", type=pathlib.Path)
    parser.add_argument("--child-memory-max-bytes", type=int, default=1 << 30)
    parser.add_argument("--samples", type=int, default=0)
    parser.add_argument("--burst", type=int, default=0)
    parser.add_argument("--serve", action="store_true")
    parser.add_argument("--check-socket-acl", action="store_true")
    parser.add_argument("--node-contract", action="store_true")
    parser.add_argument("--node-event-gap", action="store_true")
    parser.add_argument("--source-expired", action="store_true")
    parser.add_argument("--advanced", action="store_true")
    parser.add_argument("--historical-source", action="store_true")
    parser.add_argument("--target-resource-cut", action="store_true")
    parser.add_argument("--pending-bytes", action="store_true")
    parser.add_argument("--input-full", action="store_true")
    args = parser.parse_args()
    run = args.run.absolute()
    assert sum((args.ack_cut, args.source_expired, args.target_resource_cut)) <= 1
    assert not (args.ack_cut and args.advanced)
    assert not args.target_resource_cut or (args.delegated_path and not args.historical_source)
    assert not args.node_event_gap or not (args.recovery or args.historical_source)
    configure(pathlib.Path.cwd(), run, args)
    d = Deployment(run, args.delegated_path, "INFO" if args.samples or args.burst else "DEBUG")
    # 通过信号使部署进入退出流程。
    # 参数：_signum 为触发关闭的信号编号；_frame 为信号分发时的 Python 栈帧。
    def shutdown(_signum, _frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, shutdown)
    if args.serve:
        stat = pathlib.Path("/proc/self/stat").read_text().rsplit(")", 1)[1].split()
        (run / "supervisor.json").write_text(json.dumps({"pid": os.getpid(), "start_ticks": stat[19]}))
    print(f"Evidence directory {run}", flush=True)
    proxy = None
    proxy_worker = None
    try:
        if args.ack_cut or args.source_expired or args.target_resource_cut:
            method = "ACK" if args.ack_cut else "TRY_WRITE" if args.source_expired else "RECEIVE"
            marker = run / "request-cut"
            release = run / "request-release"
            fault_env = {"PHEROMONE_CUT_QUEUE_YAML": str(run / "queue.yaml"),
                         "PHEROMONE_CUT_BEFORE_METHOD": method, "PHEROMONE_CUT_MARKER": str(marker)}
            if args.target_resource_cut:
                armed = run / "request-armed"
                fault_env.update(PHEROMONE_CUT_QUEUE_PREFIX="pq://v1/task-output/",
                                 PHEROMONE_CUT_RELEASE=str(release), PHEROMONE_CUT_ARMED=str(armed))
            queue = d.start("queue-fault-test", "queue", "-test.run=^TestQueueTransferHelper$", env=fault_env)
        else:
            queue = d.start("queue-process", "queue", "--config", str(run / "queue.yaml"))
        d.socket("queue.sock")
        # 按测试选项启动代理，用于检验 Node 在漏收队列事件后能否恢复。
        if args.node_event_gap:
            backend = run / "node-backend.yaml"
            manifest = (run / "node_scheduler.yaml").read_text()
            backend.write_text(manifest.replace("node.sock", "node-backend.sock"))
            node = d.start("node-scheduler", "node", "--config", str(backend))
            d.socket("node-backend.sock")
            proxy = NodeEventGap(run / "node.sock", run / "node-backend.sock")
            (run / "node.sock").chmod(0o600)
            proxy_worker = threading.Thread(target=proxy.serve_forever, daemon=True)
            proxy_worker.start()
        else:
            node = d.start("node-scheduler", "node")
        d.socket("node.sock")
        # 通过实际连接和文件状态检查部署套接字的访问约束。
        if args.check_socket_acl:
            for name in ("queue.sock", "node.sock"):
                denied = subprocess.run(["runuser", "-u", "nobody", "--", "python3", "-c",
                                         "import socket,sys; socket.socket(socket.AF_UNIX).connect(sys.argv[1])",
                                         str(run / name)], capture_output=True, text=True)
                assert denied.returncode != 0 and "PermissionError" in denied.stderr, denied
                print(f"OS denied nobody access to {name}", flush=True)
        a = d.business("business-a", 0, serve=args.serve)
        if args.advanced:
            d.submit(a, "no-candidate", [97])
            d.record("business-a", "business input accepted", session_id="no-candidate")
            time.sleep(1.4)
        if args.historical_source:
            existing = d.record("business-a", "Local registered")
            a_offset = (run / "business-a.log").stat().st_size
            d.submit(a, "historical-source", [137])
            d.record("business-a", "business input accepted", session_id="historical-source")
            time.sleep(.1)
            a.send_signal(signal.SIGSTOP)
            try:
                assert d.stop(node, kill=True) == -signal.SIGKILL
                node = d.start("node-scheduler", "node-historical-restart")
                d.socket("node.sock")
                b = d.business("business-b", 16, serve=args.serve)
                time.sleep(1.2)
                assert "historical-source" not in (run / "business-b.log").read_text()
            finally:
                a.send_signal(signal.SIGCONT)
            rejoined = d.record("business-a", "Local registered", after=a_offset)
            assert rejoined["process_id"] == existing["process_id"] and rejoined["queue_generation"] == existing["queue_generation"]
            historical = d.record("business-b", "business task executed", session_id="historical-source")
            assert historical["sum"] == 137
            print(json.dumps({"chain": "historical-source", "execution": historical, "source_process_id": rejoined["process_id"]}), flush=True)
        else:
            b = d.business("business-b", 16, serve=args.serve)
        if args.advanced:
            recovered = d.record("business-b", "business task executed", session_id="no-candidate")
            assert recovered["sum"] == 97
            node_log = run / "node.log"
            route = d.wait(lambda: next((line for line in node_log.read_text().splitlines()
                                        if recovered["task_id"] in line and "source_attempt=1" in line), None),
                           "1.4s Input wait while retaining original lease")
            print(json.dumps({"chain": "no-candidate-renewal", "route": route}), flush=True)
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
        if args.target_resource_cut:
            armed.touch()
            d.submit(a, "target-constraint-change", [53])
            d.wait(marker.exists, "Transfer committed and target Receive paused")
            target = d.record("business-b", "Local registered")["process_id"]
            cpu_max = args.delegated_path / ("pheromone-" + target) / "cpu.max"
            prior_quota = cpu_max.read_text()
            try:
                cpu_max.write_text("1000 100000")
                time.sleep(.3)
                release.touch()
                rejection = d.wait(lambda: next((line for line in (run / "queue.log").read_text().splitlines()
                                                if target in line and "reason_code=RESOURCE_INSUFFICIENT" in line), None),
                                   "target rejected based on changed cgroup CPU quota")
                assert "target-constraint-change" not in (run / "business-b.log").read_text()
                print(json.dumps({"chain": "target-constraint-change", "queue_log": rejection}), flush=True)
            finally:
                cpu_max.write_text(prior_quota)
                release.touch()
            time.sleep(.3)
        # 检验来源投递的租约过期后如何重新推进处理。
        if args.source_expired:
            d.submit(a, "source-expired", [112])
            d.wait(marker.exists, "Queue stopped before TryWrite")
            original = marker.read_text()
            assert d.stop(queue, kill=True) == -signal.SIGKILL
            time.sleep(1.9)
            queue = d.start("queue-process", "queue-after-try-write-cut", "--config", str(run / "queue.yaml"))
            outcome = d.record("business-a", "SUBMIT_OUTCOME_UNKNOWN", request_id=original)
            assert "REQUEST_EXPIRED" in outcome["error"], outcome
            assert "source-expired" not in (run / "business-b.log").read_text()
            print(json.dumps({"chain": "source-expired", "outcome": outcome}), flush=True)
        d.forwarded(a, "business-b", "cross-process", [11, 21, 34])
        if proxy is not None:
            previous = d.record("business-b", "Local registered")
            offset = (run / "business-b.log").stat().st_size
            with proxy.guard:
                proxy.active_process = previous["process_id"]
            b.send_signal(signal.SIGSTOP)
            try:
                dropped = d.wait(lambda: proxy.dropped, "NODE STATE_CHANGED STALE event")
            finally:
                b.send_signal(signal.SIGCONT)
            reconciled = d.record("business-b", "Local registered", after=offset)
            assert reconciled["process_id"] == previous["process_id"]
            assert reconciled["queue_generation"] == previous["queue_generation"]
            d.forwarded(a, "business-b", "node-event-gap", [29, 41])
            print(json.dumps({"chain": "node-event-gap", "dropped": dropped, "reconciled": reconciled}), flush=True)
        if args.node_contract:
            d.submit(a, "not-ready-source", [17, 25], store_only=True)
            token = d.record("business-a", "business input accepted", session_id="not-ready-source")["data_addr"]
            # Keep the zero-capacity A from being chosen for the independent
            # NOT_READY source's request after its resource report ages out.
            a.send_signal(signal.SIGSTOP)
            try:
                time.sleep(.3)
                result = subprocess.run(["python3", "scripts/v07-node-check.py", str(run), token], capture_output=True, text=True)
                (run / "node-contract.json").write_text(result.stdout)
                (run / "node-contract.stderr").write_text(result.stderr)
                if result.returncode:
                    print(result.stderr, end="", flush=True)
                    result.check_returncode()
                print(result.stdout, end="", flush=True)
            finally:
                a.send_signal(signal.SIGCONT)
        if args.samples:
            d.measure(a, b, args.samples)
        if args.burst:
            d.measure_burst(a, args.burst)
        # 重启队列相关进程，检查未完成任务和在途状态如何恢复。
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
            retired = d.wait(lambda: next((out for out in d.raw_queue_request("LIST_TASK_OUTPUTS", {})
                                          if out["owner_process_id"] == local_id and out["queue_state"] == "RETIRED"),
                                         None), "old Business B Output retirement")
            print(json.dumps({"chain": "business-output-retired", "output": retired}), flush=True)
            d.forwarded(a, "business-b-restarted", "business-restart", [13, 17])
        if args.advanced:
            c = d.business("business-c", 16)
            d.submit(a, "three-candidates", [41, 59])
            # 检查指定任务是否由目标进程执行。
            # 返回：检查指定任务是否由目标进程执行所得的结果。
            def executed_by_target():
                for target in ("business-b", "business-c"):
                    for line in (run / f"{target}.log").read_text().splitlines():
                        if '"msg":"business task executed"' in line and '"session_id":"three-candidates"' in line:
                            return json.loads(line)
                return None
            third = d.wait(executed_by_target, "forward with three independently registered business processes")
            assert third["pid"] in (b.pid, c.pid) and third["sum"] == 100
            print(json.dumps({"chain": "three-business-processes", "execution": third}), flush=True)
            assert d.stop(c, kill=True) == -signal.SIGKILL
            assert d.stop(b, kill=True) == -signal.SIGKILL
            rejector = d.business("business-b-rejector", 0)
            rejector_id = d.record("business-b-rejector", "Local registered")["process_id"]
            d.submit(a, "target-rejects", [19])
            rejected = d.wait(lambda: next((line for line in (run / "queue.log").read_text().splitlines()
                                           if rejector_id in line and "reason_code=POOL_NO_CAPACITY" in line), None),
                              "formal Local target rejected after second admission")
            assert rejector.poll() is None
            print(json.dumps({"chain": "target-rejects", "queue_log": rejected}), flush=True)
            source = d.record("business-a", "Local registered")["process_id"]
            d.submit(a, "source-normal-unregister", [181], bucket="blocked")
            d.record("business-a", "business input accepted", session_id="source-normal-unregister")
            assert d.stop(a) == 0
            settled = d.wait(lambda: next((line for line in (run / "queue.log").read_text().splitlines()
                                          if "reason_code=SOURCE_PROCESS_UNREGISTERED" in line), None),
                             "bounded settlement of normal source unregister")
            print(json.dumps({"chain": "source-normal-unregister", "source_process_id": source, "queue_log": settled}), flush=True)
            crashed_source = d.business("business-a-crashed", 0)
            d.submit(crashed_source, "source-exits-with-accepted-input", [191], bucket="blocked")
            d.record("business-a-crashed", "business input accepted", session_id="source-exits-with-accepted-input")
            assert d.stop(crashed_source, kill=True) == -signal.SIGKILL
            settled = d.wait(lambda: next((line for line in (run / "queue.log").read_text().splitlines()
                                          if "reason_code=SOURCE_PROCESS_EXITED" in line), None),
                             "terminal outcome for dead source")
            print(json.dumps({"chain": "source-exits-with-accepted-input", "queue_log": settled}), flush=True)
            lost_source = d.business("business-a-lost-pending", 0)
            lost_id = d.record("business-a-lost-pending", "Local registered")["process_id"]
            assert d.stop(queue, kill=True) == -signal.SIGKILL
            d.submit(lost_source, "source-lost-memory-pending", [211])
            d.record("business-a-lost-pending", "business input accepted", session_id="source-lost-memory-pending")
            assert d.stop(lost_source, kill=True) == -signal.SIGKILL
            queue = d.start("queue-process", "queue-after-source-exit", "--config", str(run / "queue.yaml"))
            d.socket("queue.sock")
            d.wait(lambda: any(out["owner_process_id"] == lost_id and out["queue_state"] == "RETIRED"
                               for out in d.raw_queue_request("LIST_TASK_OUTPUTS", {})), "dead source Output retirement")
            assert "source-lost-memory-pending" not in (run / "business-b-rejector.log").read_text()
            print(json.dumps({"chain": "source-lost-memory-pending", "source_process_id": lost_id}), flush=True)
        # 用小容量输入 lane 验证写满时的背压和空间释放后的恢复。
        if args.input_full:
            source = d.record("business-a", "Local registered")["process_id"]
            b.send_signal(signal.SIGSTOP)
            try:
                time.sleep(.3)
                for i in range(2):
                    session = f"fill-input-{i}"
                    d.submit(a, session, [i, 200], store_only=True)
                    token = d.record("business-a", "business input accepted", session_id=session)["data_addr"]
                    d.raw_queue_write({"task_id": uuid.uuid4().hex + ":1", "source_process_id": source,
                                       "target_process_id": "", "app_name": "ingest", "func_name": "normalize",
                                       "so_name": "normalize.so", "data_addr": token, "session_id": session})
                offset = (run / "business-a.log").stat().st_size
                d.submit(a, "input-full", [79])
                blocked = d.record("business-a", "Source Pending waiting for Task Input capacity", after=offset)
                assert blocked["request_id"], blocked
                d.record("business-a", "business input accepted", session_id="input-full")
            finally:
                b.send_signal(signal.SIGCONT)
            recovered = d.record("business-b", "business task executed", session_id="input-full")
            assert recovered["task_id"] == blocked["task_id"] and recovered["sum"] == 79, (blocked, recovered)
            d.record("business-b", "Local acknowledged forwarded task", task_id=recovered["task_id"])
            print(json.dumps({"chain": "task-input-full-writable", "queue_full": blocked, "execution": recovered}), flush=True)
        if args.pending_bytes:
            original_source = d.record("business-a", "Local registered")["process_id"]
            assert d.stop(queue, kill=True) == -signal.SIGKILL
            d.submit(a, "byte-limit-kept", [67])
            d.record("business-a", "business input accepted", session_id="byte-limit-kept")
            d.submit(a, "byte-limit-refused", [71])
            refused = d.record("business-a", "business input failed", session_id="byte-limit-refused")
            assert "1007:" in refused["error"] and "task_id=" in refused["error"], refused
            assert d.stop(a) == 0
            count = d.record("business-a", "PENDING_TASKS_REMAINING")["pending_tasks"]
            assert count == 1
            queue = d.start("queue-process", "queue-after-bounded-close", "--config", str(run / "queue.yaml"))
            d.socket("queue.sock")
            retired = d.wait(lambda: next((out for out in d.raw_queue_request("LIST_TASK_OUTPUTS", {})
                                          if out["owner_process_id"] == original_source and out["queue_state"] == "RETIRED"),
                                         None), "Output retire following normal close with Queue unavailable")
            print(json.dumps({"chain": "pending-byte-limit-and-bounded-close", "refusal": refused,
                              "pending_tasks": count, "output": retired}), flush=True)
        print("Four-process E2E passed", flush=True)
    except KeyboardInterrupt:
        if not args.serve:
            raise
    finally:
        d.cleanup()
        if proxy is not None:
            if proxy_worker is not None:
                proxy.shutdown()
                proxy_worker.join()
            proxy.server_close()
            (run / "node.sock").unlink(missing_ok=True)
        for fifo in ("business-a.in", "business-b.in"):
            (run / fifo).unlink(missing_ok=True)
        (run / "supervisor.json").unlink(missing_ok=True)


if __name__ == "__main__":
    main()
