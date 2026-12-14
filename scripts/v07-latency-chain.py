"""Run consecutive, fully settled A→B→C→D sessions in each Linux deployment."""

import argparse
import csv
import datetime
import gzip
import json
import pathlib
import runpy
import shutil
import signal
import socket
import struct
import tempfile
import traceback
import uuid

base = runpy.run_path(str(pathlib.Path(__file__).with_name("v07-chain.py")))
ChainRound, need, read, raw = (base[key] for key in ("ChainRound", "need", "read", "raw"))
write_json = base["write_json"]
BUSINESSES = base["BUSINESSES"]


# 生成 UTC 时间戳。
# 返回：格式化的 UTC 时间戳。
def utc():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


# 将源文件压缩到目标路径。
# 参数：source 为输入文件或来源进程；target 为输出文件路径或目标进程。
def compress(source, target):
    with source.open("rb") as reader, gzip.open(target, "wb", compresslevel=4) as writer:
        shutil.copyfileobj(reader, writer)


class Observer:
    """One read-only control connection for all settlement checks in a round."""

    # 连接用于监测状态的 Queue 套接字。
    # 参数：path 为文件或套接字路径。
    def __init__(self, path):
        self.socket = socket.socket(socket.AF_UNIX)
        self.socket.settimeout(2)
        self.socket.connect(str(path))
        self.file = self.socket.makefile("rb")
        self.identity = uuid.uuid4().hex
        self.sequence = 0

    # 发送 Queue 操作并返回其响应数据。
    # 参数：method 为Queue 操作名称；payload 为请求的业务字段。
    # 返回：与请求匹配的业务负载。
    def call(self, method, payload):
        self.sequence += 1
        request_id = f"{self.identity}:{self.sequence}"
        request = dict(protocol_version=1, client_instance_id=self.identity, request_sequence=self.sequence,
                       request_created_monotonic_raw_ns=raw(), request_id=request_id,
                       message_type=method, payload=payload)
        wire = json.dumps(request).encode()
        self.socket.sendall(struct.pack(">I", len(wire)) + wire)
        while True:
            size = struct.unpack(">I", self.file.read(4))[0]
            response = json.loads(self.file.read(size))
            if response["message_type"] == "RESPONSE":
                need(response["request_id"] == request_id and response["success"], response)
                return response.get("payload")

    # 关闭 Queue 客户端资源。
    def close(self):
        self.file.close()
        self.socket.close()


class LatencyRound(ChainRound):
    # 保存一轮时延测试所需的环境和模式。
    # 参数：build 为各角色二进制所在目录；run 为本轮运行目录；evidence 为收集证据的目录或记录；parent 为父级试验目录或配置；number 为试验轮次；mode 为跟踪或实验模式；capacity 为业务任务池的最大容量。
    def __init__(self, build, run, evidence, parent, number, mode, capacity, queue_backend="shared", unblocked=False, direct_readable=False, lock_wait="futex", defer_worker_logs=False, batch_trace=False, defer_diagnostics=False, root_cause_trace=False, root_cause_delay_ms=0):
        super().__init__(build, run, evidence, parent, number, log_level="INFO", shared_queue=queue_backend == "shared")
        self.result.update(queue_backend=queue_backend, unblocked=unblocked, direct_readable=direct_readable, lock_wait=lock_wait,
                           defer_worker_logs=defer_worker_logs, batch_trace=batch_trace, defer_diagnostics=defer_diagnostics,
                           root_cause_trace=root_cause_trace, root_cause_delay_ms=root_cause_delay_ms)
        self.defer_worker_logs = defer_worker_logs
        self.defer_diagnostics = defer_diagnostics
        self.diagnostic_generation = 0
        self.unblocked = unblocked
        self.deploy.env.update(PHEROMONE_CHAIN_UNBLOCKED="1" if unblocked else "0",
                               PHEROMONE_CHAIN_DIRECT_READABLE="1" if direct_readable else "0",
                               PHEROMONE_CHAIN_LOCK_TIMER="1" if lock_wait == "timer" else "0",
                               PHEROMONE_CHAIN_DEFER_WORKER_LOGS="1" if defer_worker_logs else "0",
                               PHEROMONE_PERF_BATCH="1" if batch_trace else "0",
                               PHEROMONE_DEFER_CHAIN_DIAGNOSTICS="1" if defer_diagnostics else "0",
                               PHEROMONE_ROOT_CAUSE_TRACE="1" if root_cause_trace else "0",
                               PHEROMONE_ROOT_CAUSE_DELAY_MS=str(root_cause_delay_ms))
        self.observer = None
        self.deploy.env.update(PHEROMONE_PERF_TRACE=mode, PHEROMONE_PERF_CAPACITY=str(capacity))
        self.load_counts = {"Chain CPU load started": 0, "Chain CPU load stopped": 0}

    # 采集角色进程输出的性能证据。
    def collect(self):
        prior = len(self.records)
        super().collect()
        for record in self.records[prior:]:
            message = record["msg"]
            if message in self.load_counts:
                self.load_counts[message] += 1

    # 判断压测队列是否都已经排空。
    # 返回：判断压测队列是否都已经排空所得的结果。
    def settled_queues(self):
        if self.observer is None:
            self.observer = Observer(self.run / "queue.sock")
        lanes = [(base["INPUT_QUEUE"], 1, 128)] + [(q["queue_id"], q["queue_generation"], q["capacity"])
                                                  for q in self.result["registered_outputs"]]
        snapshots = []
        for queue_id, generation, capacity in lanes:
            payload = dict(queue_id=queue_id, queue_generation=generation)
            snapshot = self.observer.call("SUBSCRIBE", dict(payload, subscriber_id="latency-controller",
                                                           mode="OBSERVER", event_mask=["QUEUE_STATE_CHANGED"]))
            self.observer.call("UNSUBSCRIBE", dict(queue_id=queue_id, subscription_id=snapshot["subscription_id"]))
            if snapshot["ready_count"] != 0 or snapshot["available_slots"] != capacity or snapshot["capacity"] != capacity:
                return None
            snapshots.append(snapshot)
        return snapshots

    # 等待部署基础设施具备开始条件。
    # 返回：等待部署基础设施具备开始条件所得的结果。
    def infra_ready(self):
        pair = self.ready_pair()
        if pair is None:
            return None
        result = {}
        for name in BUSINESSES:
            reports = {r["sampled_at_monotonic_raw_ns"]: r for r in self.events(
                "Node accepted resource snapshot", "node", process_id=self.result["processes"][name]["process_id"])}
            snapshots = self.events("Chain cached snapshot", name)
            if len(snapshots) < 3:
                return None
            evidence = []
            for snapshot in snapshots[-3:]:
                at = snapshot["sampled_at_monotonic_raw_ns"]
                report = reports.get(at)
                if (not report or snapshot["cpu_limit"] != base["CPU_LIMIT"][name] or snapshot["cpu_available"] < base["minimum_available"](name)
                        or snapshot["memory_available"] < base["MEMORY_NEED"]
                        or snapshot["cpu_domains"] != self.result["processes"][name]["cpu_domains"]
                        or report["cpu_available"] != snapshot["cpu_available"]):
                    return None
                evidence.append(dict(local=snapshot, node=report))
            if len({entry["local"]["sampled_at_monotonic_raw_ns"] for entry in evidence}) != 3:
                return None
            result[name] = evidence
        return result

    def execute_chain(self):
        if not self.unblocked:
            return super().execute_chain()
        self.phase = "unblocked-chain"
        if self.defer_diagnostics:
            self.diagnostic_generation += 1
            self.result["diagnostic_start"] = self.diagnostic_capture(signal.SIGUSR1, "Chain diagnostic capture started")
            diagnostic_start_index = len(self.records)
        self.control("business-1", "submit", app_name="chain", bucket="input", key="ready",
                     session_id=self.session, values=[10])
        if self.defer_worker_logs:
            self.wait_event("Chain terminal completed", "business-1", session_id=self.session)
        else:
            self.wait_event("Chain Worker finished", "business-1", func_name="D", session_id=self.session)
        self.result["settled_queues"] = self.wait(self.settled_queues, "all Input and Output slots free")
        self.sample_cpu()
        if self.defer_worker_logs:
            # Only after D.T25 and queue settlement: export actual worker
            # observations, then use the unchanged functional validator.
            for name, count in (("business-1", 3), ("business-2", 1)):
                def flushed():
                    records = self.events("Chain Worker evidence flushed", name, session_id=self.session)
                    if records:
                        base["need"](len(records) == 1 and records[0]["count"] == count, records)
                        return records[0]
                    self.control(name, "flush-worker-evidence")
                    return None
                self.wait(flushed, f"{name} worker evidence flushed")
        if self.defer_diagnostics:
            # The same messages are needed for acceptance, but none may have
            # been emitted between capture ACK and the post-chain flush.
            self.collect()
            deferred_messages = {
                "RESOURCE_INSUFFICIENT", "POOL_NO_CAPACITY",
                "Local admitted forwarded task", "Local acknowledged forwarded task",
                "Node transferred task", "Chain Pool.TryEnqueue", "Chain placeholder drained",
                "Chain cached snapshot", "Node accepted resource snapshot",
            }
            early = [r for r in self.records[diagnostic_start_index:] if r["msg"] in deferred_messages]
            need(not early, f"diagnostic INFO escaped timed capture: {early}")
            flushed = self.diagnostic_capture(signal.SIGUSR2, "Chain diagnostic capture flushed")
            need(all(flushed[name]["count"] > 0 for name in BUSINESSES), flushed)
            self.result["diagnostic_flush"] = flushed
        self.result["gates"]["placeholder"] = self.wait_event(
            "Chain Pool.TryEnqueue", "business-2", task_id=self.placeholder,
            result="Accepted", queue_capacity=1, queue_length=0, queue_length_after=1)
        self.wait_event("Chain placeholder drained", "business-2", task_id=self.placeholder)

    def diagnostic_capture(self, sig, message):
        for child in self.children.values():
            child.send_signal(sig)
        records = {}
        for name in self.children:
            record = self.wait_event(message, name, generation=self.diagnostic_generation)
            if sig == signal.SIGUSR2:
                need(record["dropped"] == 0 and record["write_failures"] == 0, record)
            records[name] = record
        return records

    # 运行预热及正式采样会话。
    # 参数：warmup 为正式记录前运行的预热会话数量；samples 为样本集合或预期样本数量；run_id 为用于隔离本轮任务的运行标识。
    # 返回：运行预热及正式采样会话所得的结果。
    def run_sessions(self, warmup, samples, run_id):
        self.prepare()
        self.phase = "infrastructure"
        infra = self.wait(self.infra_ready, "three distinct eligible Local/Node cache updates per business")
        self.result["infrastructure_warmup"] = infra
        persistent = {k: v for k, v in self.result.items() if k not in ("gates", "checks", "session_id")}
        write_json(self.evidence / "deployment.json", persistent)
        startup = [r for r in self.records if r["msg"] in {"Local registered", "Local process state"}]
        counts = {"warmup": {"planned": warmup, "attempted": 0, "functional_pass": 0, "failed": 0},
                  "measurement": {"planned": samples, "attempted": 0, "functional_pass": 0, "failed": 0}}
        with gzip.open(self.evidence / "sessions.ndjson.gz", "wt", compresslevel=4) as sessions, \
                gzip.open(self.evidence / "resource-samples.csv.gz", "wt", newline="", compresslevel=4) as cpu:
            fields = ["session_id", "chain_index", "sample_phase", *self.samples[0].keys()]
            cpu_writer = csv.DictWriter(cpu, fields, lineterminator="\n")
            cpu_writer.writeheader()
            # 在同一个部署内先预热再采样，每次会话独立跟踪证据和错误。
            for index in range(1, warmup + samples + 1):
                status = "warmup" if index <= warmup else "measurement"
                self.session = f"chain-{uuid.uuid4().hex}"
                self.samples = []
                self.control_records = []
                self.records = startup + [r for r in self.records if r["msg"] in {
                    "Chain cached snapshot", "Node accepted resource snapshot"}][-40:]
                self.result = dict(persistent, session_id=self.session, chain_index=index, sample_phase=status, run_id=run_id,
                                   gates={}, checks={check: "PENDING" for check in base["CHECKS"]})
                self.phase = "begin"
                counts[status]["attempted"] += 1
                fatal = False
                try:
                    self.begin_session()
                    self.execute_chain()
                    self.settle_workers()
                except (Exception, KeyboardInterrupt):
                    fatal = True
                    self.result.update(status="FAIL", failure_phase=self.phase, error=traceback.format_exc())
                else:
                    try:
                        self.validate_performance()
                        self.reclaim_data()
                        self.result["status"] = "PASS"
                        counts[status]["functional_pass"] += 1
                    except Exception:
                        fatal = True
                        self.result.update(status="FAIL", failure_phase=self.phase, error=traceback.format_exc())
                self.result["control"] = self.control_records
                payload = {key: value for key, value in self.result.items() if key not in persistent}
                sessions.write(json.dumps(payload, allow_nan=False, separators=(",", ":")) + "\n")
                cpu_writer.writerows(dict(s, session_id=self.session, chain_index=index, sample_phase=status)
                                     for s in self.samples)
                if index % 25 == 0 or index in (warmup, warmup + samples) or self.result["status"] != "PASS":
                    sessions.flush()
                    cpu.flush()
                    files = {f.name: f.stat().st_size for f in self.run.glob("*.log")}
                    print(f"Round {persistent['round']} {status} {index}/{warmup + samples} "
                          f"{self.result['status']} logs={sum(files.values())}B", flush=True)
                if self.result["status"] != "PASS":
                    counts[status]["failed"] += 1
                    print(self.result["error"], flush=True)
                if fatal:
                    break
        return counts

    # 结束压测并关闭资源。
    def close(self):
        if self.observer is not None:
            self.observer.close()
        super().close()
        self.result["cleanup"].update(load_starts=self.load_counts["Chain CPU load started"],
                                      load_stops=self.load_counts["Chain CPU load stopped"])
        need(self.result["cleanup"]["load_starts"] == self.result["cleanup"]["load_stops"] == 0,
             self.result["cleanup"])

    # 归档本轮采样证据。
    def archive(self):
        configs = self.evidence / "configs"
        traces = self.evidence / "raw-traces"
        configs.mkdir()
        traces.mkdir()
        for file in self.run.iterdir():
            if file.suffix in {".yaml", ".json"}:
                shutil.copyfile(file, configs / file.name)
            elif file.suffix in {".log", ".ndjson"}:
                compress(file, traces / (file.name + ".gz"))


# 解析压测参数并按轮次执行。
# 返回：解析压测参数并按轮次执行所得的结果。
def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build", type=pathlib.Path)
    parser.add_argument("--delegated-path", type=pathlib.Path, required=True)
    parser.add_argument("--results", type=pathlib.Path, required=True)
    parser.add_argument("--warmup", type=int, default=100)
    parser.add_argument("--samples", type=int, default=1000)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--queue-backend", choices=("shared", "rpc"), default="shared",
                        help="Queue data plane for all processes (default: shared)")
    parser.add_argument("--trace-mode", choices=("1", "main", "detail"), default="1")
    parser.add_argument("--unblocked", action="store_true", help="measure A to D with real cgroup quotas and no controller barriers")
    parser.add_argument("--direct-readable", action="store_true", help="wake shared queue consumers directly")
    parser.add_argument("--lock-wait", choices=("futex", "timer"), default="futex")
    parser.add_argument("--capacity", type=int, default=131072)
    parser.add_argument("--defer-worker-logs", action="store_true", help="export worker evidence only after chain completion")
    parser.add_argument("--defer-diagnostics", action="store_true", help="buffer selected INFO diagnostics until the chain settles")
    parser.add_argument("--batch-trace", action="store_true", help="batch adjacent trace records without moving timestamps")
    parser.add_argument("--root-cause-trace", action="store_true",
                        help="capture per-publisher previous T03, current T01/T03, TID and CPU")
    parser.add_argument("--root-cause-delay-ms", type=int, default=0,
                        help="inject a pre-T01 delay for input and c_result only (0..1000 ms)")
    args = parser.parse_args()
    if args.defer_diagnostics and not (args.unblocked and args.defer_worker_logs):
        parser.error("--defer-diagnostics requires --unblocked and --defer-worker-logs")
    if args.trace_mode == "main" and not args.unblocked:
        parser.error("--trace-mode main requires --unblocked; barrier evidence uses auxiliary stages")
    if args.defer_worker_logs and not args.unblocked:
        parser.error("--defer-worker-logs requires --unblocked")
    if args.direct_readable and args.queue_backend != "shared":
        parser.error("--direct-readable requires the shared backend")
    if not 0 <= args.root_cause_delay_ms <= 1000:
        parser.error("--root-cause-delay-ms must be between 0 and 1000")
    if args.root_cause_delay_ms and not args.root_cause_trace:
        parser.error("--root-cause-delay-ms requires --root-cause-trace")
    if args.root_cause_trace and not (
            args.trace_mode == "main" and args.unblocked and args.direct_readable and
            args.defer_worker_logs and args.defer_diagnostics and args.batch_trace):
        parser.error("--root-cause-trace requires --trace-mode main, --unblocked, --direct-readable, "
                     "--defer-worker-logs, --defer-diagnostics and --batch-trace")
    if min(args.samples, args.rounds, args.capacity) < 1 or args.warmup < 0:
        parser.error("samples, rounds and capacity must be positive and warmup nonnegative")
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, base["interrupted"])
    parent = args.delegated_path.resolve(strict=True)
    args.results.mkdir(parents=True)
    try:
        environment = base["preflight"](parent)
    except Exception:
        write_json(args.results / "preflight-failure.json", {"at": utc(), "error": traceback.format_exc()})
        raise
    environment.update(run_id=uuid.uuid4().hex, started=utc(), log_level="INFO", mode=args.trace_mode,
                       queue_backend=args.queue_backend, capacity=args.capacity, unblocked=args.unblocked,
                       direct_readable=args.direct_readable, lock_wait=args.lock_wait,
                       defer_worker_logs=args.defer_worker_logs, batch_trace=args.batch_trace, defer_diagnostics=args.defer_diagnostics,
                       root_cause_trace=args.root_cause_trace, root_cause_delay_ms=args.root_cause_delay_ms,
                       binaries=base["binary_evidence"](args.build),
                       planned=dict(warmup=args.warmup, samples=args.samples, rounds=args.rounds),
                       data_backend="memfd/MAP_SHARED", data_abi=1,
                       governors={str(p): read(p) for p in pathlib.Path("/sys/devices/system/cpu").glob(
                           "cpu[0-9]*/cpufreq/scaling_governor")}, loadavg_before=read(pathlib.Path("/proc/loadavg")))
    write_json(args.results / "environment.json", environment)
    failed = False
    # 每轮单独创建部署目录，并在退出前清理进程和归档证据。
    for number in range(1, args.rounds + 1):
        evidence = args.results / f"round-{number:02d}"
        evidence.mkdir()
        with tempfile.TemporaryDirectory(prefix="ph-lat-", dir="/tmp") as run:
            test = LatencyRound(args.build, pathlib.Path(run), evidence, parent, number, args.trace_mode,
                                args.capacity, args.queue_backend, args.unblocked, args.direct_readable, args.lock_wait,
                                args.defer_worker_logs, args.batch_trace, args.defer_diagnostics,
                                args.root_cause_trace, args.root_cause_delay_ms)
            outcome = {"started": utc(), "round": number}
            try:
                outcome["counts"] = test.run_sessions(args.warmup, args.samples, environment["run_id"])
                failed |= any(row["planned"] != row["functional_pass"] for row in outcome["counts"].values())
            except (Exception, KeyboardInterrupt):
                failed = True
                outcome["error"] = traceback.format_exc()
                print(outcome["error"], flush=True)
            finally:
                try:
                    test.close()
                except Exception:
                    outcome["cleanup_error"] = traceback.format_exc()
                    failed = True
                outcome["cleanup"] = test.result.get("cleanup")
                outcome["finished"] = utc()
                test.archive()
                write_json(evidence / "run.json", outcome)
    environment.update(finished=utc(), loadavg_after=read(pathlib.Path("/proc/loadavg")))
    write_json(args.results / "environment.json", environment)
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
