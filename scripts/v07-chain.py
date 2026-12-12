"""Run E2E-CHAIN-01 with real cgroup v2 telemetry and four Linux processes."""

import argparse
import csv
import hashlib
import json
import math
import mmap
import os
import pathlib
import platform
import runpy
import shutil
import signal
import subprocess
import struct
import tempfile
import time
import traceback
import uuid

shared = runpy.run_path(str(pathlib.Path(__file__).with_name("v07-e2e.py")))
Deployment, configure = shared["Deployment"], shared["configure"]
CGROUP_ROOT = pathlib.Path("/sys/fs/cgroup")
SHM = pathlib.Path("/dev/shm")
MI_B = 1024 * 1024
CPU_NEED = 0.2
MEMORY_NEED = 8 * MI_B
CPU_MAX, MEMORY_MAX = "40000 100000", str(256 * MI_B)
SHM_CONFIG = dict(SlotSize=64, SlotCount=32, BucketCount=8, RingCap=16)
ROLES = {"queue": "queue-process", "node": "node-scheduler",
         "business-1": "business-process", "business-2": "business-process"}
BUSINESSES = {"business-1": 16, "business-2": 1}
INPUT_QUEUE = "pq://v1/task-input"
NA = "N/A"
CHECKS = [f"CHECK-{i:02}" for i in range(1, 6)]


# 读取原始单调时钟纳秒值。
# 返回：原始单调时钟的纳秒值。
def raw():
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)


# 读取指定系统文件并去除首尾空白。
# 参数：path 为文件或套接字路径。
# 返回：读取指定系统文件并去除首尾空白所得的结果。
def read(path):
    return path.read_text().strip()


# 把结构化证据写入指定 JSON 文件。
# 参数：path 为文件或套接字路径；value 为待保存的结构化值。
def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


# 检查验收条件，失败时以说明终止当前流程。
# 参数：condition 为待检查的布尔条件；description 为条件失败时使用的诊断说明。
def need(condition, description):
    if not condition:
        raise RuntimeError(str(description))


# 读取目标进程的 cgroup 成员关系。
# 参数：pid 为目标进程号。
# 返回：读取目标进程的 cgroup 成员关系所得的结果。
def membership(pid):
    return read(pathlib.Path(f"/proc/{pid}/cgroup")).removeprefix("0::")


# 读取 cgroup 的 CPU 资源域配置。
# 参数：path 为文件或套接字路径。
# 返回：读取 cgroup 的 CPU 资源域配置所得的结果。
def cpu_domains(path):
    boot = read(pathlib.Path("/proc/sys/kernel/random/boot_id"))
    stat = path.stat()
    return [f"cpu:{boot}:v2:{stat.st_dev}:{stat.st_ino}"]


# 汇总 cgroup 路径及控制器信息。
# 参数：path 为文件或套接字路径。
# 返回：汇总 cgroup 路径及控制器信息所得的结果。
def describe_domain(path):
    files = ("cpu.max", "cpu.stat", "cpuset.cpus.effective", "memory.max", "memory.current",
             "cgroup.controllers", "cgroup.subtree_control")
    return {name: read(path / name) for name in files if (path / name).exists()}


# 取得可区分 PID 复用的进程身份。
# 参数：pid 为目标进程号。
# 返回：取得可区分 PID 复用的进程身份所得的结果。
def identify_process(pid):
    stat = read(pathlib.Path(f"/proc/{pid}/stat")).rsplit(")", 1)[1].split()
    return {"pid": pid, "start_ticks": int(stat[19]), "cgroup": membership(pid)}


# 检查运行目录和 cgroup 委派环境并收集启动证据。
# 参数：delegated 为委派给试验的 cgroup 路径。
# 返回：检查运行目录和 cgroup 委派环境并收集启动证据所得的结果。
def preflight(delegated):
    need(platform.system() == "Linux", platform.platform())
    go = subprocess.check_output(["go", "version"], text=True).strip()
    need("go1.24.13 linux/" in go, go)
    need(delegated.is_relative_to(CGROUP_ROOT) and delegated != CGROUP_ROOT,
         "use a dedicated delegated cgroup v2 subtree")
    fs = subprocess.check_output(["stat", "-fc", "%T", delegated], text=True).strip()
    need(fs == "cgroup2fs" and {"cpu", "memory"} <= set(read(delegated / "cgroup.controllers").split()),
         f"cpu and memory cgroup v2 controllers required at {delegated}")
    need(not read(delegated / "cgroup.procs") and os.access(delegated, os.W_OK | os.X_OK),
         f"delegated directory must be writable and have no member processes: {delegated}")
    subtree = delegated / "cgroup.subtree_control"
    disabled = {"cpu", "memory"} - set(read(subtree).split())
    if disabled:
        need(not any(path.is_dir() for path in delegated.iterdir()),
             f"use an empty dedicated delegated directory to enable {sorted(disabled)}")
        subtree.write_text(" ".join(f"+{controller}" for controller in sorted(disabled)) + "\n")
    need(os.access(SHM, os.W_OK | os.X_OK), f"POSIX SHM directory unavailable: {SHM}")
    cpu = read(pathlib.Path("/proc/cpuinfo"))
    model = next((line.split(":", 1)[1].strip() for line in cpu.splitlines()
                  if line.startswith("model name")), platform.machine())
    meminfo = dict(line.split(":", 1) for line in read(pathlib.Path("/proc/meminfo")).splitlines())
    mem = {key: int(meminfo[key].split()[0]) * 1024 for key in ("MemTotal", "MemAvailable")}
    cpus = sorted(os.sched_getaffinity(0))
    need(len(cpus) >= 2 and mem["MemAvailable"] >= 512 * MI_B, (cpus, mem))
    domains = {}
    for leaf in (delegated, CGROUP_ROOT / membership(os.getpid()).lstrip("/")):
        for path in (leaf, *leaf.parents):
            if not path.is_relative_to(CGROUP_ROOT) or str(path) in domains:
                continue
            domain = describe_domain(path)
            quota, period = domain.get("cpu.max", "max 100000").split()
            need(quota == "max" or int(quota) / int(period) >= 1, (path, domain))
            if domain.get("memory.max", "max") != "max":
                headroom = int(domain["memory.max"]) - int(domain["memory.current"])
                need(headroom >= 512 * MI_B, (path, domain))
            domains[str(path)] = domain
    git = ["git", "-c", f"safe.directory={pathlib.Path.cwd()}"]
    return {"case": "E2E-CHAIN-01", "os_release": platform.freedesktop_os_release(), "kernel": platform.release(),
            "architecture": platform.machine(), "cpu_model": model, "logical_cpus": os.cpu_count(), "allowed_cpus": cpus,
            "memory_bytes": mem, "go": go, "commit": subprocess.check_output(git + ["rev-parse", "HEAD"], text=True).strip(),
            "git_status": subprocess.check_output(git + ["status", "--short"], text=True).splitlines(),
            "cgroup_version": 2, "delegated_path": str(delegated), "ancestor_domains": domains,
            "clock": "CLOCK_MONOTONIC_RAW", "clock_unit": "ns",
            "boot_id": read(pathlib.Path("/proc/sys/kernel/random/boot_id")),
            "namespaces": clock_namespaces(os.getpid()),
            "go_env": {name: os.getenv(name) for name in ("GOMAXPROCS", "GOGC", "GOMEMLIMIT", "GODEBUG")},
            "shm_pool": SHM_CONFIG, "payload_bytes": 8, "data_backend": "memfd/MAP_SHARED",
            "requested_cpu_max": CPU_MAX, "requested_memory_max": MEMORY_MAX, "pool_capacities": BUSINESSES}


# 读取目标进程的时钟命名空间信息。
# 参数：pid 为目标进程号。
# 返回：读取目标进程的时钟命名空间信息所得的结果。
def clock_namespaces(pid):
    return {kind: os.readlink(f"/proc/{pid}/ns/{kind}") for kind in ("time", "pid")}


# 记录构建产物的版本和摘要。
# 参数：build 为各角色二进制所在目录。
# 返回：记录构建产物的版本和摘要所得的结果。
def binary_evidence(build):
    result = {}
    for role in sorted(set(ROLES.values())):
        path = build / role
        result[role] = {"sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                        "go_build_info": subprocess.check_output(["go", "version", "-m", path], text=True).splitlines()}
    return result


class ChainRound:
    # 建立一轮链路试验的运行目录与状态。
    # 参数：build 为各角色二进制所在目录；run 为本轮运行目录；evidence 为收集证据的目录或记录；parent 为父级试验目录或配置；number 为试验轮次。
    def __init__(self, build, run, evidence, parent, number, log_level="DEBUG", shared_queue=False):
        self.build, self.run, self.evidence = build, run, evidence
        self.leaf_parent = parent / run.name
        self.shared_queue = shared_queue
        self.deploy = Deployment(run, self.leaf_parent, log_level)
        self.deploy.env["PHEROMONE_CHAIN_CONTROL"] = "1"
        self.deploy.env.pop("PHEROMONE_CHAIN_QUEUE_CONFIG", None)
        if shared_queue:
            self.deploy.env["PHEROMONE_CHAIN_QUEUE_CONFIG"] = str(run / "queue.yaml")
        self.children, self.offsets, self.leaves = {}, {}, {}
        self.records, self.samples, self.previous_cpu = [], [], {}
        self.session = f"chain-{uuid.uuid4().hex}"
        self.shm_fd = None
        self.control_records = []
        self.clock_domain = clock_namespaces(os.getpid())
        self.phase = "prepare"
        self.result = {"round": number, "session_id": self.session, "run_dir": str(run),
                       "log_level": log_level, "processes": {}, "checks": {check: "PENDING" for check in CHECKS}, "gates": {}}

    # 收集各角色进程的结构化事件。
    def collect(self):
        for role in self.children:
            with (self.run / f"{role}.log").open("rb") as log:
                log.seek(self.offsets.get(role, 0))
                for line in log:
                    if not line.endswith(b"\n"):
                        break
                    self.offsets[role] = self.offsets.get(role, 0) + len(line)
                    if line.startswith(b"{"):
                        self.records.append(dict(json.loads(line), process=role))

    # 采集本轮业务进程 CPU 计数。
    def sample_cpu(self):
        if not self.leaves:
            return
        paths = {"delegated-round": self.leaf_parent, **self.leaves}
        for name, path in paths.items():
            before = raw()
            cpu_stat = read(path / "cpu.stat")
            at = (before + raw()) // 2
            usage = int(dict(line.split() for line in cpu_stat.splitlines())["usage_usec"])
            last_at, last_usage = self.previous_cpu.get(name, (at, usage))
            dt, delta = at - last_at, usage - last_usage
            self.samples.append({"phase": self.phase, "process": name, "cgroup": str(path),
                                 "monotonic_raw_ns": at, "cpu_max": read(path / "cpu.max"),
                                 "usage_usec": usage, "delta_usage_usec": delta if dt else None,
                                 "delta_ns": dt if dt else None, "cpu_used_cores": delta * 1000 / dt if dt else None,
                                 "cpu_stat": cpu_stat})
            self.previous_cpu[name] = (at, usage)

    # 按消息、进程和字段筛选已收集事件。
    # 参数：message 为结构化日志的消息名；process 为用于缩小搜索范围的进程；fields 为需要匹配或随控制消息传递的字段。
    # 返回：匹配的事件列表。
    def events(self, message, process=None, **fields):
        return [r for r in self.records if r["msg"] == message and (process is None or r["process"] == process)
                and all(r.get(key) == value for key, value in fields.items())]

    # 取得唯一符合条件的事件。
    # 参数：message 为结构化日志的消息名；process 为用于缩小搜索范围的进程；fields 为需要匹配或随控制消息传递的字段。
    # 返回：唯一匹配的记录。
    def one(self, message, process=None, **fields):
        matches = self.events(message, process, **fields)
        need(len(matches) == 1, f"expected one {message} {process} {fields}, observed {matches}")
        return matches[0]

    # 轮询条件并保留超时诊断。
    # 参数：predicate 为每次轮询执行的判定回调；description 为条件失败时使用的诊断说明。
    # 返回：轮询条件并保留超时诊断所得的结果。
    def wait(self, predicate, description):
        deadline = time.monotonic() + 8
        next_sample = 0
        while time.monotonic() < deadline:
            self.collect()
            for name, child in self.children.items():
                need(child.poll() is None, f"{name} exited with {child.returncode} while waiting for {description}")
            if raw() >= next_sample:
                self.sample_cpu()
                next_sample = raw() + 40_000_000
            value = predicate()
            if value:
                return value
            time.sleep(0.01)
        raise RuntimeError(f"{self.phase}: timed out waiting for {description}")

    # 等待指定结构化事件。
    # 参数：message 为结构化日志的消息名；process 为用于缩小搜索范围的进程；fields 为需要匹配或随控制消息传递的字段。
    # 返回：等待指定结构化事件所得的结果。
    def wait_event(self, message, process=None, **fields):
        return self.wait(lambda: next(iter(self.events(message, process, **fields)), None),
                         f"{message} {process} {fields}")

    # 把控制命令写入指定业务进程。
    # 参数：name 为角色、套接字或输出的名称；action 为要执行的控制命令；fields 为需要匹配或随控制消息传递的字段。
    def control(self, name, action, **fields):
        fields.setdefault("session_id", self.session)
        self.control_records.append(dict(timestamp_ns=raw(), process=name, action=action, **fields))
        pipe = self.children[name].stdin
        pipe.write(json.dumps(dict(action=action, **fields)) + "\n")
        pipe.flush()

    # 筛选指定进程提交的资源快照。
    # 参数：name 为角色、套接字或输出的名称；after 为只纳入此位置或时刻之后的记录；busy 为是否选取负载状态下的记录。
    # 返回：筛选指定进程提交的资源快照所得的结果。
    def snapshots(self, name, after=0, busy=False):
        """Require a fresh Local cache update also accepted by Node for this leaf."""
        process = self.result["processes"][name]
        node = {r["sampled_at_monotonic_raw_ns"]: r for r in self.events(
            "Node accepted resource snapshot", "node", process_id=process["process_id"])}
        latest = self.events("Chain cached snapshot", name)
        if not latest:
            return None
        snapshot = latest[-1]
        at = snapshot["sampled_at_monotonic_raw_ns"]
        if (at <= after or raw() - at > 150_000_000 or at not in node
                or snapshot["cpu_limit"] != 0.4 or snapshot["memory_available"] < MEMORY_NEED
                or snapshot["cpu_domains"] != process["cpu_domains"]):
            return None
        if busy:
            enough = 0.25 <= snapshot["cpu_used"] <= 0.35 and snapshot["cpu_available"] < CPU_NEED
        else:
            enough = snapshot["cpu_available"] >= CPU_NEED
        if enough and node[at]["cpu_available"] == snapshot["cpu_available"]:
            return {"local": snapshot, "node": node[at]}
        return None

    # 以给定参数启动本轮指定角色。
    # 参数：name 为角色、套接字或输出的名称；args 为命令行选项或转发给子进程的参数。
    def start(self, name, *args):
        env = {"PHEROMONE_PERF_ROLE": name, "PHEROMONE_PERF_FILE": str(self.run / f"{name}.ndjson")}
        fds = (self.shm_fd,) if name in BUSINESSES else ()
        child = self.deploy.start(ROLES[name], name, *args, env=env, pass_fds=fds)
        self.children[name] = child
        identity = identify_process(child.pid)
        namespaces = clock_namespaces(child.pid)
        need(namespaces == self.clock_domain, (namespaces, self.clock_domain))
        identity.update(process_id=f"{name}:{child.pid}", namespaces=namespaces, command=[ROLES[name], *args])
        self.result["processes"][name] = identity

    # 准备部署、执行链路并验证收集结果。
    def execute(self):
        self.prepare()
        self.begin_session()
        self.execute_chain()
        self.settle_workers()
        if self.shared_queue:
            self.validate_shared()
        else:
            self.validate()
        self.reclaim_data()

    # 生成该轮下一条会话身份。
    def begin_session(self):
        self.placeholder = f"chain-test-placeholder:{self.session}"
        for name in BUSINESSES:
            self.control(name, "begin")
        for name in BUSINESSES:
            self.wait_event("Chain session ready", name, session_id=self.session)

    # 生成配置并启动依赖进程。
    def prepare(self):
        self.leaf_parent.mkdir()
        args = argparse.Namespace(delegated_path=self.leaf_parent, child_memory_max_bytes=int(MEMORY_MAX),
                                  ack_cut=False, advanced=False, historical_source=False, recovery=False,
                                  pending_bytes=False, input_full=False, source_expired=False)
        configure(pathlib.Path.cwd(), self.run, args, cpu_quota_us=40000)
        shutil.copyfile("testsupport/chain/app.json", self.run / "app.json")
        for role in set(ROLES.values()):
            os.link(self.build / role, self.run / role)
        self.start("queue", "--config", str(self.run / "queue.yaml"))
        self.deploy.socket("queue.sock")
        self.start("node")
        self.deploy.socket("node.sock")

        self.phase = "warm"
        self.shm_fd = os.memfd_create("pheromone-chain-data", os.MFD_CLOEXEC)
        memfd = os.fstat(self.shm_fd)
        self.result["data_backend"] = "memfd/MAP_SHARED"
        self.result["shm_pool"] = dict(SHM_CONFIG, device=memfd.st_dev, inode=memfd.st_ino)
        for name, capacity in BUSINESSES.items():
            init = ("--shm-init",) if name == "business-1" else ()
            self.start(name, "--chain", "--shm-fd", str(self.shm_fd), *init, "--pool-capacity", str(capacity))
            mapped = self.wait_event("Business SHM mapped", name)
            need((mapped["device"], mapped["inode"], mapped["initialized"], mapped["config"], mapped["fd_closed"]) ==
                 (memfd.st_dev, memfd.st_ino, bool(init), SHM_CONFIG, True), mapped)
            registration = self.wait_event("Local registered", name)
            self.wait_event("Local process state", name, state="READY")
            self.wait_event("Chain pool ready", name, queue_capacity=capacity, queue_length=0, workers=1)
            process = self.result["processes"][name]
            leaf = self.leaf_parent / ("pheromone-" + registration["process_id"])
            actual = identify_process(process["pid"])
            need(CGROUP_ROOT / actual["cgroup"].lstrip("/") == leaf, actual)
            limits = describe_domain(leaf)
            need(limits["cpu.max"] == CPU_MAX and limits["memory.max"] == MEMORY_MAX, limits)
            need(read(leaf / "cgroup.procs").split() == [str(process["pid"])], "business leaf membership")
            process.update(actual, limits=limits, cpu_domains=cpu_domains(leaf),
                           process_id=registration["process_id"], queue_id=registration["queue_id"],
                           queue_generation=registration["queue_generation"], pool_capacity=capacity, workers=1,
                           shm_mapping=mapped)
            self.leaves[name] = leaf
        queues = self.deploy.raw_queue_request("LIST_TASK_OUTPUTS", {})
        self.result["registered_outputs"] = queues
        need(len(queues) == 2 and all(q["subscription_state"] == "SUBSCRIBED" and q["capacity"] == 64 for q in queues),
             f"Output subscription/size: {queues}")
        for name in BUSINESSES:
            p = self.result["processes"][name]
            need(any((q["owner_process_id"], q["pid"], q["start_ticks"], q["queue_id"], q["queue_generation"])
                     == (p["process_id"], p["pid"], p["start_ticks"], p["queue_id"], p["queue_generation"]) for q in queues), p)
        need(self.shm_names().issubset({item.name for item in SHM.iterdir()}), "active POSIX SHM objects missing")
        self.result["gates"]["warm"] = self.wait(lambda: self.ready_pair(), "both fresh caches and accepted Node snapshots")

    # 提交链路输入并等待各阶段完成。
    def execute_chain(self):
        gates = self.result["gates"]
        self.phase = "A-local"
        self.control("business-1", "submit", app_name="chain", bucket="input", key="ready", session_id=self.session, values=[10])
        self.wait_event("Chain barrier reached", "business-1", gate="a-output")
        # 先在来源进程制造 CPU 压力，验证 B 因资源条件转发。
        self.phase = "B-cpu"
        self.control("business-1", "start-load")
        started = self.wait_event("Chain CPU load started", "business-1")["monotonic_raw_ns"]
        gates["B"] = self.wait(lambda: self.ready_pair(after=started + 100_000_000, busy=True),
                               "post-load local and Node snapshots (P1 0.25–0.35 cores used; P2 eligible)")
        self.control("business-1", "release", gate="a-output")
        self.wait_event("Chain barrier reached", "business-2", gate="b-output")
        self.control("business-1", "stop-load")
        stopped = self.wait_event("Chain CPU load stopped", "business-1")["monotonic_raw_ns"]

        # 保持执行屏障并占满来源侧任务池，验证 C 因池容量转发。
        self.phase = "C-full"
        self.control("business-2", "placeholder")
        gates["placeholder"] = self.wait_event("Chain Pool.TryEnqueue", "business-2", task_id=self.placeholder,
                                               result="Accepted", queue_capacity=1, queue_length=0, queue_length_after=1)
        self.control("business-1", "inspect-pool")
        self.control("business-2", "inspect-pool")
        gates["C_pool_P1"] = self.wait_event("Chain Pool inspected", "business-1", queue_capacity=16,
                                             queue_length=0, available_slots=16)
        gates["C_pool_P2"] = self.wait_event("Chain Pool inspected", "business-2", queue_capacity=1,
                                             queue_length=1, available_slots=0)
        gates["C"] = self.wait(lambda: self.ready_pair(after=stopped + 100_000_000),
                               "post-load P1 recovery and both current Node reports")
        self.control("business-2", "release", gate="b-output")
        self.wait_event("Chain barrier reached", "business-2", gate="b-worker")
        self.wait_event("Chain Worker calculated", "business-1", func_name="C", session_id=self.session)
        # 释放屏障后检查最后一个本地任务和跨进程投递的结算。
        self.phase = "D-local-and-settle"
        self.control("business-2", "release", gate="b-worker")
        self.wait_event("Chain placeholder drained", "business-2")
        self.wait_event("Chain Worker finished", "business-1", func_name="D", session_id=self.session)
        for fn, name in (("B", "business-2"), ("C", "business-1")):
            worker = self.one("Chain Worker started", name, func_name=fn, session_id=self.session)
            self.wait_event("Local acknowledged forwarded task", name, task_id=worker["task_id"])
        self.result["settled_queues"] = self.wait(self.settled_queues, "all Input and Output slots free")
        self.sample_cpu()

    # 确认队列不存在待处理投递。
    # 返回：确认队列不存在待处理投递所得的结果。
    def settled_queues(self):
        lanes = [(INPUT_QUEUE, 1, 128)] + [(q["queue_id"], q["queue_generation"], q["capacity"])
                                        for q in self.result["registered_outputs"]]
        snapshots = [
            self.deploy.raw_queue_request("SUBSCRIBE", {"queue_id": queue_id, "queue_generation": generation,
                                                        "subscriber_id": self.session, "mode": "OBSERVER",
                                                        "event_mask": ["WRITABLE"]})
            for queue_id, generation, _ in lanes
        ]
        return snapshots if all(s["ready_count"] == 0 and s["available_slots"] == s["capacity"] == capacity
                                for s, (_, _, capacity) in zip(snapshots, lanes)) else None

    # 取得两侧业务进程符合条件的就绪快照。
    # 参数：after 为只纳入此位置或时刻之后的记录；busy 为是否选取负载状态下的记录。
    # 返回：取得两侧业务进程符合条件的就绪快照所得的结果。
    def ready_pair(self, after=0, busy=False):
        first = self.snapshots("business-1", after=after, busy=busy)
        second = self.snapshots("business-2")
        return {"business-1": first, "business-2": second} if first and second else None

    # 等待执行进程和队列回到可采样状态。
    def settle_workers(self):
        checks = {}
        counters = {}
        for name in BUSINESSES:
            self.wait_event("Chain Worker finished", name, func_name="D" if name == "business-1" else "B",
                            session_id=self.session)
            start = raw()

            # 检查空闲条件是否已经满足。
            # 返回：检查空闲条件是否已经满足所得的结果。
            def idle():
                candidates = self.events("Chain Pool inspected", name, queue_length=0, worker_busy=False,
                                         pending=0, load_running=False, session_id=self.session)
                if not candidates or candidates[-1]["monotonic_raw_ns"] < start:
                    self.control(name, "inspect-pool")
                    return None
                return candidates[-1]

            checks[name] = self.wait(idle, f"{name} idle with no Source Pending")
            counters[name] = self.wait(
                lambda: next((r for r in reversed(self.events("Chain runtime counters", name, session_id=self.session))
                              if r["monotonic_raw_ns"] >= checks[name]["monotonic_raw_ns"]), None), "settled runtime counters")
        self.result["runtime_counters"] = counters
        self.result["settled_workers"] = checks
        self.result["settled_resources"] = self.wait(self.ready_pair, "both idle business caches and Node reports")
        self.result["settled_at_ns"] = raw()

    # 列出本轮共享内存对象名称。
    # 返回：列出本轮共享内存对象名称所得的结果。
    def shm_names(self):
        control = self.run.name + "_control"
        names = {control, self.run.name + "_task_input"}
        for reg in self.events("Local registered"):
            digest = hashlib.sha256(f"/{control}\0{reg['process_id']}".encode()).hexdigest()
            names.add(f"pheromone_output_{digest}")
        return names

    # 停止本轮进程并清理共享资源。
    def close(self):
        try:
            self.deploy.cleanup()
        finally:
            for p in self.children.values():
                if p.stdin:
                    p.stdin.close()
            self.close_data()
            self.collect()
        if self.leaf_parent.exists():
            self.leaf_parent.rmdir()
        shm = self.shm_names()
        existing = {item.name for item in SHM.iterdir()}
        result = {"exit_codes": {name: child.returncode for name, child in self.children.items()},
                  "cgroup_removed": not self.leaf_parent.exists(),
                  "sockets_removed": not any((self.run / name).exists() for name in ("queue.sock", "queue.sock.shm", "node.sock")),
                  "shm_names": sorted(shm), "shm_removed": not any(s in existing or s + "_creating" in existing for s in shm),
                  "memfd_closed": self.shm_fd is None,
                  "load_starts": len(self.events("Chain CPU load started")),
                  "load_stops": len(self.events("Chain CPU load stopped"))}
        self.result["cleanup"] = result
        need(all(value == 0 for value in result["exit_codes"].values())
             and all(result[key] for key in ("cgroup_removed", "sockets_removed", "shm_removed", "memfd_closed"))
             and result["load_starts"] == result["load_stops"], result)

    # Info 模式只用控制事件核对业务结果、路由原因和结算。内部阶段由 perftrace 离线校验。
    def validate_performance(self, *, require_info=True):
        self.phase = "performance validation"
        self.collect()
        if require_info:
            need(not any(r.get("level") == "DEBUG" for r in self.records),
                 "performance binaries must honor PHEROMONE_LOG_LEVEL=INFO")
        tasks, expected = self.validate_workers()
        session = self.session
        tokens = [tasks["A"]["data_addr"], *(t["output_data_addr"] for t in tasks.values())]
        need(len(set(tokens)) == 5 and tokens[:-1] == [t["data_addr"] for t in tasks.values()], tasks)
        self.result["data"] = {}
        for bucket, token, value in zip(("input", "a_result", "b_result", "c_result", "d_result"), tokens, expected):
            actual = self.read_shm(token)
            need(actual == value, (bucket, actual, value))
            self.result["data"][bucket] = {"data_addr": token, "value": actual}
        for fn, task in tasks.items():
            task.update(dispatch="local", reason=NA)
            if fn in "BC":
                reason = "RESOURCE_INSUFFICIENT" if fn == "B" else "POOL_NO_CAPACITY"
                fields = {"dimension": "cpu"} if fn == "B" else {}
                refusal = self.one(reason, task["source"], task_id=task["task_id"], **fields)
                ack = self.one("Local acknowledged forwarded task", task["execution"], task_id=task["task_id"])
                need(ack["final_state"] == "ACKED" and ack["queue_id"] == self.result["processes"][task["execution"]]["queue_id"], ack)
                task.update(dispatch="cross-process", reason=reason, output_ack=ack)
                if fn == "B" and getattr(self, "unblocked", False):
                    need(refusal["source"] == "chain-fixture" and refusal["cpu_available"] < CPU_NEED, refusal)
                    task["cpu_snapshot_source"] = refusal["source"]
                elif fn == "B":
                    # Info 拒绝日志使用墙上时钟。用同轮负载窗口及独立 cpu.stat 取证。
                    gate = self.result["gates"]["B"][task["source"]]["local"]
                    samples = [r for r in self.samples if r["process"] == task["source"] and r["phase"] == "B-cpu"
                               and 0 <= gate["monotonic_raw_ns"] - r["monotonic_raw_ns"] < 200_000_000
                               and r["cpu_used_cores"] is not None and r["cpu_used_cores"] > 0.2]
                    need(refusal["cpu_available"] < CPU_NEED and samples, (refusal, samples))
                    task["cpu_stat_evidence"] = samples[-1]
        need(not self.events("RESOURCE_PROBE_FAILED", session_id=session)
             and not any(self.events("Local rejected forwarded task", task_id=t["task_id"]) for t in tasks.values()),
             "unexpected probe failure or forwarded rejection")
        self.result["resource_snapshots"] = {
            name: self.events("Chain cached snapshot", name) for name in BUSINESSES
        }
        submit = next(c["timestamp_ns"] for c in self.control_records if c["action"] == "submit")
        self.result["chain_elapsed_ns"] = tasks["D"]["timeline"][-1]["monotonic_raw_ns"] - submit
        self.result["checks"] = {"performance": "PASS"}

    # 确认跨进程任务确由调用进程操作共享区，ACK 与同一次领取关联。
    def validate_shared(self):
        self.validate_performance(require_info=False)
        self.phase = "shared queue operations"
        methods = ("TRY_WRITE", "RECEIVE", "RENEW_LEASE", "TRANSFER", "ACK", "REJECT")
        for method in methods:
            rejection = self.deploy.raw_queue_request(method, {}, expect_error="INVALID_ARGUMENT")
            need("requires shared Queue mapping" in rejection["error_message"], rejection)
        self.result["task_rpc_rejected"] = list(methods)
        grants = self.events("Shared Queue control descriptor attached")
        need({event["process"] for event in grants} == {*BUSINESSES, "node"}
             and len({event["epoch"] for event in grants}) == 1, grants)
        self.result["shared_descriptor_processes"] = sorted({event["process"] for event in grants})
        operations = self.events("Shared Queue operation completed")
        by_method = {}
        for record in operations:
            by_method.setdefault(record["method"], []).append(record)
        for fn, task in self.result["tasks"].items():
            tid = task["task_id"]
            writes = [r for r in by_method.get("TRY_WRITE", []) if r["result"].get("task_id") == tid]
            transfers = [r for r in by_method.get("TRANSFER", []) if r["result"].get("task_id") == tid]
            receives = [r for r in by_method.get("RECEIVE", []) if r["result"]["task"]["task_id"] == tid]
            if fn in "AD":
                need(not (writes or transfers or receives), (fn, writes, transfers, receives))
                continue
            need(len(writes) == len(transfers) == 1 and len(receives) == 2, (fn, writes, transfers, receives))
            write, transfer = writes[0], transfers[0]
            input_delivery, output_delivery = sorted(receives, key=lambda r: r["result"]["queue_id"] != INPUT_QUEUE)
            delivery_id = output_delivery["result"]["delivery_id"]
            acks = [r for r in by_method.get("ACK", []) if r["result"].get("delivery_id") == delivery_id]
            need(write["process"] == task["source"] and write["result"]["accepted"]
                 and transfer["process"] == input_delivery["process"] == "node"
                 and transfer["result"]["status"] == "COMMITTED"
                 and transfer["result"]["source_delivery_id"] == input_delivery["result"]["delivery_id"]
                 and output_delivery["process"] == task["execution"]
                 and output_delivery["result"]["task"]["target_process_id"] == task["execution_process_id"]
                 and output_delivery["result"]["task"]["data_addr"] == task["data_addr"]
                 and transfer["result"]["target_queue_id"] == output_delivery["result"]["queue_id"]
                 and len(acks) == 1 and acks[0]["process"] == task["execution"]
                 and acks[0]["result"]["final_state"] == "ACKED", (fn, write, transfer, receives, acks))
            task["transfer"] = transfer["result"]
        need({"TRY_WRITE", "TRANSFER", "RECEIVE", "ACK"} <= by_method.keys(), by_method)
        self.result["queue_backend"] = "shared-memory"
        self.result["shared_operations"] = {m: len(rows) for m, rows in by_method.items()}
        self.result["checks"]["shared_queue"] = "PASS"

    # 校验工作进程、执行顺序和数值，供两种日志级别复用。
    def validate_workers(self):
        tasks = self.result["tasks"] = {}
        session = self.session
        workers = self.events("Chain Worker started", session_id=session)
        need(sorted(r["func_name"] for r in workers) == list("ABCD")
             and len(self.events("Chain Worker finished", session_id=session)) == 4, workers)
        started = []
        for fn, src, dst in zip("ABCD", ("business-1", "business-1", "business-2", "business-1"),
                                ("business-1", "business-2", "business-1", "business-1")):
            start = self.one("Chain Worker started", dst, func_name=fn, session_id=session)
            task_id = start["task_id"]
            started.append(start)
            calculation = self.one("Chain Worker calculated", dst, task_id=task_id)
            end = self.one("Chain Worker finished", dst, task_id=task_id)
            need((calculation["input"], calculation["output"]) == (end["input"], end["output"]), end)
            ordered(start, calculation, end)
            tasks[fn] = {"task_id": task_id, "session_id": session, "data_addr": start["data_addr"],
                         "output_data_addr": end["output_data_addr"], "source": src, "execution": dst,
                         "source_process_id": self.result["processes"][src]["process_id"],
                         "execution_process_id": self.result["processes"][dst]["process_id"],
                         "input": end["input"], "output": end["output"], "execution_count": 1,
                         "timeline": [start, calculation, end]}
        ordered(*started)
        need(len({t["task_id"] for t in tasks.values()}) == 4, tasks)
        self.result["final_result"] = tasks["D"]["output"]
        expected = tuple(10 + i * 200_010_000 for i in range(5))
        need([(t["input"], t["output"]) for t in tasks.values()] == list(zip(expected, expected[1:])), tasks)
        return tasks, expected

    # 关联跨进程事件并检查链路验收条件。
    def validate(self):
        checks = self.result["checks"]
        session = self.session
        funcs = "ABCD"
        workers = self.events("Chain Worker started", session_id=session)
        self.result["counts"] = {
            "business_tasks": len(workers),
            "duplicate_executions": len(workers) - len({r["task_id"] for r in workers}),
            "local_dispatches": len(self.events("TASK_ACCEPTED", session_id=session)),
            "cpu_dispatches": len(self.events("RESOURCE_INSUFFICIENT", session_id=session, dimension="cpu")),
            "full_queue_dispatches": len(self.events("POOL_NO_CAPACITY", session_id=session)),
            "data_errors": 0,
            "transfers": len(self.events("Queue Transfer committed", "queue")),
            "output_acks": len(self.events("Queue Output acknowledged", "queue", final_state="ACKED")),
        }
        self.phase = "CHECK-01"
        tasks, expected_values = self.validate_workers()
        checks[self.phase] = "PASS"

        for fn, check in zip(funcs, ("CHECK-04", "CHECK-02", "CHECK-03", "CHECK-04")):
            self.phase = check
            task = tasks[fn]
            task_id, src, dst = task["task_id"], task["source"], task["execution"]
            source = self.one("Resource admission", src, role="source", task_id=task_id)
            need(source["error"] is None and source["sampled_at_monotonic_raw_ns"] > 0
                 and source["cpu_limit"] == 0.4 and source["memory_available"] >= MEMORY_NEED
                 and source["cpu_domains"] == self.result["processes"][src]["cpu_domains"], source)
            pools = self.events("Chain Pool.TryEnqueue", src, task_id=task_id)
            input_writes = self.events("Queue Input written", "queue", task_id=task_id)
            transfers = self.events("Queue Transfer committed", "queue", task_id=task_id)
            task.update(source_admission=source, source_pool=NA, reason=NA, task_input=NA, transfer=NA,
                        target_admission=NA, target_pool=NA, output_ack=NA)
            timeline = task["timeline"]
            timeline.append(source)
            if fn == "B":
                refusal = self.one("RESOURCE_INSUFFICIENT", src, task_id=task_id, dimension="cpu")
                need(not source["passed"] and source["dimension"] == "cpu" and not pools
                     and 0.25 <= source["cpu_used"] <= 0.35 and source["cpu_available"] < CPU_NEED
                     and math.isclose(source["cpu_used"] + source["cpu_available"], 0.4), (source, pools))
                relevant = [r for r in self.samples if r["process"] == src and r["phase"] == "B-cpu"
                            and 0 <= source["monotonic_raw_ns"] - r["monotonic_raw_ns"] < 200_000_000
                            and r["cpu_used_cores"] is not None and r["cpu_used_cores"] > 0.2]
                need(relevant, "no independent cpu.stat counter delta corroborates B's CPU refusal")
                task["cpu_stat_evidence"] = relevant[-1]
                task["reason"] = refusal["msg"]
            else:
                need(source["passed"] and source["dimension"] == "" and source["cpu_available"] >= CPU_NEED, source)
                need(len(pools) == 1, pools)
                task["source_pool"] = pools[0]
                timeline.append(pools[0])
                ordered(source, pools[0])
            if fn == "C":
                refusal = self.one("POOL_NO_CAPACITY", src, task_id=task_id)
                pool = pools[0]
                need((pool["queue_capacity"], pool["queue_length"], pool["available_slots"],
                      pool["queue_length_after"], pool["result"]) == (1, 1, 0, 1, "NoCapacity"), pool)
                ordered(self.result["gates"]["placeholder"], pool, self.one("Chain placeholder drained", src))
                task["reason"] = refusal["msg"]
            if fn in "AD":
                need(not input_writes and not transfers and pools[0]["result"] == "Accepted", task)
                need(not self.events("Node Input received", "node", task_id=task_id)
                     and not self.events("Local Output received", task_id=task_id), task)
                ordered(pools[0], timeline[0])
                task["dispatch"] = "local"
                if fn == "D":
                    checks[self.phase] = "PASS"
                continue

            need(len(input_writes) == 1 and len(transfers) == 1, (input_writes, transfers))
            write, transfer = input_writes[0], transfers[0]
            receive = self.one("Node Input received", "node", task_id=task_id)
            selected = self.one("Node target selected", "node", task_id=task_id)
            confirmed = self.one("Node Transfer confirmed", "node", task_id=task_id)
            output = self.one("Local Output received", dst, task_id=task_id)
            target = self.one("Resource admission", dst, role="target", task_id=task_id)
            enqueue = self.one("Chain Pool.TryEnqueue", dst, task_id=task_id)
            local_ack = self.one("Local Output ACK confirmed", dst, task_id=task_id)
            ack = self.one("Queue Output acknowledged", "queue", delivery_id=output["delivery_id"])
            target_info = self.result["processes"][dst]
            report = selected["target_snapshot"]
            need(write["accepted"] and write["queue_id"] == INPUT_QUEUE and write["queue_generation"] > 0
                 and write["source_process_id"] == selected["source_process_id"] == task["source_process_id"]
                 and report["process_id"] == selected["target_process_id"] == transfer["target_process_id"] == task["execution_process_id"]
                 and transfer["queue_id"] == output["queue_id"] == local_ack["queue_id"] == ack["queue_id"] == target_info["queue_id"]
                 and transfer["queue_generation"] == ack["queue_generation"] == target_info["queue_generation"]
                 and transfer["source_delivery_id"] == receive["delivery_id"]
                 and transfer["transfer_id"] == confirmed["transfer_id"]
                 and transfer["status"] == confirmed["status"] == "COMMITTED", (write, selected, transfer, confirmed, output, ack))
            need(target["passed"] and target["error"] is None and target["cpu_available"] >= CPU_NEED
                 and target["memory_available"] >= MEMORY_NEED and target["cpu_domains"] == target_info["cpu_domains"]
                 and report["cpu_available_cores"] >= CPU_NEED and report["memory_available_bytes"] >= MEMORY_NEED
                 and report["cpu_resource_domain_ids"] == target_info["cpu_domains"]
                 and enqueue["result"] == "Accepted" and ack["final_state"] == "ACKED"
                 and local_ack["delivery_id"] == output["delivery_id"], (target, report, enqueue, local_ack, ack))
            if fn == "C":
                need(report["sampled_at_monotonic_raw_ns"] >= self.result["gates"]["C"][dst]["node"]["sampled_at_monotonic_raw_ns"],
                     "Node selected P1 using a report older than its recovery gate")
            ordered(source, *pools, write, receive, selected, transfer, output, target, enqueue, ack, local_ack)
            ordered(enqueue, timeline[0])
            timeline.extend([write, receive, selected, transfer, confirmed, output, target, enqueue, ack, local_ack])
            task.update(dispatch="cross-process", task_input=write, transfer=transfer, target_admission=target,
                        target_pool=enqueue, output_ack=ack)
            checks[self.phase] = "PASS"

        self.phase = "CHECK-05"
        need(len({task["task_id"] for task in tasks.values()}) == 4, tasks)
        buckets = ("input", "a_result", "b_result", "c_result", "d_result")
        data = self.result["data"] = {}
        commits = self.events("Chain data committed")
        need(len(commits) == len(buckets), commits)
        matches = self.events("Trigger matched")
        need(len(matches) == 4, matches)
        for i, (bucket, value) in enumerate(zip(buckets, expected_values)):
            commit = self.one("Chain data committed", session_id=session, bucket=bucket)
            notify = self.one("Chain EventTriggerNotify entered", session_id=session, bucket=bucket)
            returned = self.one("Chain EventTriggerNotify returned", session_id=session, bucket=bucket)
            tokens = {x["data_addr"] for x in (commit, notify, returned)}
            need(len(tokens) == 1 and commit["values"] == [value], (commit, notify, returned))
            token = tokens.pop()
            blob = self.read_shm(token)
            need(blob == value, (token, blob))
            producer = funcs[i - 1] if i else ""
            need(commit["producer_func"] == producer and commit["producer_task_id"] == (tasks[producer]["task_id"] if i else ""),
                 commit)
            data[bucket] = {"data_addr": token, "value": value, "commit": commit, "notify": notify, "returned": returned}
            ordered(commit, notify, returned)
            if i:
                ordered(next(r for r in tasks[producer]["timeline"] if r["msg"] == "Chain Worker calculated"), commit)
                need(tasks[producer]["output_data_addr"] == token, commit)
            if i == 4:
                need(not any(r["data_addr"] == token or r["bucket"] == bucket for r in matches), matches)
                continue
            fn = funcs[i]
            task = tasks[fn]
            match = self.one("Trigger matched", task["source"], task_id=task["task_id"])
            need(match["route_path"] == "TRIGGER" and match["bucket"] == bucket and match["key"] == "ready"
                 and match["app_name"] == "chain" and match["func_name"] == fn and match["so_name"] == fn.lower() + ".so"
                 and match["trigger_name"] == "trigger_" + fn.lower() and match["source_func_name"] == producer
                 and match["source_so_name"] == (producer.lower() + ".so" if i else ""), match)
            ordered(notify, match, task["source_admission"])
            task["timeline"].extend([commit, notify, match])
            task["timeline"].sort(key=lambda r: r["monotonic_raw_ns"])
            for record in task["timeline"]:
                need(record.get("session_id", session) == session and record.get("data_addr", token) == token, record)
            need(task["data_addr"] == token, task)
        need(len({record["data_addr"] for record in data.values()}) == 5, data)
        need(not self.events("RESOURCE_PROBE_FAILED", session_id=session)
             and not self.events("Local rejected forwarded task")
             and not self.events("Queue delivery rejected"), "unexpected probe failure or forwarded rejection")
        counts = self.result["counts"]
        need(counts == {"business_tasks": 4, "duplicate_executions": 0, "local_dispatches": 2,
                        "cpu_dispatches": 1, "full_queue_dispatches": 1, "data_errors": 0,
                        "transfers": 2, "output_acks": 2}, counts)
        checks[self.phase] = "PASS"

    # 从共享池读取令牌对应的数据对象。
    # 参数：token 为共享对象引用令牌。
    # 返回：解析后的共享对象内容。
    def read_shm(self, token):
        # Independent read-only mapping, not a value echoed from producer logs.
        need(token.startswith("shm://v1/"), token)
        slot, gen, key, length, bucket = struct.unpack("<IIQII", bytes.fromhex(token.removeprefix("shm://v1/")))
        with mmap.mmap(self.shm_fd, 0, access=mmap.ACCESS_READ) as region:
            magic, version = struct.unpack_from("<IH", region, 0)
            slot_size, slot_count, bucket_count, ring_cap = struct.unpack_from("<IIII", region, 8)
            stride, slots_off, total = (struct.unpack_from("<Q", region, off)[0] for off in (24, 56, 64))
            need((magic, version, slot_size, slot_count, bucket_count, ring_cap) ==
                 (0x53484D50, 1, 64, 32, 8, 16), "invalid business SHM ABI")
            need(total == len(region) and slot < slot_count and bucket < bucket_count and length == 8, token)
            off = slots_off + slot * stride
            state, actual_gen, actual_key, actual_bucket, actual_len = struct.unpack_from("<IIQII", region, off)
            need((state, actual_gen, actual_key, actual_bucket, actual_len) == (3, gen, key, bucket, length), token)
            return struct.unpack_from("<q", region, off + 64)[0]

    # 消费本轮提交的数据并释放槽位。
    def reclaim_data(self):
        refs = [entry["data_addr"] for entry in self.result["data"].values()]
        self.control("business-1", "reclaim-data", session_id=self.session, refs=refs)
        record = self.wait_event("Chain SHM reclaimed", "business-1", session_id=self.session)
        need(record["free_slots"] == 32 and record["alloc_fail"] == 0 and
             record["ring_full"] == 0 and record["double_free"] == 0 and record["stale_refs_rejected"] == 5, record)
        with mmap.mmap(self.shm_fd, 0, access=mmap.ACCESS_READ) as region:
            stride, slots_off = (struct.unpack_from("<Q", region, off)[0] for off in (24, 56))
            for token in refs:
                slot, gen = struct.unpack_from("<II", bytes.fromhex(token.removeprefix("shm://v1/")))
                need(struct.unpack_from("<II", region, slots_off + slot * stride) == (0, (gen + 1) & 0xffffffff),
                     f"slot was not reclaimed: {token}")
        self.result["data_reclaim"] = record

    # 关闭数据共享区的访问资源。
    def close_data(self):
        if self.shm_fd is not None:
            os.close(self.shm_fd)
            self.shm_fd = None

    # 保存本轮结果和验收证据。
    def save(self):
        traces = self.evidence / "raw-traces"
        traces.mkdir()
        for file in self.run.iterdir():
            if file.suffix in {".json", ".yaml", ".log", ".ndjson"} and file.is_file():
                shutil.copyfile(file, (traces if file.suffix == ".ndjson" else self.evidence) / file.name)
        if self.samples:
            with (self.evidence / "cpu-samples.csv").open("w", newline="") as file:
                writer = csv.DictWriter(file, self.samples[0].keys())
                writer.writeheader()
                writer.writerows(self.samples)
        self.result["control"] = self.control_records
        write_json(self.evidence / "result.json", self.result)


# 按记录时间戳检查事件顺序。
# 参数：records 为用于关联或排序的跟踪记录。
def ordered(*records):
    times = [r["monotonic_raw_ns"] for r in records]
    need(times == sorted(times), [(r["msg"], r["monotonic_raw_ns"]) for r in records])


# 汇总各轮结果并写出报告。
# 参数：results 为各轮结果；rounds 为本次实验的轮数。
def write_summary(results, rounds):
    complete = [r for r in rounds if r["status"] == "PASS"]
    totals = {key: sum(r.get("counts", {}).get(key, 0) for r in complete)
              for key in ("business_tasks", "local_dispatches", "cpu_dispatches", "full_queue_dispatches",
                          "transfers", "output_acks", "duplicate_executions", "data_errors")}
    rows = []
    for r in rounds:
        tasks = r.get("tasks", {})
        rows.append({"round": r["round"], **{f"{fn}_execution": tasks.get(fn, {}).get("execution", NA) for fn in "ABCD"},
                     "B_reason": tasks.get("B", {}).get("reason", NA), "C_reason": tasks.get("C", {}).get("reason", NA),
                     "final_result": r.get("final_result", NA), "status": r["status"]})
    write_json(results / "summary.json", {"rounds": len(rounds), "succeeded": len(complete),
                                         "failed": len(rounds)-len(complete), "totals_passing_rounds": totals, "results": rows})
    with (results / "summary.csv").open("w", newline="") as file:
        writer = csv.DictWriter(file, rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


# 将操作系统信号转换为验收中断。
# 参数：signum 为操作系统信号编号；_frame 为信号分发时的 Python 栈帧。
def interrupted(signum, _frame):
    raise KeyboardInterrupt(f"signal {signum}")


# 解析链路验收参数并管理多轮运行。
# 返回：解析链路验收参数并管理多轮运行所得的结果。
def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build", type=pathlib.Path)
    parser.add_argument("--delegated-path", required=True, type=pathlib.Path)
    parser.add_argument("--results", required=True, type=pathlib.Path, help="new directory for raw evidence")
    parser.add_argument("--rounds", type=int, default=10)
    parser.add_argument("--queue-backend", choices=("shared", "rpc"), default="shared")
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    parent = args.delegated_path.resolve(strict=True)
    environment = preflight(parent)
    environment["binaries"] = binary_evidence(args.build)
    args.results.mkdir(parents=True)
    environment["run_id"] = uuid.uuid4().hex
    write_json(args.results / "environment.json", environment)
    rounds = []
    for i in range(1, args.rounds + 1):
        evidence = args.results / f"round-{i:02}"
        evidence.mkdir()
        with tempfile.TemporaryDirectory(prefix="ph-chain-", dir="/tmp") as directory:
            round_test = ChainRound(args.build, pathlib.Path(directory), evidence, parent, i,
                                    shared_queue=args.queue_backend == "shared")
            round_test.deploy.env.update(PHEROMONE_PERF_TRACE="1", PHEROMONE_PERF_CAPACITY="131072")
            round_test.result.update(run_id=environment["run_id"], chain_index=1, sample_phase="smoke")
            errors = {}
            try:
                round_test.execute()
            except Exception:
                errors[round_test.phase] = traceback.format_exc()
            finally:
                try:
                    round_test.close()
                except Exception:
                    errors["cleanup"] = traceback.format_exc()
                if "CHECK-05" in errors and "counts" in round_test.result:
                    round_test.result["counts"]["data_errors"] += 1
                round_test.result["status"] = "FAIL" if errors else "PASS"
                round_test.result["errors"] = errors
                round_test.save()
            rounds.append(round_test.result)
        write_summary(args.results, rounds)
        for message in errors.values():
            print(message, flush=True)
        print(f"Round {i}: {round_test.result['status']} ({evidence})", flush=True)
    all_pids = [record["pid"] for r in rounds for record in r["processes"].values()]
    need(len(all_pids) == len(set(all_pids)) and len({r["session_id"] for r in rounds}) == len(rounds),
         "test processes or sessions were reused")
    return 1 if any(r["status"] != "PASS" for r in rounds) else 0


if __name__ == "__main__":
    raise SystemExit(main())
