"""Build the pinned runtime in isolation and measure serial Task A."""
import argparse
import grp
import hashlib
import json
import os
from pathlib import Path
import csv
import math
import platform
import shutil
import statistics
import subprocess
import tempfile
import time
import uuid
from collections import defaultdict

BASE = "75f585086979df865b9ff794c53c7131b0330b5e"
ROOT = Path(__file__).resolve().parents[1]
CG = Path("/sys/fs/cgroup")
MAIN = "T01 T02 T03 T04 T05 T06 T21 T22 T23 T24 T25 D15.finished".split()
DETAIL = ("D02.start D02.end D02.evaluate_start D02.evaluate_end D03.enter "
          "D03.lock_request D03.lock_acquired D03.return D03.signaled").split()
PAIRS = list(zip(MAIN[:10], MAIN[1:11])) + [("T01", "T25"), ("T03", "T21")]
TRACE = dict(PHEROMONE_PERF_TRACE="detail", PHEROMONE_PERF_BATCH="1",
             PHEROMONE_PERF_ROLE="business-process", PHEROMONE_PERF_CAPACITY="16384",
             PHEROMONE_LOG_LEVEL="info", GOMAXPROCS="2")


def command(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def save(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def table(path, rows):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, dict.fromkeys(k for row in rows for k in row))
        writer.writeheader()
        writer.writerows(rows)


def preflight():
    membership = Path("/proc/self/cgroup").read_text().strip()
    if not membership.startswith("0::/") or not (CG / "cgroup.controllers").exists():
        raise RuntimeError("requires unified cgroup v2")
    leaf = CG / membership[4:]
    affinity = sorted(os.sched_getaffinity(0))
    cpus, memory = [], []
    domains = {}
    for folder in [leaf, *leaf.parents]:
        if not folder.is_relative_to(CG):
            break
        info = domains[str(folder)] = {}
        for name in ("cpu.max", "memory.max", "cgroup.controllers", "cpuset.cpus.effective"):
            path = folder / name
            info[name] = path.read_text().strip() if path.exists() else None
        if info["cpu.max"]:
            quota, period = info["cpu.max"].split()
            if quota != "max":
                cpus.append(int(quota) / int(period))
        if info["memory.max"] not in (None, "max"):
            memory.append(int(info["memory.max"]))
    mem = Path("/sys/devices/system/memory")
    block = int((mem / "block_size_bytes").read_text(), 16)
    online = sum(f.read_text().strip() == "online" for f in mem.glob("memory[0-9]*/state"))
    installed = block * online
    proc = {line.split(":")[0]: int(line.split()[1]) * 1024
            for line in Path("/proc/meminfo").read_text().splitlines()
            if line.startswith(("MemTotal:", "MemAvailable:"))}
    effective_cpu = min([len(affinity), *cpus])
    effective_mem = min([installed, *memory])
    return dict(kernel=platform.platform(), git=command("git", "rev-parse", "HEAD"),
                go=command("go", "version"), gomaxprocs=int(TRACE["GOMAXPROCS"]),
                load=os.getloadavg(), online_cpu=os.cpu_count(), affinity=affinity,
                cgroup_v2=domains, leaf=str(leaf), quota_cores=min(cpus, default=None),
                memory_max=min(memory, default=None), block_bytes=block, online_blocks=online,
                vm_bytes=installed, proc_bytes=proc, effective_cpu=effective_cpu,
                effective_bytes=effective_mem, usable_bytes=min(effective_mem, proc["MemTotal"]),
                passed=effective_cpu == 2 and effective_mem == 4 * 1024**3)


def cpu_stats(env):
    return {d: {k: int(v) for k, v in map(str.split, (Path(d) / "cpu.stat").read_text().splitlines())}
            for d in env["cgroup_v2"]}


def execute(folder, binary, env, prefix):
    trace = folder / "perftrace.jsonl"
    child_env = {k: v for k, v in os.environ.items() if not k.startswith("PHEROMONE_")}
    child_env.update(TRACE, PHEROMONE_PERF_FILE=str(trace),
                     PHEROMONE_NODE_CONFIG=str(folder / "node_scheduler.yaml"))
    before = cpu_stats(env)
    fd = os.memfd_create(prefix)
    try:
        inode = os.fstat(fd).st_ino
        with (folder / "business-process.log").open("wb") as log:
            process = subprocess.Popen([binary, "--inproc-a", prefix, "--shm-fd", str(fd),
                                        "--shm-init", "--pool-capacity", "16"],
                                       cwd=folder, stdout=log, stderr=subprocess.STDOUT,
                                       env=child_env, pass_fds=(fd,))
            try:
                deadline = time.monotonic() + 120
                while True:
                    pid, status, usage = os.wait4(process.pid, os.WNOHANG)
                    if pid:
                        process.returncode = os.waitstatus_to_exitcode(status)
                        break
                    if time.monotonic() >= deadline:
                        raise TimeoutError(prefix)
                    time.sleep(0.01)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()
    finally:
        os.close(fd)
    after = cpu_stats(env)
    delta = {d: {k: v - before[d][k] for k, v in counters.items() if k in before[d]}
             for d, counters in after.items()}
    return dict(pid=process.pid, exit=process.returncode, shm_inode=inode,
                user_s=usage.ru_utime, system_s=usage.ru_stime, peak_rss_kib=usage.ru_maxrss,
                cpu_stat_before=before, cpu_stat_delta=delta)


def distribution(values):
    xs = sorted(values)
    if not xs:
        return {}
    return dict(n=len(xs), mean=statistics.fmean(xs), min=xs[0], max=xs[-1],
                **{f"p{p}": xs[math.ceil(p * len(xs) / 100) - 1] for p in (50, 95, 99)})


def sample(number, index, log, events, seen):
    errors = []
    row = dict(round=number, phase="warmup" if index <= 50 else "formal",
               index=index if index <= 50 else index - 50, **log)
    by = defaultdict(list)
    for event in events:
        stage = event["stage"]
        if stage in MAIN[:4] and event.get("data_addr") != log["input_ref"]:
            continue
        by[stage].append(event)
    task = by["T05"][0]["task_id"] if by["T05"] else ""
    if not task or task in seen or (log["task_id"] and task != log["task_id"]):
        errors.append("task identity")
    seen.add(task)
    row["task_id"] = task
    for stage in MAIN + DETAIL:
        if len(by[stage]) != 1:
            errors.append(f"{stage} count={len(by[stage])}")
            continue
        e = by[stage][0]
        if stage not in MAIN[:4] and e.get("task_id") != task:
            errors.append(stage + " TaskID")
        if e.get("data_addr") != log["output_ref" if stage == "T25" else "input_ref"]:
            errors.append(stage + " reference")
        row[stage] = e["timestamp_ns"]
    row["passed"] = len(by["T06"]) == 1 and by["T06"][0]["result"] == "passed"
    if not row["passed"] or log["cpu_available"] < 1.8 or log["memory_available"] < 8 << 20:
        errors.append("admission " + str([(e.get("result"), e.get("reason_code")) for e in by["T06"]]))
    if log["error"] or log["probe_error"] or by["T07"]:
        errors.append("runtime")
    row["admission"] = by["T06"][0].get("result") if by["T06"] else None
    row["reason"] = by["T06"][0].get("reason_code") if by["T06"] else None
    row["enqueued"] = len(by["T21"])
    row["executions"] = len(by["T22"])
    row["output_ok"] = log["value"] == 200010010 and log["size"] == 8
    if not row["output_ok"]:
        errors.append("output")
    stats = row.pop("stats")
    row.update(stats)
    if log["released"] != 2 or stats["FreeSlots"] != 32 or any(
            stats[k] for k in ("AllocFail", "RingFull", "DoubleFree")):
        errors.append("SHM")
    if not all(row.get(s) for s in MAIN + DETAIL):
        errors.append("incomplete trace")
    times = [row.get(stage) for stage in MAIN if row.get(stage)]
    if times != sorted(times):
        errors.append("timestamp order")
    else:
        # A rejected attempt still has real timings through T06.
        for a, b in PAIRS:
            if row.get(a) and row.get(b):
                row[f"{a}_{b}_ms"] = (row[b] - row[a]) / 1e6
    row.update(valid=not errors, problems=" | ".join(errors))
    return row


ROLES = ("queue-process", "node-scheduler", "business-process")


def build(tmp):
    for name in ("queue.yaml", "node_scheduler.yaml"):
        (tmp / "config").mkdir(exist_ok=True)
        shutil.copy(ROOT / "config" / name, tmp / "config")
    app = json.loads((ROOT / "testsupport/chain/app.json").read_text())
    for key in ("functions", "triggers"):
        app[key] = app[key][:1]
    app["functions"][0]["resource"]["cpu_cores"] = 1.8
    if app != json.loads((ROOT / "testsupport/inproc-a/app.json").read_text()):
        raise ValueError("Task A configuration mismatch")
    save(tmp / "app.json", app)
    subprocess.run(["go", "build", "-o", str(tmp) + "/", *("./cmd/" + r for r in ROLES)],
                   cwd=ROOT, check=True)
    return {r: hashlib.sha256((tmp / r).read_bytes()).hexdigest() for r in ROLES}


def environment():
    e = preflight()
    e.update(branch=command("git", "branch", "--show-current"), nproc=int(command("nproc")), status=Path("/proc/self/status").read_text(),
             membership=Path("/proc/self/cgroup").read_text(), meminfo=Path("/proc/meminfo").read_text())
    e["passed"] &= e["nproc"] == e["online_cpu"] == 2 and e["vm_bytes"] == 4 << 30
    return e


def deploy(tmp, folder, env, prefix):
    configs = folder / "configs"
    configs.mkdir()
    shutil.copy(tmp / "app.json", configs)
    children, deployment = [], {}
    with tempfile.TemporaryDirectory(prefix="pa-") as work:
        control = Path("/dev/shm") / (Path(work).name + "_control")
        for name in ("queue.yaml", "node_scheduler.yaml"):
            text = (tmp / "config" / name).read_text().replace("/tmp/pheromone-v07-e2e", work)
            text = text.replace("pheromone_v07_e2e_control", control.name)
            text = text.replace("socket_group: pheromone", "socket_group: " + grp.getgrgid(os.getgid()).gr_name)
            (configs / name).write_text(text)
        try:
            for role, name, sock in zip(ROLES, ("queue.yaml", "node_scheduler.yaml"), ("queue.sock", "node.sock")):
                with (folder / (role + ".log")).open("wb") as log:
                    proc = subprocess.Popen([tmp / role, "--config", configs / name], cwd=work,
                                            stdout=log, stderr=subprocess.STDOUT,
                                            env=dict({k: v for k, v in os.environ.items() if not k.startswith("PHEROMONE_")}, PHEROMONE_NODE_CONFIG=str(configs / "node_scheduler.yaml")))
                children.append((role, proc))
                deployment[role] = dict(pid=proc.pid)
                deadline = time.monotonic() + 10
                while not (Path(work) / sock).is_socket():
                    if proc.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError(role + " startup failed")
                    time.sleep(.01)
            # Existing launcher expects node_scheduler.yaml alongside its log.
            os.link(configs / "node_scheduler.yaml", folder / "node_scheduler.yaml")
            os.link(configs / "app.json", folder / "app.json")
            process = execute(folder, tmp / ROLES[2], env, prefix)
            deployment[ROLES[2]] = process
            if any(p.poll() is not None for _, p in children):
                raise RuntimeError("control process exited early")
        finally:
            for role, proc in reversed(children):
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                deployment[role]["exit"] = proc.returncode
            save(folder / "deployment.json", deployment)
            control.unlink(missing_ok=True)
            control.with_name(Path(work).name + "_task_input").unlink(missing_ok=True)
    return process, all(deployment[r]["exit"] == 0 for r in ROLES[:2])


def analyze(folder, prefix, number, process, seen, smoke):
    logs = [json.loads(line) for line in (folder / "business-process.log").read_text().splitlines()
            if line.startswith("{")]
    samples = [e for e in logs if e["msg"] == "sample"]
    pre = [e for e in logs if e["msg"] == "preflight"]
    for snapshot in pre:
        snapshot["phase"] = "preflight"
    trace = folder / "perftrace.jsonl"
    records = [json.loads(line) for line in trace.read_text().splitlines()]
    meta, = [e for e in records if e["stage"] == "meta"]
    events = defaultdict(list)
    for e in records:
        if "session_id" in e:
            events[e["session_id"]].append(e)
    expected = [f"{prefix}-{i:03}" for i in range(1, 4 if smoke else 151)]
    rows = []
    for i, log in enumerate(samples, 1):
        batch = events[log["session_id"]]
        row = sample(number, i, log, batch, seen)
        if smoke:
            row["phase"] = "smoke"
        row["probe_status"] = "error" if log["probe_error"] else "ok"
        admission = next((e for e in batch if e["stage"] == "T06"), {})
        if (log["pid"] != process["pid"] or not log["task_id"] or not log["snapshot_ns"]
                or admission.get("value") != log["snapshot_ns"] or admission.get("number") != log["cpu_available"]
                or any(e.get("func_name") != "A" for e in batch if e["stage"] in MAIN[3:11])
                or any(e["stage"] in CROSS for e in batch)
                or any(sum(e["stage"] == stage for e in batch) != 1 for stage in MAIN[3:11])
                or any(e["data_addr"] not in (log["input_ref"], log["output_ref"])
                       for e in batch if e["stage"] in MAIN[:3])):
            row.update(valid=False, problems=row["problems"] + " | identity, route or snapshot mismatch")
        rows.append(row)
    checks = dict(sessions=[s["session_id"] for s in samples] == expected and set(events) == set(expected),
                  pid=meta["pid"] == process["pid"] and all(e["process_id"] == meta["process_id"] for e in records),
                  trace=meta["clock"] == "CLOCK_MONOTONIC_RAW" and meta["mode"] == "detail"
                  and meta["recorded"] == len(records)-1 and not meta["dropped"] and not meta["clock_errors"],
                  local=not any(e["stage"] in CROSS for e in records),
                  runtime=process["exit"] == 0 and meta["gomaxprocs"] == 2,
                  snapshots=len(pre) >= 3 and all(e["cpu_available"] >= 1.8 for e in pre[-3:])
                  and len({e["snapshot_ns"] for e in pre[-3:]}) == 3,
                  serial=all(a.get("D15.finished", 0) < b.get("T01", 0) for a, b in zip(rows, rows[1:])),
                  samples=all(r["valid"] for r in rows))
    table(folder / "task-a-latency.csv", rows)
    keys = "phase session_id task_id pid snapshot_ns cpu_available cpu_used memory_available probe_status probe_error admission reason".split()
    table(folder / "resource-samples.csv", [{k: r.get(k) for k in keys} for r in pre + rows])
    (folder / "sessions.ndjson").write_text("".join(json.dumps(r)+"\n" for r in rows))
    save(folder / "invalid-samples.json", [r for r in rows if not r["valid"]])
    save(folder / "summary.json", list(stats(number, rows)))
    return rows, checks


CROSS = {f"T{i:02}" for i in range(7, 21)}


def stats(label, rows):
    formal = [r for r in rows if r["phase"] == "formal" and r["valid"]]
    for a, b in PAIRS:
        values = [r[f"{a}_{b}_ms"] for r in formal]
        if values:
            d = distribution(values)
            sd = statistics.pstdev(values)
            yield dict(round=label, stage=a+"-"+b, **d, stddev=sd, cv=sd/d["mean"] if d["mean"] else None)


def report(run, rounds, rows, passed):
    out = run / "summary"
    out.mkdir()
    results = [s for i in [*range(1, len(rounds)+1), "combined"]
               for s in stats(i, [r for r in rows if i == "combined" or r["round"] == i])]
    save(out / "summary.json", dict(passed=passed, rounds=rounds, latency_ms=results))
    save(out / "invalid-samples.json", dict(samples=[r for r in rows if not r["valid"]],
                                          failed_rounds=[r for r in rounds if not r["passed"]]))
    table(out / "summary.csv", results)
    table(out / "comparison.csv", [s for s in results if s["stage"] == "T01-T25"])
    lines = ["# Task A · " + ("PASS" if passed else "FAIL"), "", f"基线 {BASE}",
             "仅统计有效正式样本。单位 ms，标准差按总体计算，CV 为比值。最近秩法下每轮 P99 仅为第 99 项，尾部分辨率有限。",
             "失败轮次及原因见 invalid-samples.json。", ""]
    for r in rounds:
        batch = [x for x in rows if x["round"] == r["round"]]
        lines.append(f"- 第 {r['round']} 轮通过状态 {r['passed']}，准入通过 {sum(x['passed'] for x in batch)}/{len(batch)}，有效正式样本 {sum(x['valid'] and x['phase']=='formal' for x in batch)}")
    if results:
        lines += ["", "|"+"|".join(results[0])+"|", "|"+ " --- |"*len(results[0])]
        for s in results:
            lines.append("|"+"|".join(f"{v:.7g}" if isinstance(v,float) else str(v) for v in s.values())+"|")
    (out / "report.md").write_text("\n".join(lines)+"\n")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--smoke", action="store_true")
    smoke = parser.parse_args().smoke
    os.chdir(ROOT)
    subprocess.run(["git", "diff", "--exit-code", BASE, "--", "api", "internal", "shm",
                    "cmd/business-process/chain_linux.go", "cmd/node-scheduler", "cmd/queue-process",
                    "testsupport/chain"], check=True)
    os.environ["GOMAXPROCS"] = "2"
    name = ("smoke-" if smoke else "formal-") + time.strftime("%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:8]
    run = ROOT / "test-results/inproc-a-2c4g-1800m" / name
    run.mkdir(parents=True)
    print(run, flush=True)
    rounds, rows, seen, processes = [], [], set(), []
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        hashes = build(tmp)
        for i in range(1, 2 if smoke else 4):
            folder = run / f"round-{i:02}"
            folder.mkdir()
            env = environment()
            save(folder / "environment.json", env)
            if i == 1:
                save(run / "environment.json", env)
            info = dict(round=i, baseline=BASE, branch=command("git", "branch", "--show-current"), head=env["git"], binaries=hashes, workers=1, pool=16,
                        warmup=0 if smoke else 50, formal=0 if smoke else 100, smoke=3 if smoke else 0,
                        trace=TRACE, passed=False)
            rounds.append(info)
            save(folder / "run.json", info)
            if not env["passed"]:
                info["error"] = "VM quota mismatch"
                save(folder / "run.json", info)
                break
            try:
                prefix = name + "-" + str(i)
                process, controls = deploy(tmp, folder, env, prefix)
                processes.append(process)
                batch, checks = analyze(folder, prefix, i, process, seen, smoke)
                rows.extend(batch)
                checks["controls"] = controls
                checks["fresh"] = all(len({p[k] for p in processes}) == i for k in ("pid", "shm_inode"))
                info.update(checks=checks, passed=all(checks.values()))
            except Exception as exc:
                info["error"] = repr(exc)
            save(folder / "run.json", info)
            print(i, info.get("checks", info.get("error")), flush=True)
    passed = all(r["passed"] for r in rounds)
    report(run, rounds, rows, passed)
    return int(not passed)


if __name__ == "__main__":
    raise SystemExit(main())
