#!/usr/bin/env python3
"""Fixed three-round, single-worker Task A baseline on Linux."""
import argparse
import csv
import hashlib
import json
import math
import os
import platform
import shutil
import statistics
import subprocess
import tempfile
import time
import traceback
import uuid
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CG = Path("/sys/fs/cgroup")
MAIN = "T01 T02 T03 T04 T05 T06 T21 T22 T23 T24 T25 D15.finished".split()
DETAIL = ("D02.start D02.end D02.evaluate_start D02.evaluate_end D03.enter "
          "D03.lock_request D03.lock_acquired D03.return D03.signaled").split()
PAIRS = list(zip(MAIN[:10], MAIN[1:11])) + [("T01", MAIN[10]), ("T01", MAIN[11])]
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


def summarize(rows):
    formal = [r for r in rows if r["phase"] == "formal"]
    stages = {}
    for a, b in PAIRS:
        key = f"{a}_{b}_us"
        stages[key] = distribution(r[key] for r in formal if key in r)
    return dict(warmup_ok=sum(r["valid"] for r in rows if r["phase"] == "warmup"),
                formal_ok=sum(r["valid"] for r in formal), latency_us=stages,
                admission_rate=sum(r["passed"] for r in rows) / len(rows) if rows else None,
                resources={k: distribution(r[k] for r in rows if r.get("snapshot_ns"))
                           for k in ("cpu_available", "cpu_used", "memory_available")})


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
                row[f"{a}_{b}_us"] = (row[b] - row[a]) / 1000
    row.update(valid=not errors, problems=" | ".join(errors))
    return row


def analyze(folder, prefix, number, process, seen):
    logs = [json.loads(line) for line in (folder / "business-process.log").read_text().splitlines()
            if line.startswith("{")]
    records = [json.loads(line) for line in (folder / "perftrace.jsonl").read_text().splitlines()]
    meta, = [e for e in records if e["stage"] == "meta"]
    events = defaultdict(list)
    for e in records:
        if "session_id" in e:
            events[e["session_id"]].append(e)
    samples = [e for e in logs if e["msg"] == "sample"]
    indexed = {e["session_id"]: e for e in samples}
    expected = [f"{prefix}-{i:03}" for i in range(1, 151)]
    rows = [sample(number, i, indexed[s], events[s], seen)
            for i, s in enumerate(expected, 1) if s in indexed]
    table(folder / "samples.csv", rows)
    summary = summarize(rows)
    runtime = [e for e in logs if e["msg"] in ("ready", "finished")]
    summary.update(process=process, runtime=runtime, trace=meta)
    checks = dict(exit_ok=process["exit"] == 0, sessions=len(samples) == 150 and
                  set(expected) == set(indexed) == set(events),
                  same_process=meta["pid"] == process["pid"] and
                  all(e.get("process_id") == meta["process_id"] for e in records) and
                  all(e["pid"] == process["pid"] for e in samples),
                  trace_ok=meta["clock"] == "CLOCK_MONOTONIC_RAW" and meta["mode"] == "detail"
                  and meta["recorded"] == len(records)-1 and not meta["dropped"] and not meta["clock_errors"],
                  runtime_ok=len(runtime) == 2 and meta["gomaxprocs"] == 2,
                  warmup=summary["warmup_ok"] == 50, formal=summary["formal_ok"] == 100)
    checks["serial"] = all(prev.get("D15.finished", prev.get("T06", 0)) < cur.get("T01", 0)
                           for prev, cur in zip(rows, rows[1:]))
    checks["passed"] = all(checks.values())
    checks.update(duplicates=sum(max(0, r["executions"]-1) for r in rows),
                  missing=sum(max(0, r["enqueued"]-r["executions"]) for r in rows),
                  unexecuted=150-sum(bool(r["executions"]) for r in rows),
                  rejected=sum(r["admission"] == "insufficient" for r in rows),
                  cpu_rejected=sum(r["reason"] == "cpu" for r in rows),
                  snapshot_count=len({r["snapshot_ns"] for r in rows if r["snapshot_ns"]}),
                  output_failures=sum(not r["output_ok"] for r in rows if r["executions"]),
                  released=sum(r["released"] for r in rows),
                  shm_final=samples[-1]["stats"] if samples else None,
                  failures={r["session_id"]: r["problems"] for r in rows if not r["valid"]})
    summary["checks"] = checks
    save(folder / "checks.json", checks)
    save(folder / "summary.json", summary)
    return rows, summary


def report(run, manifest, summaries, rows):
    merged = summarize(rows)
    passed = len(summaries) == 3 and all(s["checks"]["passed"] for s in summaries) and (
        len({s["process"]["pid"] for s in summaries}) == 3 and
        len({s["process"]["shm_inode"] for s in summaries}) == 3)
    manifest["status"] = "PASS" if passed else "FAIL"
    save(run / "manifest.json", manifest)
    save(run / "aggregate.json", dict(status=manifest["status"], rounds=summaries, combined=merged))
    lines = ["# 进程内 Task A 基线", "", "|项目|值|", "|---|---|",
             f"|结论|{manifest['status']}|", f"|HEAD|{manifest['git']}|",
             "|VM 目标|2 vCPU / 4 GiB，逐轮预检见 preflight.json|",
             "|Task A|1800m / 8 MiB，10 → 200010010，8 字节|",
             "|执行|每轮一个进程、一个 Worker、池容量 16，预热 50，正式 100|",
             "|跟踪|detail，batch=1，CLOCK_MONOTONIC_RAW，nearest-rank|",
             "|统计|各阶段按正式样本实际起止打点统计，准入和资源覆盖预热与正式阶段|",
             "", "|轮次|PID|预热成功|正式成功|准入率|用户/系统 CPU 秒|峰值 RSS KiB|回收对象|异常样本|",
             "|---|---|---|---|---|---|---|---|---|"]
    for i, s in enumerate(summaries, 1):
        p, c = s["process"], s["checks"]
        lines.append(f"|{i}|{p['pid']}|{s['warmup_ok']}|{s['formal_ok']}|{s['admission_rate']}|"
                     f"{p['user_s']} / {p['system_s']}|{p['peak_rss_kib']}|{c['released']}|{len(c['failures'])}|")
    lines += ["", "|轮次|CPU 拒绝|队列丢失|重复|输出错误|快照数|可用核均值|可用内存均值 B|空闲槽|",
              "|---|---|---|---|---|---|---|---|---|"]
    for i, s in enumerate(summaries, 1):
        c, res = s["checks"], s["resources"]
        lines.append(f"|{i}|{c['cpu_rejected']}|{c['missing']}|{c['duplicates']}|{c['output_failures']}|"
                     f"{c['snapshot_count']}|{res['cpu_available'].get('mean')}|"
                     f"{res['memory_available'].get('mean')}|{(c['shm_final'] or {}).get('FreeSlots')}|")
    lines += ["", "|轮次|阶段 µs|N|Mean|Min|Max|P50|P95|P99|", "|---|---|---|---|---|---|---|---|---|"]
    output = []
    for name, s in [*enumerate(summaries, 1), ("combined", merged)]:
        for stage, values in s["latency_us"].items():
            output.append(dict(round=name, stage=stage, **values))
            cells = [str(values.get(k, "—")) for k in ("n", "mean", "min", "max", "p50", "p95", "p99")]
            lines.append(f"|{name}|{stage}|" + "|".join(cells) + "|")
    table(run / "aggregate.csv", output)
    if not passed:
        lines += ["", "验收失败。资源不足的请求止于 T06，未产生的时延留空。合并统计中的 N 为各阶段实测数，未补样。详见 manifest.json、各轮 checks.json 和进程日志。"]
    (run / "REPORT.md").write_text("\n".join(lines) + "\n")
    return passed


def main():
    parser = argparse.ArgumentParser()
    for key, value in dict(warmup=50, samples=100, rounds=3).items():
        parser.add_argument("--" + key, type=int, choices=[value], default=value)
    args = parser.parse_args()
    os.chdir(ROOT)
    run = ROOT / "test-results/inproc-a" / (time.strftime("%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:8])
    run.mkdir(parents=True)
    print(run, flush=True)
    # The VM provisions this user-owned Go toolchain outside PATH.
    if not shutil.which("go"):
        cache = Path("/tmp/pheromone-go12413")
        tool = cache / "golang.org/toolchain@v0.0.1-go1.24.13.linux-amd64/bin/go"
        if (tool.is_file() and tool.resolve() == tool and
                all(f.stat().st_uid == os.getuid() and not f.stat().st_mode & 0o022
                    for f in (tool, *tool.parents[:4]))):
            os.environ["PATH"] = str(tool.parent) + os.pathsep + os.environ["PATH"]
    manifest = dict(git=command("git", "rev-parse", "HEAD"), worktree=command("git", "status", "--short"),
                    parameters=vars(args), trace=TRACE, workers=1, pool=16, cpu=1.8, memory_mib=8,
                    target=dict(cpu=2, bytes=4 << 30), rounds=[], status="FAIL")
    summaries, rows, seen = [], [], set()
    try:
        with tempfile.TemporaryDirectory() as tmp:
            binary = Path(tmp) / "business-process"
            manifest["go"] = command("go", "version")
            subprocess.run(["go", "build", "-o", binary, "./cmd/business-process"], check=True)
            manifest["sha256"] = hashlib.sha256(binary.read_bytes()).hexdigest()
            for i in range(1, 4):
                folder = run / f"round-{i:02}"
                folder.mkdir()
                manifest["rounds"].append(folder.name)
                save(run / "manifest.json", manifest)
                shutil.copy("testsupport/inproc-a/app.json", folder)
                shutil.copy("config/node_scheduler.yaml", folder)
                env = preflight()
                save(folder / "preflight.json", env)
                if not env["passed"]:
                    raise RuntimeError("VM quota mismatch")
                prefix = f"{run.name}-{i}"
                process = execute(folder, binary, env, prefix)
                env.update(process=process)
                save(folder / "preflight.json", env)
                batch, summary = analyze(folder, prefix, i, process, seen)
                rows.extend(batch)
                summaries.append(summary)
                print(folder.name, summary["warmup_ok"], summary["formal_ok"], flush=True)
    except Exception:
        manifest["error"] = traceback.format_exc()
        print(manifest["error"])
        if manifest["rounds"]:
            save(folder / "checks.json", dict(passed=False, error=manifest["error"]))
    return 0 if report(run, manifest, summaries, rows) else 1


if __name__ == "__main__":
    raise SystemExit(main())
