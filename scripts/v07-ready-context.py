"""Real Linux T02→T03 control/worker × idle/continuous and chain swap experiment."""
import argparse
import csv
import gzip
import json
import math
import os
import pathlib
import random
import runpy
import signal
import statistics
import tempfile
import traceback
import uuid

HERE = pathlib.Path(__file__).resolve().parent
latency = runpy.run_path(str(HERE / "v07-latency-chain.py"))
analyzer = runpy.run_path(str(HERE / "v07-latency-analyze.py"))
base = latency["base"]
LatencyRound, need, write_json, utc = (latency[k] for k in ("LatencyRound", "need", "write_json", "utc"))
GROUPS = {"E1": ("control", False), "E2": ("control", True),
          "E3": ("worker", False), "E4": ("worker", True)}
DEFERRED = {"RESOURCE_INSUFFICIENT", "POOL_NO_CAPACITY", "Local admitted forwarded task",
            "Local acknowledged forwarded task", "Node transferred task", "Chain Pool.TryEnqueue",
            "Chain placeholder drained", "Chain cached snapshot", "Node accepted resource snapshot"}


class ContextRound(LatencyRound):
    def __init__(self, args, mode, run, evidence, number):
        super().__init__(args.build, run, evidence, args.delegated_path, number,
                         "main", args.capacity, "shared", True, True, "futex", True, True, True)
        self.mode = mode
        self.deploy.env["PHEROMONE_READY_CONTEXT"] = mode
        self.result["ready_context"] = mode

    def validate_performance(self, **kwargs):
        super().validate_performance(**kwargs)
        rows = self.events("Chain ready publication", session_id=self.session)
        need(len(rows) == 2 and {r["bucket"] for r in rows} == {"input", "c_result"}, rows)
        for fn, bucket, producer, native in (("A", "input", "", "control"),
                ("D", "c_result", self.result["tasks"]["C"]["task_id"], "worker")):
            row = next(r for r in rows if r["bucket"] == bucket)
            actor = native if self.mode == "native" else ("worker" if native == "control" else "control")
            need(row["actor"] == actor and row["mode"] == self.mode and row["process"] == "business-1"
                 and row["producer_task_id"] == producer
                 and row["data_addr"] == self.result["tasks"][fn]["data_addr"], row)
        self.result["ready_publications"] = rows

    def run_isolation(self, args, run_id, number):
        self.prepare()
        self.phase = "infrastructure"
        self.result["infrastructure_warmup"] = self.wait(self.infra_ready, "eligible Local/Node snapshots")
        persistent = {k: v for k, v in self.result.items() if k not in ("gates", "checks", "session_id")}
        write_json(self.evidence / "deployment.json", persistent)
        counts = {phase: {"planned": n * len(GROUPS), "attempted": 0, "functional_pass": 0, "failed": 0}
                  for phase, n in (("warmup", args.warmup), ("measurement", args.samples))}
        rng = random.Random(args.seed + number)
        with gzip.open(self.evidence / "probes.ndjson.gz", "wt", compresslevel=4) as stream:
            for phase, n in (("warmup", args.warmup), ("measurement", args.samples)):
                for block in range(1, n + 1):
                    groups = list(GROUPS)
                    rng.shuffle(groups)
                    for order, group in enumerate(groups, 1):
                        self.session = "ready-" + uuid.uuid4().hex
                        self.result = dict(persistent, session_id=self.session, gates={}, checks={})
                        self.records = [r for r in self.records if r["msg"] in {
                            "Chain cached snapshot", "Node accepted resource snapshot"}][-40:]
                        self.samples, self.control_records = [], []
                        self.phase = "ready-probe"
                        counts[phase]["attempted"] += 1
                        sample = dict(session_id=self.session, run_id=run_id, round=number,
                                      sample_phase=phase, group=group, block=block, order=order)
                        try:
                            self.begin_session()
                            self.diagnostic_generation += 1
                            sample["diagnostic_start"] = self.diagnostic_capture(signal.SIGUSR1, "Chain diagnostic capture started")
                            start = len(self.records)
                            self.sample_cpu()
                            self.control("business-1", "ready-probe", group=group,
                                         idle_ms=args.idle_ms, prewarm=args.prewarm)
                            event = self.wait_event("Chain ready probe completed", "business-1", session_id=self.session)
                            actor, continuous = GROUPS[group]
                            refs = event["refs"]
                            need(event["group"] == group and event["actor"] == actor
                                 and event["continuous"] == continuous and event["idle_ms"] == args.idle_ms
                                 and event["prewarm"] == args.prewarm and event["free_slots"] == 32
                                 and len(refs) == args.prewarm + 1 and len(set(refs)) == len(refs)
                                 and refs[-1] == event["data_addr"], event)
                            self.collect()
                            need(not any(r["msg"] in DEFERRED for r in self.records[start:]),
                                 "diagnostic INFO escaped capture")
                            sample["diagnostic_flush"] = self.diagnostic_capture(signal.SIGUSR2, "Chain diagnostic capture flushed")
                            need(not self.events("Chain Worker started", session_id=self.session),
                                 "probe unexpectedly triggered a worker")
                            self.wait(self.settled_queues, "all queues free after probe")
                            self.sample_cpu()
                            sample.update(status="PASS", probe=event, cpu_samples=self.samples)
                            counts[phase]["functional_pass"] += 1
                        except Exception:
                            counts[phase]["failed"] += 1
                            sample.update(status="FAIL", error=traceback.format_exc())
                            stream.write(json.dumps(sample, allow_nan=False) + "\n")
                            stream.flush()
                            raise
                        stream.write(json.dumps(sample, allow_nan=False, separators=(",", ":")) + "\n")
                    if block % 25 == 0 or block == n:
                        stream.flush()
                        print(f"Isolation round {number} {phase} {block}/{n} blocks PASS", flush=True)
        return counts


def environment(args, mode):
    env = base["preflight"](args.delegated_path)
    env.update(run_id=uuid.uuid4().hex, started=utc(), mode="main", ready_context=mode,
               log_level="INFO", queue_backend="shared", unblocked=True, direct_readable=True,
               lock_wait="futex", defer_worker_logs=True, defer_diagnostics=True, batch_trace=True,
               capacity=args.capacity, binaries=base["binary_evidence"](args.build),
               planned=dict(warmup=args.warmup, samples=args.samples, rounds=args.rounds),
               prewarm=args.prewarm, idle_ms=args.idle_ms, seed=args.seed,
               data_backend="memfd/MAP_SHARED", data_abi=1,
               loadavg_before=base["read"](pathlib.Path("/proc/loadavg")))
    return env


def collect_round(args, root, mode, number, env):
    evidence = root / f"round-{number:02d}"
    evidence.mkdir()
    outcome = {"started": utc(), "round": number}
    with tempfile.TemporaryDirectory(prefix="ph-ready-", dir="/tmp") as path:
        test = ContextRound(args, mode, pathlib.Path(path), evidence, number)
        try:
            if mode == "isolate":
                outcome["counts"] = test.run_isolation(args, env["run_id"], number)
            else:
                outcome["counts"] = test.run_sessions(args.warmup, args.samples, env["run_id"])
            need(all(r["planned"] == r["functional_pass"] for r in outcome["counts"].values()), outcome)
        except BaseException:
            outcome["error"] = traceback.format_exc()
            raise
        finally:
            try:
                test.close()
            except Exception:
                outcome["cleanup_error"] = traceback.format_exc()
            outcome["cleanup"] = test.result.get("cleanup")
            outcome["finished"] = utc()
            try:
                test.archive()
            finally:
                write_json(evidence / "run.json", outcome)
    need("cleanup_error" not in outcome, outcome)


def isolate_rows(args, root):
    all_rows = []
    for folder in sorted(root.glob("round-*")):
        deployment = json.loads((folder / "deployment.json").read_text())
        trace = analyzer["Trace"](folder / "raw-traces", deployment, "main")
        need(not trace.errors, trace.errors)
        with gzip.open(folder / "probes.ndjson.gz", "rt") as stream:
            samples = [json.loads(line) for line in stream]
        seen = set()
        rows = []
        for sample in samples:
            group, session = sample["group"], sample["session_id"]
            need(sample["status"] == "PASS" and session not in seen, sample)
            seen.add(session)
            refs = sample["probe"]["refs"]
            records = trace.session[session]
            need(len(records) == 3 * len(refs) and all(r["process_role"] == "business-1"
                 and r["stage"] in ("T01", "T02", "T03")
                 and not r.get("producer_task_id") and not r.get("task_id")
                 and r.get("result") == "ready_context_probe" for r in records),
                 f"unexpected probe trace: {session}")
            previous = None
            for index, ref in enumerate(refs):
                r = [x for x in records if x.get("data_addr") == ref]
                need(len(r) == 3 and {x["stage"] for x in r} == {"T01", "T02", "T03"}, (session, ref))
                t = {x["stage"]: x["timestamp_ns"] for x in r}
                need(t["T01"] <= t["T02"] <= t["T03"] and (previous is None or previous <= t["T01"]), t)
                if index == len(refs) - 1:
                    gap = t["T01"] - previous
                    if not GROUPS[group][1]:
                        need(gap >= args.idle_ms * 900_000, f"missing idle interval: {session}, {gap}")
                    rows.append(dict(group=group, round=sample["round"], phase=sample["sample_phase"],
                                     block=sample["block"], order=sample["order"], session_id=session,
                                     actor=GROUPS[group][0], data_addr=ref, **t,
                                     latency_ns=t["T03"] - t["T02"], preceding_gap_ns=gap))
                previous = t["T03"]
        for phase, n in (("warmup", args.warmup), ("measurement", args.samples)):
            for group in GROUPS:
                found = [r for r in rows if r["phase"] == phase and r["group"] == group]
                need(len(found) == n and {r["block"] for r in found} == set(range(1, n+1)),
                     (folder, phase, group, len(found)))
        need({r.get("session_id") for r in trace.records if r.get("result") == "ready_context_probe"} == seen,
             "unaccounted probe trace")
        all_rows.extend(rows)
        print(f"Verified {folder}: {len(rows)} probes, no unintended tasks, no trace loss", flush=True)
    need(len(all_rows) == (args.warmup + args.samples) * 4 * args.rounds, "isolation count mismatch")
    return all_rows


def chain_rows(args, root, group):
    data, report = analyzer["analyze"](root)
    need(not report["validity"]["invalid"] and not report["validity"]["trace_errors"]
         and all(v["planned"] == v["valid"] for v in report["counts"].values()), report["validity"])
    rows = []
    for row in data["tasks"]:
        fn = row["func_name"]
        if fn in ("A", "D"):
            actor = ("control" if fn == "A" else "worker") if group == "V1" else ("worker" if fn == "A" else "control")
            rows.append(dict(group=group + "-" + fn, round=row["round"], phase=row["sample_phase"],
                             block=row["chain_index"], order="", session_id=row["session_id"],
                             actor=actor, data_addr=row["data_addr"], T01=row["T01"], T02=row["T02"], T03=row["T03"],
                             latency_ns=row["ready_notice"], preceding_gap_ns=""))
    need(len(rows) == 2 * (args.samples + args.warmup) * args.rounds, "chain count mismatch")
    print(f"Verified {group}: {len(rows)//2} complete A→D chains", flush=True)
    return rows


def table(path, rows):
    need(bool(rows), f"empty table {path}")
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "wt", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def stats(values):
    values = sorted(values)
    return {"N": len(values), "Mean": statistics.fmean(values) / 1000,
            **{name: values[math.ceil(p * len(values)) - 1] / 1000
               for name, p in (("P50", .5), ("P95", .95), ("P99", .99))},
            "Max": values[-1] / 1000}


def summarize(args, rows):
    summary = []
    effects = []
    groups = list(dict.fromkeys(r["group"] for r in rows))
    for scope in ["all", *range(1, args.rounds + 1)]:
        found = {}
        for group in groups:
            values = [r["latency_ns"] for r in rows if r["phase"] == "measurement"
                      and r["group"] == group and (scope == "all" or r["round"] == scope)]
            need(len(values) == args.samples * (args.rounds if scope == "all" else 1),
                 (scope, group, len(values)))
            found[group] = stats(values)
            summary.append(dict(round=scope, group=group, **found[group]))
        for metric in ("Mean", "P50", "P95", "P99"):
            if set(GROUPS) <= found.keys():
                e1, e2, e3, e4 = (found[g][metric] for g in GROUPS)
                effects.append(dict(round=scope, stat=metric, comparison="isolation",
                                    context_idle=e1-e3, context_continuous=e2-e4,
                                    idle_control=e1-e2, idle_worker=e3-e4,
                                    context_effect=((e1-e3)+(e2-e4))/2,
                                    idle_effect=((e1-e2)+(e3-e4))/2,
                                    interaction=(e1-e2)-(e3-e4),
                                    native_gap="", swapped_gap=""))
            if {"V1-A", "V1-D", "V2-A", "V2-D"} <= found.keys():
                effects.append(dict(round=scope, stat=metric, comparison="chain",
                                    context_idle="", context_continuous="", idle_control="", idle_worker="",
                                    context_effect="", idle_effect="", interaction="",
                                    native_gap=found["V1-A"][metric]-found["V1-D"][metric],
                                    swapped_gap=found["V2-A"][metric]-found["V2-D"][metric]))
    table(args.results / "samples.csv.gz", rows)
    table(args.results / "summary-us.csv", summary)
    table(args.results / "effects-us.csv", effects)
    lines = ["# T02→T03 执行上下文实验", "", "单位 µs；正式样本合并最近秩分位数，不剔除慢样本。",
             "", "|组别|N|Mean|P50|P95|P99|Max|", "|---|---:|---:|---:|---:|---:|---:|"]
    for row in summary:
        if row["round"] == "all":
            lines.append("|" + "|".join([row["group"], str(row["N"]), *[f"{row[k]:.3f}" for k in ("Mean", "P50", "P95", "P99", "Max")]]) + "|")
    lines += ["", "effects-us.csv 给出各轮及合并数据的上下文、间歇/连续、交互差值与链路交换差。",
              "P50 等分位数的差仅为描述性统计；50ms 间歇不能证明 CPU Cache 冷却；链路交接不计入 T02→T03，但会改变运行上下文。"]
    (args.results / "README.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build", type=pathlib.Path)
    parser.add_argument("--delegated-path", type=pathlib.Path, required=True)
    parser.add_argument("--results", type=pathlib.Path, required=True)
    parser.add_argument("--experiment", choices=("all", "isolate", "chain"), default="all")
    parser.add_argument("--warmup", type=int, default=100, help="per group per deployment")
    parser.add_argument("--samples", type=int, default=300)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--idle-ms", type=int, default=50)
    parser.add_argument("--prewarm", type=int, default=8)
    parser.add_argument("--seed", type=int, default=20261214)
    parser.add_argument("--capacity", type=int, default=131072)
    args = parser.parse_args()
    if args.warmup < 0 or min(args.samples, args.rounds, args.capacity) < 1 or not (1 <= args.idle_ms <= 1000 and 1 <= args.prewarm <= 16):
        parser.error("invalid counts or probe parameters")
    if args.experiment != "chain" and args.capacity < 4*(args.warmup+args.samples)*(args.prewarm+1)*3+1:
        parser.error("trace capacity too small for isolation")
    if os.getenv("GOMAXPROCS") != "2":
        parser.error("set GOMAXPROCS=2 to reproduce G3")
    args.build = args.build.resolve(strict=True)
    args.delegated_path = args.delegated_path.resolve(strict=True)
    args.results.mkdir(parents=True)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, base["interrupted"])
    modes = {}
    if args.experiment != "chain":
        modes["isolate"] = "isolate"
    if args.experiment != "isolate":
        modes.update(V1="native", V2="swap")
    envs = {}
    for group, mode in modes.items():
        root = args.results / group
        root.mkdir()
        envs[group] = environment(args, mode)
        write_json(root / "environment.json", envs[group])
    # E1–E4 randomized within each independent deployment; alternate V1/V2
    # deployment order across rounds to reduce systematic time drift.
    for number in range(1, args.rounds + 1):
        order = list(modes)
        if number % 2 == 0 and "V1" in modes:
            order[-2:] = reversed(order[-2:])
        for group in order:
            collect_round(args, args.results / group, modes[group], number, envs[group])
    rows = []
    for group, mode in modes.items():
        root = args.results / group
        envs[group].update(finished=utc(), loadavg_after=base["read"](pathlib.Path("/proc/loadavg")))
        write_json(root / "environment.json", envs[group])
        rows.extend(isolate_rows(args, root) if mode == "isolate" else chain_rows(args, root, group))
    summarize(args, rows)
    print("Ready-context functional/trace verification PASS", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
