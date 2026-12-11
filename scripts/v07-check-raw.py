"""Check V0.7 SHM chain raw evidence for completeness and causal order."""

import argparse
from collections import defaultdict
import csv
import gzip
import json
from pathlib import Path

BUSINESS = ("business-1", "business-2")
ROLES = ("queue", "node", *BUSINESS)
SRC = (BUSINESS[0], BUSINESS[0], BUSINESS[1], BUSINESS[0])
DST = (BUSINESS[0], BUSINESS[1], BUSINESS[0], BUSINESS[0])
ARTIFACT = "collection-status.json"
SUPPRESSED_DIAGNOSTICS = {
    "Chain Pool.TryEnqueue", "Chain data committed", "Chain EventTriggerNotify entered",
    "Chain EventTriggerNotify returned", "Chain Worker started", "Chain barrier released",
    "Trigger matched", "Resource admission", "TASK_ACCEPTED", "RESOURCE_INSUFFICIENT", "POOL_NO_CAPACITY",
    "Source Pending waiting for Task Input capacity", "Local Output received", "Local admitted forwarded task",
    "Local acknowledged forwarded task", "Node Input received", "Node target selected", "Node Transfer confirmed",
    "Node transferred task", "Queue Input written", "Queue Output acknowledged", "Queue Transfer committed",
}


def read_rows(path):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as stream:
        yield from map(json.loads, stream)


def time_order(*rows):
    return all(a["timestamp_ns"] <= b["timestamp_ns"] for a, b in zip(rows, rows[1:]))


class Check:
    def __init__(self):
        self.errors = []
        self.missing = []
        self.dropped = 0
        self.clock_errors = 0
        self.context = ""

    def require(self, condition, description):
        if not condition:
            self.errors.append(f"{self.context}: {description}")

    def one(self, rows, stage, **filters):
        found = [r for r in rows if r["stage"] == stage and all(r.get(k) == v for k, v in filters.items())]
        if not found:
            self.missing.append(f"{self.context}: {stage} {filters}")
        else:
            self.require(len(found) == 1, f"{stage} {filters} appears {len(found)} times")
        return found[0] if found else {}

    def order(self, description, *rows):
        if all(rows):
            self.require(time_order(*rows), description)

    def check_session(self, session, by_task, by_session, by_delivery, dep):
        sid = session["session_id"]
        self.context = sid
        self.require(session["final_result"] == 800040010, "final result")
        self.require(set(session["tasks"]) == set("ABCD"), "four business tasks")
        self.require(session["data"]["d_result"]["value"] == 800040010, "independent SHM read")
        self.require(session["data_reclaim"]["free_slots"] == 32 and
                     session["data_reclaim"]["stale_refs_rejected"] == 5, "SHM reclaim")
        self.require(all(session["data_reclaim"][key] == 0 for key in ("alloc_fail", "ring_full", "double_free")),
                     "unexpected SHM allocation or release counter")
        self.require(len(session["settled_queues"]) == 3 and
                     all(q["ready_count"] == 0 and q["capacity"] == q["available_slots"]
                         for q in session["settled_queues"]), "queue settlement")
        self.require(set(session["settled_workers"]) == set(BUSINESS) and
                     all(q["pending"] == q["queue_length"] == 0 and not q["worker_busy"] and not q["load_running"]
                         for q in session["settled_workers"].values()), "worker and Pending settlement")
        self.require(bool(session["control"]), "controller records")

        previous = {}
        for index, fn in enumerate("ABCD"):
            self.context = f"{sid}/{fn}"
            task = session["tasks"][fn]
            tid, token = task["task_id"], task["data_addr"]
            src, dst = SRC[index], DST[index]
            cross = src != dst
            self.require(task["source"] == src and task["execution"] == dst and task["execution_count"] == 1,
                         "actual execution process and count")
            self.require(task["dispatch"] == ("cross-process" if cross else "local"), "dispatch")
            quiet = dep.get("hotpath_debug") is False
            if cross and not quiet:
                self.require(task["reason"] == {"B": "RESOURCE_INSUFFICIENT", "C": "POOL_NO_CAPACITY"}[fn]
                             and task["output_ack"]["final_state"] == "ACKED", "referral reason and ACK")
            self.require((task["input"], task["output"]) ==
                         (10 + index * 200010000, 10 + (index + 1) * 200010000), "business input/output")

            task_rows = by_task[tid]
            event_rows = [r for r in by_session[sid] if r.get("data_addr") == token]
            stages = {i: self.one(event_rows if i <= 4 else task_rows, f"T{i:02}")
                      for i in (range(1, 26) if cross else (1, 2, 3, 4, 5, 6, 21, 22, 23, 24, 25))
                      if i not in (15, 16)}
            if cross:
                delivery = stages[11].get("delivery_id")
                trans = by_delivery[delivery]
                stages[15] = self.one(trans, "T15", process_role="node")
                stages[16] = self.one(trans, "T16", process_role="queue")
                self.require(bool(stages[15].get("request_id")) and
                             len({stages[i].get("request_id") for i in range(15, 19)}) == 1,
                             "Transfer request identity")
                self.require(bool(delivery) and
                             len({stages[i].get("delivery_id") for i in (11, 15, 16, 17, 18)}) == 1,
                             "source delivery identity")
                self.require(bool(stages[17].get("transfer_id")) and
                             stages[17].get("transfer_id") == stages[18].get("transfer_id"),
                             "Transfer Journal identity")
                self.require(bool(stages[9].get("request_id")) and
                             stages[9].get("request_id") == stages[10].get("request_id"),
                             "Input write request identity")
                for chain in ((9, 10, 11), (14, 15, 16, 17, 18, 19)):
                    self.require(bool(stages[chain[0]].get("queue_id")) and
                                 bool(stages[chain[0]].get("queue_generation")) and
                                 len({(stages[i].get("queue_id"), stages[i].get("queue_generation"))
                                      for i in chain}) == 1, "queue identity and generation")
                write = [self.one(task_rows, stage, process_role="queue")
                         for stage in ("input.shm_start", "input.shm_end")]
                self.order("Input SHM staging order", stages[9], *write, stages[10])
                copy_start, staged, source_ack = [self.one(task_rows, stage, process_role="queue")
                                                  for stage in ("transfer.copy_start", "D09.dest_staged", "D10.source_acked")]
                self.order("Transfer staging and source settlement", stages[16], copy_start, staged,
                           stages[17], source_ack, stages[18])
                target_delivery = stages[19].get("delivery_id")
                output = by_delivery[target_delivery]
                ack = [self.one(output, stage, process_role=role)
                       for stage, role in (("D14.call", dst), ("D14.settled", "queue"), ("D14.return", dst))]
                self.require(bool(target_delivery) and bool(ack[0].get("request_id")) and
                             len({r.get("request_id") for r in ack}) == 1, "Output ACK identity")
                self.order("Output ACK order", stages[21], *ack)
                if quiet:
                    self.require(task["output_ack"]["delivery_id"] == target_delivery and
                                 ack[-1].get("result") == "ok", "live ACK control agrees with the terminal trace")

            self.order("main stages", *(stages[i] for i in sorted(stages)))
            if quiet:
                self.check_quiet_route(session, fn, task_rows, stages, dep)
            for i in (1, 2, 3, 4, 5, 6, 21, 22, 23, 24, 25):
                record = stages[i]
                if record:
                    expected = task["output_data_addr"] if i == 25 else token
                    self.require(record.get("session_id") == sid and record.get("data_addr") == expected and
                                 record.get("app_name") == "chain", f"T{i:02} application identity")
                    role = dst if i >= 21 else src
                    self.require(record.get("process_role") == role and
                                 record.get("process_id") == dep["processes"][role]["process_id"],
                                 f"T{i:02} emitting process")
            api_return = self.one(event_rows, "D01.return", process_role=src)
            self.require(api_return.get("result") == "ok", "API returned success")
            self.order("API contains synchronous submission", stages[8 if cross else 21], api_return)
            if previous:
                self.require(previous.get("data_addr") == token and
                             previous.get("timestamp_ns") == stages[2].get("timestamp_ns"),
                             "upstream T25 and downstream T02 identity")
            previous = stages[25]

            self.check_enqueue(task_rows, dst, stages[21], stages[22], accepted=True)
            if fn == "C":
                self.check_enqueue(task_rows, src, {}, {}, accepted=False)
            finished = self.one(task_rows, "D15.finished", process_role=dst)
            self.order("worker completion after output", stages[25], finished)
            if fn in "AB":
                gates = [f"{fn.lower()}-output"] + (["b-worker"] if fn == "B" else [])
                for gate in gates:
                    enter, exit_ = [self.one(task_rows, stage, operation=gate)
                                    for stage in ("D16.enter", "D16.exit")]
                    release = self.one(by_session[sid], "D16.release", operation=gate)
                    if gate == "b-worker":
                        self.order(gate, stages[25], enter, exit_, finished)
                    else:
                        self.order(gate, stages[24], enter, release, exit_, stages[25])
                    self.order(f"{gate} release before exit", release, exit_)
            if fn == "D":
                rows = [r for r in by_session[sid] if r.get("data_addr") == task["output_data_addr"]]
                put_start = self.one(rows, "data_sdk.put_start")
                committed = self.one(rows, "data_sdk.committed")
                entry, returned = [self.one(rows, stage) for stage in ("T03", "D01.return")]
                self.order("final output and notification", stages[24], put_start, committed, entry, returned, finished)
                if committed and stages[25]:
                    self.require(committed["timestamp_ns"] == stages[25]["timestamp_ns"], "final output commit identity")

        started, stopped = [self.one(by_session[sid], stage, process_role=BUSINESS[0])
                            for stage in ("cpu_load.started", "cpu_load.stopped")]
        self.order("CPU load control order", started, stopped)
        if dep.get("hotpath_debug") is False:
            pid = f"chain-test-placeholder:{sid}"
            put = self.one(by_task[pid], "T21", process_role=BUSINESS[1])
            taken = self.one(by_task[pid], "T22", process_role=BUSINESS[1])
            self.require(put.get("queue_depth") == {"capacity": 1, "before": 0, "after": 1},
                         "placeholder fills the actual target pool")
            self.order("placeholder stays queued across the full-pool attempt", put, taken)
            c_task = session["tasks"]["C"]["task_id"]
            rejected = self.one(by_task[c_task], "task_queue.enqueue_return", process_role=BUSINESS[1], result="NoCapacity")
            self.order("placeholder queued during C enqueue refusal", put, rejected, taken)

    def check_quiet_route(self, session, fn, task_rows, stages, dep):
        source = stages[6]
        cross = fn in "BC"
        src, dst = SRC["ABCD".index(fn)], DST["ABCD".index(fn)]
        for row, role, state in [(source, src, "insufficient" if fn == "B" else "passed")] + (
                [(stages[20], dst, "passed")] if cross else []):
            if not row:
                continue
            snapshot = self.resource_snapshots.get((role, row.get("value")), {})
            self.require(row.get("result") == state and row.get("process_role") == role and
                         snapshot.get("cpu_available") == row.get("number", 0) and snapshot.get("cpu_limit") == 0.4 and
                         snapshot.get("cpu_domains") == dep["processes"][role]["cpu_domains"] and
                         snapshot.get("memory_available", 0) >= 8 * 1024 * 1024,
                         f"actual resource decision and cache snapshot on {role}")
            if state == "passed":
                self.require(row.get("number", 0) >= 0.2, "CPU adequate on successful admission")
            else:
                self.require(row.get("reason_code") == "cpu" and row.get("number", 0) < 0.2 and
                             0.25 <= snapshot.get("cpu_used", -1) <= 0.35, "actual CPU refusal")
                self.require(any(0 <= row["timestamp_ns"] - int(s["monotonic_raw_ns"]) < 200_000_000 and
                                 float(s["cpu_used_cores"]) > 0.2 for s in self.cpu_samples[session["session_id"]]),
                             "CPU refusal corroborated by kernel cpu.stat")
        if not cross:
            self.require(not any(r["stage"] in ("T07", "T09", "T11", "T17", "T19", "T20") for r in task_rows),
                         "local task has no forwarding stages")
            return
        refusal, selected = stages[7], stages[14]
        expected = {"B": "RESOURCE_INSUFFICIENT", "C": "POOL_NO_CAPACITY"}[fn]
        self.require(refusal.get("reason_code") == expected, "actual source forwarding reason")
        target = dep["processes"][dst]
        report = self.node_reports.get((target["process_id"], selected.get("value")), {})
        self.require(selected.get("related_process_id") == target["process_id"] and
                     report.get("cpu_available", 0) >= 0.2 and report.get("memory_available", 0) >= 8 * 1024 * 1024 and
                     report.get("cpu_domains") == target["cpu_domains"], "actual Node target and accepted resource report")
        if fn == "C":
            self.require(selected.get("value", 0) >= session["gates"]["C"][dst]["node"]["sampled_at_monotonic_raw_ns"],
                         "C used a Node report at or after the recovery gate")

    def check_quiet_logs(self, folder, mode, samples):
        self.resource_snapshots, self.node_reports = {}, {}
        retained_worker_controls = {"Chain Worker calculated": {"C"}, "Chain Worker finished": {"B", "D"}}
        for role in ROLES:
            path = (folder / f"{role}.log" if mode == "smoke" else folder / "raw-traces" / f"{role}.log.gz")
            if not path.is_file():
                self.missing.append(f"{self.context}: {path.name}")
                continue
            open_log = gzip.open if mode != "smoke" else open
            with open_log(path, "rt", encoding="utf-8") as stream:
                for line in stream:
                    if not line.startswith("{"):
                        continue
                    row = json.loads(line)
                    msg = row["msg"]
                    self.require(msg not in SUPPRESSED_DIAGNOSTICS and
                                 (msg not in retained_worker_controls or row.get("func_name") in retained_worker_controls[msg]),
                                 f"{role} emitted a suppressed diagnostic: {msg}")
                    if msg == "Chain cached snapshot":
                        self.resource_snapshots[role, row["sampled_at_monotonic_raw_ns"]] = row
                    elif msg == "Node accepted resource snapshot":
                        self.node_reports[row["process_id"], row["sampled_at_monotonic_raw_ns"]] = row
        self.cpu_samples = defaultdict(list)
        cpu_path = folder / ("cpu-samples.csv" if mode == "smoke" else "resource-samples.csv.gz")
        if mode == "smoke" and not cpu_path.is_file():
            cpu_path = cpu_path.with_suffix(".csv.gz")
        if not cpu_path.is_file():
            self.missing.append(f"{self.context}: {cpu_path.name}")
            return
        open_cpu = gzip.open if cpu_path.suffix == ".gz" else open
        with open_cpu(cpu_path, "rt", newline="", encoding="utf-8") as stream:
            for sample in csv.DictReader(stream):
                if sample["process"] == BUSINESS[0] and sample["phase"] == "B-cpu" and sample["cpu_used_cores"]:
                    sid = samples[0]["session_id"] if mode == "smoke" else sample["session_id"]
                    self.cpu_samples[sid].append(sample)

    def check_enqueue(self, rows, role, appended, taken, accepted):
        expected = "Accepted" if accepted else "NoCapacity"
        entries = [self.one(rows, stage, process_role=role, result=expected)
                   for stage in ("task_queue.enqueue_start", "D03.lock_request", "D03.lock_acquired",
                                 "task_queue.enqueue_return")]
        begin, lock, acquired, returned = entries
        records = entries + ([appended] if accepted else [])
        if not all(records):
            return
        self.require(bool(begin.get("enqueue_id")) and
                     all(r.get("enqueue_id") == begin["enqueue_id"] and r.get("operation") == "task_pool" for r in records),
                     "same Task Pool enqueue attempt")
        depth = begin.get("queue_depth", {})
        capacity = 16 if role == BUSINESS[0] else 1
        self.require(all(r.get("queue_depth") == depth for r in records) and depth.get("capacity") == capacity and
                     (0 <= depth["before"] < capacity and depth["after"] == depth["before"] + 1 if accepted
                      else depth.get("before") == depth.get("after") == capacity),
                     "Task Pool capacity and depth transition")
        self.order("enqueue lock and return order", begin, lock, acquired, returned)
        if not accepted:
            self.require(begin.get("wake_state") == "not_enqueued" and
                         not any(r["stage"] == "T21" and r["process_role"] == role for r in rows),
                         "rejected enqueue has no successful append")
            return

        self.order("enqueue append order", acquired, appended, returned)
        state = appended.get("wake_state")
        wake_id = appended.get("wake_id")
        signals = [r for r in rows if r["stage"] == "D03.signaled" and r["process_role"] == role]
        if state == "sent":
            signaled = self.one(signals, "D03.signaled", wake_id=wake_id)
            self.require(bool(wake_id), "sent Wake identity")
            self.order("Wake send order", appended, signaled, returned)
            observations = [r for r in rows if r["stage"] == "worker.wake_observed"
                            and r["process_role"] == role and r.get("wake_id") == wake_id]
            self.require(len(observations) <= 1, "duplicate Wake observation")
            if observations:
                self.order("actual Wake observation after send", signaled, observations[0])
        else:
            observations, signaled = [], {}
            self.require(state == "coalesced" and wake_id is None and not signals, "coalesced Wake status")

        if taken.get("wake_state") == "matched":
            self.require(taken.get("wake_id") == wake_id and bool(wake_id), "dequeue Wake identity")
            if not observations:
                self.missing.append(f"{self.context}: matched worker.wake_observed")
            else:
                self.order("matched Wake leads to dequeue", signaled, observations[0], taken)
        else:
            self.require(taken.get("wake_state") in ("poll", "different_signal") and taken.get("wake_id") is None,
                         "unassociated Wake status")

    def run(self, folder, samples, dep, mode):
        self.context = str(folder)
        quiet = dep.get("hotpath_debug") is False
        if quiet:
            self.check_quiet_logs(folder, mode, samples)
        by_task, by_session, by_delivery = defaultdict(list), defaultdict(list), defaultdict(list)
        files = {}
        for role in ROLES:
            proc = dep.get("processes", {}).get(role, {})
            name = f"{role}.ndjson" + ("" if mode == "smoke" else ".gz")
            path = folder / "raw-traces" / name
            if not path.is_file():
                self.missing.append(f"{self.context}: {name}")
                continue
            rows = read_rows(path)
            meta = next(rows)
            files[role] = meta
            self.require(meta["stage"] == "meta" and meta["clock"] == "CLOCK_MONOTONIC_RAW" and meta["mode"] == "1"
                         and meta["pid"] == proc.get("pid") and meta["process_id"] == proc.get("process_id"),
                         f"{role} trace metadata")
            if quiet:
                self.require(meta.get("hotpath_debug") is False and meta["gomaxprocs"] == 2,
                             f"{role} quiet capture configuration")
            self.dropped += meta["dropped"]
            self.clock_errors += meta["clock_errors"]
            wake_sent = {}
            wake_observed = {}
            count = 0
            for row in rows:
                count += 1
                self.require(row["process_role"] == role and row["process_id"] == meta["process_id"] and
                             isinstance(row["timestamp_ns"], int) and row["timestamp_ns"] > 0, f"{role} invalid trace row {count}")
                for key, index in (("task_id", by_task), ("session_id", by_session), ("delivery_id", by_delivery)):
                    if row.get(key):
                        index[row[key]].append(row)
                if row["stage"] in ("D03.signaled", "worker.wake_observed"):
                    wake = wake_sent if row["stage"] == "D03.signaled" else wake_observed
                    wake_id = row["wake_id"]
                    self.require(wake_id not in wake, f"{role} duplicate {row['stage']} Wake ID")
                    wake[wake_id] = row
            self.require(count == meta["recorded"], f"{role} record count")
            for wake_id, observed in wake_observed.items():
                sent = wake_sent.get(wake_id)
                self.require(sent is not None and time_order(sent, observed) and
                             all(sent.get(k) == observed.get(k) for k in ("task_id", "session_id", "enqueue_id")),
                             f"{role} unrelated observation for Wake {wake_id}")

        task_count = failed = 0
        for session in samples:
            if session["status"] == "PASS":
                self.check_session(session, by_task, by_session, by_delivery, dep)
                task_count += len(session["tasks"])
            else:
                failed += 1
        self.context = str(folder)
        return {"attempted": len(samples), "successful": len(samples) - failed, "failed": failed,
                "hotpath_debug": not quiet,
                "successful_tasks": task_count, "trace_files": files}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--smoke-only", action="store_true")
    args = parser.parse_args()
    root = args.root
    checker = Check()
    smoke = root / "smoke" / "round-01"
    result = json.loads((smoke / "result.json").read_text())
    summary = {"smoke": checker.run(smoke, [result], result, "smoke"), "formal": {}}
    checker.context = "smoke"
    checker.require(result["status"] == "PASS", "functional smoke failure")

    def cleanup(evidence):
        return (evidence and len(evidence["exit_codes"]) == len(ROLES) and
                not any(evidence["exit_codes"].values()) and
                all(evidence[k] for k in ("cgroup_removed", "sockets_removed", "shm_removed", "memfd_closed")) and
                evidence["load_starts"] == evidence["load_stops"])

    checker.require(cleanup(result.get("cleanup")), "resources were not verified as cleaned up")
    summary["smoke"]["cleanup"] = result.get("cleanup")
    all_sessions = set()
    all_processes = set()

    if not args.smoke_only:
        for number in range(1, 4):
            name = f"round-{number:02}"
            path = root / "formal" / name
            checker.context = name
            report = {"planned": {"warmup": 50, "measurement": 100}}
            summary["formal"][name] = report
            if not (path / "run.json").exists():
                checker.require(False, "round did not finish")
                continue
            run = json.loads((path / "run.json").read_text())
            report["cleanup"] = run.get("cleanup")
            checker.require(not (run.get("error") or run.get("cleanup_error")) and cleanup(report["cleanup"]), "round or cleanup failed")
            if not (path / "deployment.json").exists() or not (path / "sessions.ndjson.gz").exists():
                checker.require(False, "deployment or sessions missing")
                continue
            deployment = json.loads((path / "deployment.json").read_text())
            samples = list(read_rows(path / "sessions.ndjson.gz"))
            phases = {"warmup": [], "measurement": []}
            for i, sample in enumerate(samples, 1):
                checker.require(sample["chain_index"] == i and
                                sample["sample_phase"] == ("warmup" if i <= 50 else "measurement"), "session order or phase")
                sid = sample["session_id"]
                checker.require(sid not in all_sessions, "reused SessionID")
                all_sessions.add(sid)
                phases[sample["sample_phase"]].append(sample)
            for role, process in deployment["processes"].items():
                identity = (process["pid"], process["start_ticks"])
                checker.require(identity not in all_processes, f"reused {role} process")
                all_processes.add(identity)
            for phase, rows in phases.items():
                passed = sum(r["status"] == "PASS" for r in rows)
                report[phase] = dict(planned=report["planned"][phase], attempted=len(rows), successful=passed,
                                     failed=len(rows) - passed,
                                     successful_tasks=sum(len(r.get("tasks", {})) for r in rows if r["status"] == "PASS"))
                counters = run.get("counts", {}).get(phase, {})
                checker.require(len(rows) == counters.get("attempted") == report["planned"][phase] and
                                passed == counters.get("functional_pass") == len(rows), f"{phase} run counts")
            report.update(checker.run(path, samples, deployment, "formal"))
        summary["formal_totals"] = {
            phase: {key: sum(r.get(phase, {}).get(key, 0) for r in summary["formal"].values())
                    for key in ("planned", "attempted", "successful", "failed", "successful_tasks")}
            for phase in ("warmup", "measurement")
        }
        for phase, planned in (("warmup", 150), ("measurement", 300)):
            summary["formal_totals"][phase]["planned"] = planned

    summary.update(status="PASS" if not (checker.errors or checker.missing or checker.dropped or checker.clock_errors) else "FAIL",
                   errors=checker.errors, missing_points=checker.missing, dropped=checker.dropped,
                   clock_errors=checker.clock_errors)
    if args.smoke_only:
        print(json.dumps(summary, indent=2))
    else:
        (root / ARTIFACT).write_text(json.dumps(summary, indent=2) + "\n")
    return int(summary["status"] != "PASS")


if __name__ == "__main__":
    raise SystemExit(main())
