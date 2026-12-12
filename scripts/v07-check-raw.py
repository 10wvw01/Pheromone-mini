"""Check V0.7 SHM chain raw evidence for completeness and causal order."""

import argparse
from collections import defaultdict
import gzip
import json
from pathlib import Path

BUSINESS = ("business-1", "business-2")
ROLES = ("queue", "node", *BUSINESS)
SRC = (BUSINESS[0], BUSINESS[0], BUSINESS[1], BUSINESS[0])
DST = (BUSINESS[0], BUSINESS[1], BUSINESS[0], BUSINESS[0])
ARTIFACT = "collection-status.json"


# 读取指定原始采样表。
# 参数：path 为文件或套接字路径。
def read_rows(path):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as stream:
        yield from map(json.loads, stream)


# 验证传入行的时间戳按传入顺序排列。
# 参数：rows 为待筛选、汇总或输出的行。
# 返回：行的时间戳是否按顺序排列。
def time_order(*rows):
    return all(a["timestamp_ns"] <= b["timestamp_ns"] for a, b in zip(rows, rows[1:]))


class Check:
    # 初始化原始证据检查状态。
    def __init__(self):
        self.errors = []
        self.missing = []
        self.dropped = 0
        self.clock_errors = 0
        self.context = ""

    # 在条件失败时登记诊断。
    # 参数：condition 为待检查的布尔条件；description 为条件失败时使用的诊断说明。
    def require(self, condition, description):
        if not condition:
            self.errors.append(f"{self.context}: {description}")

    # 从候选原始行中唯一定位指定阶段。
    # 参数：rows 为待筛选、汇总或输出的行；stage 为跟踪阶段名；filters 为需要同时匹配的字段。
    # 返回：唯一匹配的记录。
    def one(self, rows, stage, **filters):
        found = [r for r in rows if r["stage"] == stage and all(r.get(k) == v for k, v in filters.items())]
        if not found:
            self.missing.append(f"{self.context}: {stage} {filters}")
        else:
            self.require(len(found) == 1, f"{stage} {filters} appears {len(found)} times")
        return found[0] if found else {}

    # 登记一组原始行的先后关系检查。
    # 参数：description 为条件失败时使用的诊断说明；rows 为待筛选、汇总或输出的行。
    def order(self, description, *rows):
        if all(rows):
            self.require(time_order(*rows), description)

    # 按任务、会话和投递索引验证单条业务链路。
    # 参数：session 为任务链路会话标识或记录；by_task 为按任务标识建立的事件索引；by_session 为按会话标识建立的事件索引；by_delivery 为按投递标识建立的事件索引；dep 为当前实验的部署描述。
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
        # 逐任务核对执行进程、调度路径和相邻阶段的原始时间戳。
        for index, fn in enumerate("ABCD"):
            self.context = f"{sid}/{fn}"
            task = session["tasks"][fn]
            tid, token = task["task_id"], task["data_addr"]
            src, dst = SRC[index], DST[index]
            cross = src != dst
            self.require(task["source"] == src and task["execution"] == dst and task["execution_count"] == 1,
                         "actual execution process and count")
            self.require(task["dispatch"] == ("cross-process" if cross else "local"), "dispatch")
            if cross:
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

            self.order("main stages", *(stages[i] for i in sorted(stages)))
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

    # 验证指定角色的入池事件先后顺序。
    # 参数：rows 为待筛选、汇总或输出的行；role 为执行该阶段的角色；appended 为入池追加阶段名；taken 为从池取出阶段名；accepted 为入池成功阶段名。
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

    # 读取一轮证据并执行覆盖与顺序检查。
    # 参数：folder 为单轮证据目录；samples 为样本集合或预期样本数量；dep 为当前实验的部署描述；mode 为跟踪或实验模式。
    # 返回：读取一轮证据并执行覆盖与顺序检查所得的结果。
    def run(self, folder, samples, dep, mode):
        self.context = str(folder)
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
                "successful_tasks": task_count, "trace_files": files}


# 解析并逐轮校验压测原始证据。
# 返回：解析并逐轮校验压测原始证据所得的结果。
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

    # 验证证据中记录的资源清理结果。
    # 参数：evidence 为收集证据的目录或记录。
    # 返回：验证证据中记录的资源清理结果所得的结果。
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
