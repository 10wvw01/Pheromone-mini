"""Rebuild the scheduling comparison from the nine archived formal rounds."""
import argparse
import collections
import csv
import json
import pathlib
import runpy

REPORT = pathlib.Path(__file__).resolve().parent
ANALYZER = runpy.run_path(str(REPORT.parents[1] / "scripts/v07-latency-analyze.py"))
Trace, lines, one, stats = (ANALYZER[key] for key in ("Trace", "lines", "one", "stats"))
NS = ANALYZER["NS"]
CAPTURES = {
    "baseline": REPORT.parent / "shm-pool-latency/formal",
    "latest_blocked": REPORT / "latest-blocked",
    "latest_unblocked": REPORT / "latest-unblocked",
}
CROSS_GROUPS = (
    ("来源准入", "T05", "T07"), ("来源转发与 Input 提交", "T07", "T10"),
    ("Input READY 到 Node 领取", "T10", "T11"), ("Node 选择目标", "T11", "T14"),
    ("Node 转移到目标领取", "T14", "T19"), ("目标准入与入池", "T19", "T21"),
    ("跨进程调度总计", "T05", "T21"),
)
CROSS_STEPS = (
    ("来源资源检查", "T05", "T06"), ("资源检查后到决定转发", "T06", "T07"),
    ("决定转发到进入 Pending", "T07", "T08"), ("进入 Pending 到调用 TryWrite", "T08", "T09"),
    ("TryWrite 调用到 Input READY", "T09", "T10"), ("Input READY 到 Node 领取", "T10", "T11"),
    ("Node 领取到开始筛选", "T11", "T12"), ("Node 候选筛选与排序", "T12", "T13"),
    ("候选列表到选定 Output", "T13", "T14"), ("选定 Output 到调用 Transfer", "T14", "T15"),
    ("Transfer 调用到处理入口", "T15", "T16"), ("Transfer 处理到 Journal COMMITTED", "T16", "T17"),
    ("Journal COMMITTED 到 Output READY", "T17", "T18"), ("Output READY 到目标领取", "T18", "T19"),
    ("目标领取到二次准入", "T19", "T20"), ("目标准入到入池", "T20", "T21"),
)
CROSS_DETAILS = (
    ("TryWrite 调用到开始写入槽位", "T09", "input.shm_start"),
    ("Input 槽位写入与 CRC", "input.shm_start", "input.shm_end"),
    ("Input 写完到 READY", "input.shm_end", "T10"),
    ("Input READY 到 TryWrite 返回", "T10", "input.write_return"),
    ("TryWrite 调用到返回", "T09", "input.write_return"),
    ("Transfer 处理入口到开始拷贝", "T16", "transfer.copy_start"),
    ("目标槽位拷贝到 DEST_STAGED", "transfer.copy_start", "D09.dest_staged"),
    ("DEST_STAGED 到 COMMITTED", "D09.dest_staged", "T17"),
    ("COMMITTED 到来源投递确认", "T17", "D10.source_acked"),
    ("来源投递确认到 Output READY", "D10.source_acked", "T18"),
    ("Output READY 到 Transfer 返回", "T18", "D13.return"),
    ("Transfer 调用到返回", "T15", "D13.return"),
    ("目标入池到调用 Output ACK", "T21", "D14.call"),
    ("Output ACK 调用到提交结算", "D14.call", "D14.settled"),
    ("Output ACK 结算到调用返回", "D14.settled", "D14.return"),
    ("Output ACK 调用到返回", "D14.call", "D14.return"),
)
LOCAL_STEPS = (
    ("DataSDK 写入到提交", "T01", "T02"), ("提交到触发 API 入口", "T02", "T03"),
    ("通知校验与 Trigger 匹配", "T03", "T04"), ("构建 Task", "T04", "T05"),
    ("来源资源检查与准入", "T05", "T06"), ("准入到任务入池", "T06", "T21"),
    ("Router 入口到任务入池", "T05", "T21"), ("触发 API 入口到任务入池", "T03", "T21"),
    ("触发 API 入口到 Worker 取任务", "T03", "T22"),
    ("触发 API 入口到计算完成", "T03", "T24"),
)
POOL = (
    ("成功准入到 TryEnqueue 入口", "admitted", "task_queue.enqueue_start"),
    ("TryEnqueue 入口到申请池锁", "task_queue.enqueue_start", "D03.lock_request"),
    ("等待池锁", "D03.lock_request", "D03.lock_acquired"),
    ("持锁到追加任务", "D03.lock_acquired", "T21"),
    ("追加任务到 TryEnqueue 返回", "T21", "task_queue.enqueue_return"),
    ("TryEnqueue 入口到返回", "task_queue.enqueue_start", "task_queue.enqueue_return"),
    ("追加任务到发出唤醒信号", "T21", "D03.signaled"),
    ("发出信号到 Worker 观察到同一信号", "D03.signaled", "worker.wake_observed"),
    ("Worker 观察到匹配信号到取任务", "worker.wake_observed", "T22"),
    ("入池到 Worker 取任务", "T21", "T22"),
    ("取任务到数据读取及执行准备完成", "T22", "T23"),
    ("纯业务计算", "T23", "T24"),
    ("计算完成到输出提交", "T24", "T25"),
    ("计算完成到输出提交，扣除输出屏障", "T24", "T25_without_output_barrier"),
    ("输出提交到 Worker 完成收尾", "T25", "D15.finished"),
    ("触发通知 API 调用到返回", "T03", "D01.return"),
)
SOURCE_POOL_FULL = (
    ("来源资源准入到尝试入池", "T06", "source.enqueue_start"),
    ("TryEnqueue 入口到申请来源池锁", "source.enqueue_start", "source.lock_request"),
    ("等待来源池锁", "source.lock_request", "source.lock_acquired"),
    ("取得来源池锁到池满返回", "source.lock_acquired", "source.enqueue_return"),
    ("TryEnqueue 入口到池满返回", "source.enqueue_start", "source.enqueue_return"),
    ("来源池满返回到决定转发", "source.enqueue_return", "T07"),
)
FINAL_TASK = (
    ("C 尚未收尾与 D 等待 Worker 的重叠", "T21", "C.finished_overlap"),
    ("D 计算完成到调用最终 DataSDK Put", "T24", "data_sdk.put_start"),
    ("D 的最终 DataSDK Put 到数据提交", "data_sdk.put_start", "T25"),
)
SECTIONS = (
    ("cross_groups", "跨进程调度六段", "BC", CROSS_GROUPS),
    ("cross_steps", "跨进程调度 16 个相邻区间", "BC", CROSS_STEPS),
    ("cross_details", "Input 写入、Transfer 事务和 Output ACK", "BC", CROSS_DETAILS),
    ("local_steps", "进程内调度 A 和 D", "AD", (*LOCAL_STEPS, *POOL)),
    ("forwarded_local", "B 和 C 的来源准备及目标进程内执行", "BC", (*LOCAL_STEPS[:5], *POOL)),
    ("source_pool_full", "C 在来源进程的池满判定", "C", SOURCE_POOL_FULL),
    ("final_task", "D 的前序 Worker 重叠和最终写入", "D", FINAL_TASK),
)
OPTIONAL = {"D03.signaled", "worker.wake_observed"}

REPORT_NOTES = """
# Linux A→D 逐步调度耗时对比

每格为 **P50 / P99**，单位 **µs**。历史组为 `a843791` 的有屏障采集。最新有屏障和无屏障组使用 `169ae20`，两者均启用共享队列直连和 futex 等待。每组每函数有 300 条正式样本，表中括号标出仅能关联部分样本的指标。CSV 提供每一步的样本数、Mean、Min、P50、P95、P99、Max（ns）、分轮统计和有屏障版本间的百分比变化。 [下载逐步对比 CSV](scheduling-comparison.csv) · [整链报告及环境](README.md)

B 因来源 CPU 不足从进程 1 转发到进程 2，C 因来源池满从进程 2 转发到进程 1，A 和 D 在进程 1 本地执行。历史与最新有屏障组的队列实现和日志级别均有变化，最新无屏障组还使用会话级 CPU 快照。跨进程 16 段与六段分别逐任务闭合于 T21−T05。Input 写入返回、Transfer 返回、Output ACK 和 Worker 执行可能重叠。 [历史打点定义](../shm-pool-latency/source-index.md)

Wake 指标只用同一进程、同一个 wake ID 且 Worker 在出队时确认匹配的样本。追加任务到发出唤醒信号统计成功发布的信号。D 可以在 C 收尾后直接从池中取任务，仍计入全部 T21→T22 样本。无屏障的 B 在输出提交前插入占位任务，耗时计入 T24→T25。有屏障的 B 在输出提交后有 `b-worker` 控制等待，耗时计入 T25→D15.finished。表中 `admitted` 对 A/D 指 T06，对 B/C 指 T20。`C.finished_overlap` 是 C 收尾与 D 入池等待的交集终点。

正式 Trace 的 T10→T11 和 T18→T19 覆盖通知、调度和领取。这两段的历史与本次正式数据均缺少单独拆分 Socket、futex 唤醒和 Go 或内核调度等待的端点。将 Trace 纳秒差逐样本计算后按最近秩汇总。可运行 `python3 -B test-results/chain-e2e-linux-20261212/scheduling-report.py` 从归档重算。

有屏障场景中，B 和 C 的跨进程调度 P50 分别下降 **60.0%** 和 **62.9%**。两条路径的 Input READY→Node 领取、Node 领取→开始筛选、Output READY→目标领取均明显缩短。B、C 入池后等 Worker 取任务的 P50 则分别从 **53.245 → 122.438 µs** 和 **54.064 → 106.410 µs**。A、D 的本地触发→入池 P50 均下降，同时 A 的取任务→完成执行准备 P50 从 **11.329 → 41.736 µs**。下表保留每个区间的尾延迟，便于识别这些中位数之外的变化。
"""


def task_timestamps(trace, session, function, stages, previous_finished):
    task = session["tasks"][function]
    task_id = task["task_id"]
    task_rows = trace.task[task_id]

    def matching(rows, stage, **fields):
        return one([row for row in rows if row["stage"] == stage
                    and all(row.get(key) == value for key, value in fields.items())], f"{task_id}/{stage}")

    timestamps = {f"T{number:02d}": row[NS] for number, row in stages.items()}
    timestamps["admitted"] = timestamps["T20"] if function in "BC" else timestamps["T06"]
    enqueue = stages[21]
    process = enqueue["process_role"]
    enqueue_fields = dict(process_role=process, enqueue_id=enqueue["enqueue_id"], result="Accepted")
    for name in ("task_queue.enqueue_start", "D03.lock_request", "D03.lock_acquired", "task_queue.enqueue_return"):
        timestamps[name] = matching(task_rows, name, **enqueue_fields)[NS]
    if enqueue["wake_state"] == "sent":
        timestamps["D03.signaled"] = matching(task_rows, "D03.signaled", **enqueue_fields)[NS]
    if stages[22]["wake_state"] == "matched":
        wake_id = stages[22]["wake_id"]
        if enqueue["wake_id"] != wake_id or "D03.signaled" not in timestamps:
            raise ValueError(f"{task_id} matched wake differs from enqueue")
        timestamps["worker.wake_observed"] = matching(task_rows, "worker.wake_observed",
                                                      process_role=process, wake_id=wake_id)[NS]

    timestamps["D01.return"] = matching(trace.data[task["data_addr"]], "D01.return", result="ok")[NS]
    timestamps["D15.finished"] = matching(task_rows, "D15.finished", process_role=process)[NS]
    output_gate = f"{function.lower()}-output"
    barrier = [row for row in task_rows if row.get("operation") == output_gate]
    timestamps["T25_without_output_barrier"] = timestamps["T25"]
    if barrier:
        enter = matching(barrier, "D16.enter")[NS]
        leave = matching(barrier, "D16.exit")[NS]
        if not timestamps["T24"] <= enter <= leave <= timestamps["T25"]:
            raise ValueError(f"{task_id} output barrier outside T24–T25")
        timestamps["T25_without_output_barrier"] -= leave - enter

    if function == "D":
        timestamps["C.finished_overlap"] = max(timestamps["T21"], min(timestamps["T22"], previous_finished))
        session_rows = trace.session[session["session_id"]]
        fields = dict(producer_task_id=task_id, data_addr=task["output_data_addr"], process_role=process)
        timestamps["data_sdk.put_start"] = matching(session_rows, "data_sdk.put_start", **fields)[NS]
        if matching(session_rows, "data_sdk.committed", **fields)[NS] != timestamps["T25"]:
            raise ValueError(f"{task_id} final output commit differs from T25")
    if function == "C":
        fields = dict(process_role=task["source"], result="NoCapacity")
        rejected = matching(task_rows, "task_queue.enqueue_start", **fields)
        timestamps["source.enqueue_start"] = rejected[NS]
        fields["enqueue_id"] = rejected["enqueue_id"]
        for suffix, event in (("lock_request", "D03.lock_request"), ("lock_acquired", "D03.lock_acquired"),
                              ("enqueue_return", "task_queue.enqueue_return")):
            timestamps[f"source.{suffix}"] = matching(task_rows, event, **fields)[NS]
    if function in "BC":
        for name in ("input.shm_start", "input.shm_end"):
            timestamps[name] = matching(task_rows, name, process_role=stages[10]["process_role"])[NS]
        timestamps["input.write_return"] = matching(
            task_rows, "input.write_return", request_id=stages[10]["request_id"], result="ok")[NS]
        transfer = trace.request[stages[17]["request_id"]]
        for name in ("transfer.copy_start", "D09.dest_staged", "D10.source_acked", "D13.return"):
            timestamps[name] = matching(transfer, name, transfer_id=stages[17]["transfer_id"])[NS]
        ack = task["output_ack"]
        delivery = trace.delivery[ack["delivery_id"]]
        settled = matching(delivery, "D14.settled", queue_id=ack["queue_id"])
        timestamps["D14.settled"] = settled[NS]
        for name in ("D14.call", "D14.return"):
            timestamps[name] = matching(delivery, name, request_id=settled["request_id"], queue_id=ack["queue_id"])[NS]
    return timestamps


def collect():
    samples = collections.defaultdict(list)
    for variant, capture in CAPTURES.items():
        env_path = (capture.parent if variant == "baseline" else capture) / "environment.json"
        env = json.loads(env_path.read_text())
        folders = sorted(capture.glob("round-*"))
        if len(folders) != 3 or env["mode"] != "1":
            raise ValueError(f"{variant} requires three formal rounds")
        for folder in folders:
            plane = json.loads((folder / "deployment.json").read_text())
            trace = Trace(folder / "raw-traces", plane, env["mode"])
            if trace.errors:
                raise ValueError(trace.errors)
            measured = [row for row in lines(folder / "sessions.ndjson.gz") if row["sample_phase"] == "measurement"]
            if len(measured) != 100 or len({row["session_id"] for row in measured}) != 100:
                raise ValueError(f"{folder} expected 100 unique measurement chains")
            for session in measured:
                if session["status"] != "PASS" or set(session["tasks"]) != set("ABCD"):
                    raise ValueError(f"{folder} incomplete session {session['session_id']}")
                previous_finished = None
                for function in "ABCD":
                    stages = trace.main_stages(session["tasks"][function], function)
                    timestamps = task_timestamps(trace, session, function, stages, previous_finished)
                    previous_finished = timestamps["D15.finished"]
                    for section, _, functions, intervals in SECTIONS:
                        if function not in functions:
                            continue
                        for label, start, end in intervals:
                            if (start not in timestamps or end not in timestamps) and {start, end} & OPTIONAL:
                                continue
                            duration = timestamps[end] - timestamps[start]
                            if duration < 0:
                                raise ValueError(f"{variant}/{function}/{session['session_id']}: negative {start}–{end}")
                            for scope in ("all", folder.name):
                                samples[section, function, label, scope, variant].append(duration)
                    if function in "BC":
                        total = timestamps["T21"] - timestamps["T05"]
                        for partition in (CROSS_GROUPS[:-1], CROSS_STEPS):
                            if sum(timestamps[end] - timestamps[start] for _, start, end in partition) != total:
                                raise ValueError(f"{session['session_id']}/{function} does not close to T21–T05")
    return samples


def generate(output, samples):
    def get(section, function, label, scope, variant):
        return stats(samples.get((section, function, label, scope, variant), []))

    def display(metrics):
        if not metrics:
            return "— (0/300)"
        pair = f"{metrics['p50'] / 1000:.3f} / {metrics['p99'] / 1000:.3f}"
        return pair if metrics["n"] == 300 else f"{pair} ({metrics['n']}/300)"

    markdown, records = [REPORT_NOTES.strip()], []
    for section, title, functions, intervals in SECTIONS:
        columns = [f"{fn} {variant}" for fn in functions for variant in ("历史", "最新有屏障", "最新无屏障")]
        markdown += ["", f"## {title}", "", "| 步骤 | 起止点 | " + " | ".join(columns) + " |",
                     "| --- | --- | " + " | ".join(["---:"] * len(columns)) + " |"]
        for label, start, end in intervals:
            cells = []
            for function in functions:
                for scope in ("all", "round-01", "round-02", "round-03"):
                    metrics = {variant: get(section, function, label, scope, variant) for variant in CAPTURES}
                    if scope == "all":
                        cells.extend(display(value) for value in metrics.values())
                    row = dict(section=section, function=function, step=label, start=start, end=end, round=scope)
                    for variant, values in metrics.items():
                        for field in ("n", "mean", "min", "p50", "p95", "p99", "max"):
                            row[f"{variant}_{field}" + ("" if field == "n" else "_ns")] = values.get(
                                field, 0 if field == "n" else "")
                    for field in ("p50", "p95", "p99"):
                        old = metrics["baseline"].get(field)
                        new = metrics["latest_blocked"].get(field)
                        row[f"blocked_delta_{field}_pct"] = round(100 * (new - old) / old, 4) if old and new is not None else ""
                    records.append(row)
            markdown.append(f"| {label} | `{start} → {end}` | " + " | ".join(cells) + " |")
    (output / "scheduling-breakdown.md").write_text("\n".join(markdown) + "\n")
    with (output / "scheduling-comparison.csv").open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(records[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(records)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=pathlib.Path, default=REPORT)
    generate(parser.parse_args().output, collect())
