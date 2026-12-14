#!/usr/bin/env python3
"""Validate and summarize the real-chain T02→T03 publisher-context closure experiment."""

import argparse
import csv
import gzip
import json
import math
import pathlib
import statistics


def need(ok, message):
    if not ok:
        raise RuntimeError(str(message))


def read_jsonl_gz(path):
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        return [json.loads(line) for line in stream if line.strip()]


def quantile(values, p):
    ordered = sorted(values)
    return ordered[max(0, math.ceil(p * len(ordered)) - 1)]


def stats_us(values):
    values = list(values)
    if not values:
        return {}
    return {
        "n": len(values),
        "mean_us": statistics.fmean(values) / 1000,
        "p50_us": quantile(values, .50) / 1000,
        "p95_us": quantile(values, .95) / 1000,
        "p99_us": quantile(values, .99) / 1000,
        "max_us": max(values) / 1000,
    }


def average_ranks(values):
    order = sorted(range(len(values)), key=values.__getitem__)
    ranks = [0.0] * len(values)
    index = 0
    while index < len(order):
        end = index + 1
        while end < len(order) and values[order[end]] == values[order[index]]:
            end += 1
        rank = (index + 1 + end) / 2
        for pos in range(index, end):
            ranks[order[pos]] = rank
        index = end
    return ranks


def correlation(x, y):
    if len(x) < 3:
        return None
    rx, ry = average_ranks(x), average_ranks(y)
    mx, my = statistics.fmean(rx), statistics.fmean(ry)
    numerator = sum((a - mx) * (b - my) for a, b in zip(rx, ry))
    dx = math.sqrt(sum((a - mx) ** 2 for a in rx))
    dy = math.sqrt(sum((b - my) ** 2 for b in ry))
    return numerator / (dx * dy) if dx and dy else None


def gap_bin(ns):
    if ns < 1_000:
        return "<1us"
    if ns < 5_000:
        return "1-5us"
    if ns < 20_000:
        return "5-20us"
    if ns < 100_000:
        return "20-100us"
    if ns < 1_000_000:
        return "100us-1ms"
    if ns < 10_000_000:
        return "1-10ms"
    return ">=10ms"


def load_one(root, condition, output_rows):
    root = pathlib.Path(root).resolve(strict=True)
    env = json.loads((root / "environment.json").read_text(encoding="utf-8"))
    need(env.get("root_cause_trace") is True, (root, "root-cause trace not enabled"))
    delay_ms = int(env.get("root_cause_delay_ms", -1))
    need(delay_ms >= 0, (root, "missing root_cause_delay_ms"))
    if condition == "baseline":
        need(delay_ms == 0, (root, "baseline must use zero injected delay"))
    else:
        need(delay_ms > 0, (root, "intervention must use a positive injected delay"))

    run_rows = []
    for folder in sorted(root.glob("round-*")):
        outcome = json.loads((folder / "run.json").read_text(encoding="utf-8"))
        need("error" not in outcome and "cleanup_error" not in outcome, (folder, outcome))
        counts = outcome.get("counts", {})
        for phase in ("warmup", "measurement"):
            count = counts.get(phase, {})
            need(count.get("planned") == count.get("functional_pass") and
                 count.get("attempted") == count.get("planned") and count.get("failed") == 0,
                 (folder, phase, count))

        sessions = read_jsonl_gz(folder / "sessions.ndjson.gz")
        session_meta = {r["session_id"]: r for r in sessions}
        need(len(session_meta) == len(sessions), (folder, "duplicate session IDs"))
        records = read_jsonl_gz(folder / "raw-traces" / "business-1.ndjson.gz")
        events = [r for r in records if r.get("stage") in ("T01", "T02", "T03")
                  and r.get("publisher_context")]
        need(events, (folder, "no publisher-context trace records"))

        # Verify the complete per-process/per-actor history, including non-target
        # publications that may be the immediately preceding operation for D.
        histories = {}
        for row in events:
            if row["stage"] != "T03":
                continue
            ctx = row["publisher_context"]
            key = (row.get("process_id", ""), ctx["actor"])
            histories.setdefault(key, []).append(row)
        for key, history in histories.items():
            history.sort(key=lambda r: r["publisher_context"]["sequence"])
            previous = None
            for expected, row in enumerate(history, 1):
                ctx = row["publisher_context"]
                need(ctx["sequence"] == expected, (folder, key, "publisher sequence gap", ctx))
                need(not ctx.get("context_error"), (folder, key, ctx.get("context_error")))
                need(ctx["t03_ns"] == row["timestamp_ns"] and
                     ctx["t03_context_end_ns"] >= row["timestamp_ns"] and
                     ctx["t03_context_capture_ns"] == ctx["t03_context_end_ns"] - row["timestamp_ns"] and
                     ctx["t03_tid"] > 0 and ctx["t03_cpu"] >= 0 and
                     ctx["t01_tid"] > 0 and ctx["t01_cpu"] >= 0,
                     (folder, key, "invalid T03 execution context", ctx))
                if previous is None:
                    need(ctx["previous_t03_ns"] == 0 and ctx["previous_context_end_ns"] == 0 and
                         ctx.get("previous_sequence", 0) == 0,
                         (folder, key, "first operation unexpectedly has previous state", ctx))
                else:
                    prev_ctx = previous["publisher_context"]
                    need(ctx["previous_sequence"] == prev_ctx["sequence"] and
                         ctx["previous_t03_ns"] == previous["timestamp_ns"] and
                         ctx["previous_context_end_ns"] == prev_ctx["t03_context_end_ns"] and
                         ctx["previous_bucket"] == previous.get("result") and
                         ctx["previous_session_id"] == previous.get("session_id"),
                         (folder, key, "previous-operation linkage mismatch", ctx, previous))
                previous = row

        by_op = {}
        for row in events:
            bucket = row.get("result")
            if bucket not in ("input", "c_result"):
                continue
            key = (row.get("session_id", ""), bucket, row.get("data_addr", ""))
            by_op.setdefault(key, {})[row["stage"]] = row

        for session_id, meta in session_meta.items():
            for bucket, function, actor in (("input", "A", "control"), ("c_result", "D", "worker")):
                found = [(key, value) for key, value in by_op.items()
                         if key[0] == session_id and key[1] == bucket]
                need(len(found) == 1, (folder, session_id, bucket, len(found)))
                (key, stages), = found
                need(set(stages) == {"T01", "T02", "T03"}, (folder, session_id, bucket, stages.keys()))
                t01, t02, t03 = (stages[name] for name in ("T01", "T02", "T03"))
                ctx1, ctx2, ctx3 = (r["publisher_context"] for r in (t01, t02, t03))
                need(t01["timestamp_ns"] <= t02["timestamp_ns"] <= t03["timestamp_ns"],
                     (folder, session_id, bucket, "T01/T02/T03 order"))
                need(ctx1["actor"] == actor and ctx2["actor"] == actor and ctx3["actor"] == actor and
                     ctx1["sequence"] == ctx2["sequence"] == ctx3["sequence"] and
                     ctx1["t01_ns"] == t01["timestamp_ns"] == ctx2["t01_ns"] == ctx3["t01_ns"] and
                     ctx1["previous_t03_ns"] == ctx3["previous_t03_ns"] and
                     ctx1["preceding_gap_ns"] == ctx3["preceding_gap_ns"] and
                     ctx3["t03_ns"] == t03["timestamp_ns"] and
                     ctx3["t03_context_end_ns"] >= t03["timestamp_ns"],
                     (folder, session_id, bucket, "boundary/context mismatch", ctx1, ctx2, ctx3))
                need(not ctx3.get("context_error"), (folder, session_id, bucket, ctx3.get("context_error")))
                need(ctx3["t01_tid"] > 0 and ctx3["t01_cpu"] >= 0 and
                     ctx3["t03_tid"] > 0 and ctx3["t03_cpu"] >= 0,
                     (folder, session_id, bucket, "missing TID/CPU", ctx3))
                if ctx3["previous_t03_ns"]:
                    need(ctx3["preceding_gap_ns"] == t01["timestamp_ns"] - ctx3["previous_t03_ns"] and
                         ctx3["preceding_gap_net_ns"] ==
                         t01["timestamp_ns"] - ctx3["previous_context_end_ns"] -
                         ctx3["t01_context_capture_ns"],
                         (folder, session_id, bucket, "gap arithmetic mismatch", ctx3))
                else:
                    need(meta["sample_phase"] == "warmup" and ctx3["preceding_gap_ns"] == 0,
                         (folder, session_id, bucket, "missing prior T03 outside first warmup", ctx3))
                injected = ctx3["injected_delay_ns"]
                need((injected == 0) if condition == "baseline" else injected >= delay_ms * 900_000,
                     (folder, session_id, bucket, "injected delay not observed", injected, delay_ms))

                item = {
                    "condition": condition, "delay_ms": delay_ms, "round": int(folder.name.split("-")[-1]),
                    "phase": meta["sample_phase"], "chain_index": meta["chain_index"], "session_id": session_id,
                    "function": function, "bucket": bucket, "actor": actor, "data_addr": key[2],
                    "latency_ns": t03["timestamp_ns"] - t02["timestamp_ns"],
                    "preceding_gap_ns": ctx3["preceding_gap_ns"],
                    "preceding_gap_net_ns": ctx3["preceding_gap_net_ns"],
                    "injected_delay_ns": injected, "t01_context_capture_ns": ctx3["t01_context_capture_ns"],
                    "t03_context_capture_ns": ctx3["t03_context_capture_ns"],
                    "previous_bucket": ctx3.get("previous_bucket", ""),
                    "previous_session_id": ctx3.get("previous_session_id", ""),
                    "previous_sequence": ctx3.get("previous_sequence", 0),
                    "previous_tid": ctx3["previous_t03_tid"], "previous_cpu": ctx3["previous_t03_cpu"],
                    "t01_tid": ctx3["t01_tid"], "t01_cpu": ctx3["t01_cpu"],
                    "t03_tid": ctx3["t03_tid"], "t03_cpu": ctx3["t03_cpu"],
                    "same_tid_from_previous": int(ctx3["previous_t03_tid"] == ctx3["t01_tid"])
                        if ctx3["previous_t03_ns"] else "",
                    "same_cpu_from_previous": int(ctx3["previous_t03_cpu"] == ctx3["t01_cpu"])
                        if ctx3["previous_t03_ns"] else "",
                    "same_tid_within_operation": int(ctx3["t01_tid"] == ctx3["t03_tid"]),
                    "same_cpu_within_operation": int(ctx3["t01_cpu"] == ctx3["t03_cpu"]),
                }
                run_rows.append(item)
        need(len([r for r in run_rows if r["round"] == int(folder.name.split("-")[-1])]) ==
             2 * len(sessions), (folder, "A/D sample count mismatch"))
        print(f"Verified {condition} {folder.name}: {len(sessions)} chains, "
              f"{len(events)} publisher boundary records", flush=True)

    output_rows.extend(run_rows)
    return delay_ms


def summarize(rows, output):
    summary, bins = [], []
    for condition in ("baseline", "intervention"):
        for function in ("A", "D"):
            selected = [r for r in rows if r["condition"] == condition and
                        r["function"] == function and r["phase"] == "measurement"]
            need(selected, (condition, function, "no formal samples"))
            lat = [r["latency_ns"] for r in selected]
            gaps = [r["preceding_gap_net_ns"] for r in selected if r["preceding_gap_net_ns"] > 0]
            summary.append({
                "condition": condition, "function": function, "actor": selected[0]["actor"],
                **{f"latency_{k}": v for k, v in stats_us(lat).items()},
                **{f"gap_net_{k}": v for k, v in stats_us(gaps).items()},
                "spearman_gap_latency": correlation(gaps, [r["latency_ns"] for r in selected
                    if r["preceding_gap_net_ns"] > 0]),
                "same_tid_from_previous_pct": 100 * statistics.fmean(
                    r["same_tid_from_previous"] for r in selected if r["same_tid_from_previous"] != ""),
                "same_cpu_from_previous_pct": 100 * statistics.fmean(
                    r["same_cpu_from_previous"] for r in selected if r["same_cpu_from_previous"] != ""),
                "same_tid_within_operation_pct": 100 * statistics.fmean(
                    r["same_tid_within_operation"] for r in selected),
                "same_cpu_within_operation_pct": 100 * statistics.fmean(
                    r["same_cpu_within_operation"] for r in selected),
                "injected_delay_p50_us": quantile([r["injected_delay_ns"] for r in selected], .50) / 1000,
                "t01_context_capture_p50_us": quantile([r["t01_context_capture_ns"] for r in selected], .50) / 1000,
                "t03_context_capture_p50_us": quantile([r["t03_context_capture_ns"] for r in selected], .50) / 1000,
            })
            grouped = {}
            for row in selected:
                grouped.setdefault(gap_bin(row["preceding_gap_net_ns"]), []).append(row["latency_ns"])
            for name, values in sorted(grouped.items()):
                bins.append({"condition": condition, "function": function, "gap_bin": name,
                             **stats_us(values)})

    comparisons = []
    for function in ("A", "D"):
        base = next(r for r in summary if r["condition"] == "baseline" and r["function"] == function)
        intervention = next(r for r in summary if r["condition"] == "intervention" and r["function"] == function)
        comparisons.append({
            "function": function,
            "baseline_latency_p50_us": base["latency_p50_us"],
            "intervention_latency_p50_us": intervention["latency_p50_us"],
            "latency_p50_delta_us": intervention["latency_p50_us"] - base["latency_p50_us"],
            "baseline_gap_p50_us": base["gap_net_p50_us"],
            "intervention_gap_p50_us": intervention["gap_net_p50_us"],
            "gap_p50_delta_us": intervention["gap_net_p50_us"] - base["gap_net_p50_us"],
            "baseline_spearman": base["spearman_gap_latency"],
            "intervention_spearman": intervention["spearman_gap_latency"],
        })

    for name, data in (("samples.csv", rows), ("summary.csv", summary),
                       ("gap-bins.csv", bins), ("comparison.csv", comparisons)):
        with (output / name).open("w", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(data[0]))
            writer.writeheader()
            writer.writerows(data)

    lines = [
        "# T02→T03 最后一次根因闭环实验",
        "",
        "所有正式样本均来自真实 A→B→C→D 链路。单位为 µs；分位数使用最近秩。",
        "A 对应 input/Control 发布；D 对应 c_result/Worker 发布。",
        "",
        "## 汇总",
        "",
        "|条件|函数|N|T02→T03 P50|P95|P99|前序净间隔 P50|Spearman|",
        "|---|---|---:|---:|---:|---:|---:|---:|",
    ]
    for r in summary:
        lines.append(f"|{r['condition']}|{r['function']}|{r['latency_n']}|"
                     f"{r['latency_p50_us']:.3f}|{r['latency_p95_us']:.3f}|{r['latency_p99_us']:.3f}|"
                     f"{r['gap_net_p50_us']:.3f}|{r['spearman_gap_latency']}|")
    lines += ["", "## 干预对照", "",
              "|函数|延迟 P50 基线|延迟 P50 干预|延迟变化|前序间隔 P50 基线|前序间隔 P50 干预|",
              "|---|---:|---:|---:|---:|---:|"]
    for r in comparisons:
        lines.append(f"|{r['function']}|{r['baseline_latency_p50_us']:.3f}|"
                     f"{r['intervention_latency_p50_us']:.3f}|{r['latency_p50_delta_us']:.3f}|"
                     f"{r['baseline_gap_p50_us']:.3f}|{r['intervention_gap_p50_us']:.3f}|")
    lines += [
        "",
        "## 判读边界",
        "",
        "- preceding_gap_ns 是上一次 T03 到本次 T01 的实际间隔。",
        "- preceding_gap_net_ns 扣除了上一次 T03 后采集 TID/CPU 的诊断开销。",
        "- T03 的 TID/CPU 在精确 T03 时间戳之后立即采样；context_capture_ns 单独报告该开销。",
        "- 干预只在 input 与 c_result 发布前注入等待，发生在本次 T01 之前，不进入 T02→T03。",
        "- 间隔与时延相关、以及 50ms 干预后的变化是因果证据的一部分；不能单凭相关系数把机制进一步归因到 CPU Cache 或 Go Scheduler。",
        "",
        "详细样本见 samples.csv，间隔分桶见 gap-bins.csv，对照见 comparison.csv。",
    ]
    (output / "README.md").write_text("\\n".join(lines) + "\\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", action="append", required=True, type=pathlib.Path)
    parser.add_argument("--intervention", action="append", required=True, type=pathlib.Path)
    parser.add_argument("--results", required=True, type=pathlib.Path)
    args = parser.parse_args()
    args.results.mkdir(parents=True, exist_ok=True)
    rows = []
    for path in args.baseline:
        load_one(path, "baseline", rows)
    for path in args.intervention:
        load_one(path, "intervention", rows)
    for condition in ("baseline", "intervention"):
        for function in ("A", "D"):
            found = [r for r in rows if r["condition"] == condition and r["function"] == function
                     and r["phase"] == "measurement"]
            need(found, (condition, function, "missing measurement rows"))
    summarize(rows, args.results)
    print(f"Root-cause closure verification PASS: {len(rows)} A/D operations", flush=True)


if __name__ == "__main__":
    main()
