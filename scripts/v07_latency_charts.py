"""Publication figures for the continuous V0.7 scheduling experiment."""

from collections import defaultdict
from pathlib import Path
from statistics import fmean

import matplotlib

matplotlib.use("Agg")
matplotlib.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.spines.top": False,
                            "axes.spines.right": False, "svg.fonttype": "none"})
import matplotlib.pyplot as plt
import numpy as np

COLORS = ["#1b6c8e", "#2b8c7e", "#a46330", "#80579d", "#bb584f", "#7d8970", "#566782", "#a89b75"]
LABELS = {
    "data_write": "Data write", "ready_notice": "Ready notice", "trigger_match": "Trigger match",
    "task_build": "Task creation", "dispatch_enqueue": "Dispatch & pool", "worker_wait": "Worker wait",
    "data_read": "Data read", "function": "Function body",
    "S1_source_admission": "Source admission", "S2_router_to_input": "Router → Input",
    "S3_input_to_node": "Input → Node", "S4_node_decision": "Node decision",
    "S5_node_to_target": "Node → target", "S6_target_admission": "Target admission",
}
FOUR = ("A local", "B CPU-limited", "C pool full", "D local")
CROSS = ("B CPU-limited", "C pool full")


# 计算样本中指定指标的均值。
# 参数：samples 为样本集合或预期样本数量；key 为记录索引使用的字段。
# 返回：指标均值。
def mean(samples, key):
    return fmean(row[key] for row in samples if row.get(key) is not None)


# 按函数身份对分析行分组。
# 参数：rows 为待筛选、汇总或输出的行。
# 返回：按函数身份对分析行分组所得的结果。
def by_function(rows):
    return {func: [r for r in rows if r.get("func_name") == func and r["sample_phase"] == "measurement"]
            for func in "ABCD"}


# 从样本计算所需分位值。
# 参数：values 为提交的批次数据或采样值集合；p 为目标分位比例。
# 返回：分位值。
def quantile(values, p):
    from math import ceil

    return sorted(values)[ceil(len(values) * p) - 1]


# 根据正式和细分结果绘制链路图表。
# 参数：root 为工程或证据根目录；formal 为正式采样分析结果；detail 为细分阶段分析结果。
def draw(root, formal, detail):
    out = Path(root) / "charts"
    out.mkdir(exist_ok=True)
    tasks = by_function(formal["tasks"])
    cross = by_function(formal["cross"])
    n = ", ".join(f"{k}={len(v)}" for k, v in tasks.items())
    d = by_function(detail["node"]) if detail else {}
    dn = ", ".join(f"{k}={len(v)}" for k, v in d.items() if v)

    # 统一设置图表标签并保存到输出目录。
    # 参数：fig 为要保存的图对象；ax 为当前图的绘图区；name 为角色、套接字或输出的名称；title 为用于定位异常或显示的标题；note 为记录图表采样范围的说明；xlabel 为横轴显示名称；ylabel 为纵轴显示名称。
    def save(fig, ax, name, title, note, xlabel=None, ylabel=None):
        ax.set_title(title, loc="left", fontweight="bold", pad=13)
        if xlabel:
            ax.set_xlabel(xlabel)
        if ylabel:
            ax.set_ylabel(ylabel)
        ax.grid(axis="y", alpha=.2)
        ax.set_axisbelow(True)
        fig.text(.02, .02, note, fontsize=8, color="#455362")
        fig.tight_layout(rect=(0, .07, 1, 1))
        path = out / (name + ".svg")
        fig.savefig(path, metadata={"Date": None})
        path.write_text("\n".join(line.rstrip() for line in path.read_text().splitlines()) + "\n")
        plt.close(fig)

    # 按函数和指标绘制分组图表。
    # 参数：samples 为样本集合或预期样本数量；funcs 为需要展示的函数列表；keys 为待展示或计算的指标字段；labels 为分组指标的显示名称；title 为用于定位异常或显示的标题；name 为角色、套接字或输出的名称；note 为记录图表采样范围的说明；size 为画布宽高。
    def grouped(samples, funcs, keys, labels, title, name, note, size=(9, 4.6)):
        fig, ax = plt.subplots(figsize=size)
        x = np.arange(len(keys))
        width = .72 / len(funcs)
        for slot, func in enumerate(funcs):
            ax.bar(x + (slot - (len(funcs) - 1) / 2) * width,
                   [mean(samples[func], k) / 1000 if any(k in r for r in samples[func]) else np.nan for k in keys],
                   width, label=CROSS[slot], color=COLORS[slot])
        ax.set_xticks(x, labels, rotation=27, ha="right")
        ax.legend(frameon=False)
        save(fig, ax, name, title, note, ylabel="Mean (µs)")

    fig, ax = plt.subplots(figsize=(9, 4.8))
    left = np.zeros(4)
    # 按任务和阶段比较核心耗时指标，各颜色与阶段对应。
    for k, metric in enumerate(list(LABELS)[:8]):
        heights = np.array([mean(tasks[fn], metric) / 1000 for fn in "ABCD"])
        ax.bar(FOUR, heights, bottom=left, label=LABELS[metric], color=COLORS[k])
        left += heights
    ax.legend(frameon=False, ncol=2, loc="upper right")
    save(fig, ax, "01-task-stages", "Mean task latency by stage",
         f"Main capture | n {n} | T01–T24 | output commits and test barriers excluded", ylabel="Mean (µs)")

    fig, ax = plt.subplots(figsize=(9, 4.8))
    x = np.arange(4)
    width = .18
    for i, fn in enumerate("ABCD"):
        xs = [r["schedule"] for r in tasks[fn]]
        values = [fmean(xs), *(quantile(xs, p) for p in (.50, .95, .99))]
        ax.bar(x + (i - 1.5) * width, np.array(values) / 1000, width=width, label=FOUR[i], color=COLORS[i])
    ax.set_xticks(x, ("Mean", "P50", "P95", "P99"))
    ax.legend(frameon=False)
    save(fig, ax, "02-scheduling", "Scheduling latency by route", f"Main capture | n {n} | T03–T21 | nearest rank",
         ylabel="Latency (µs)")

    fig, ax = plt.subplots(figsize=(9.5, 3.6))
    boundary = np.zeros(2)
    for j, key in enumerate(k for k in LABELS if k.startswith("S")):
        percentages = np.array([100 * mean(cross[fn], key) / mean(cross[fn], "cross_total") for fn in "BC"])
        ax.barh(CROSS, percentages, left=boundary, label=LABELS[key], color=COLORS[j])
        boundary += percentages
    ax.set_xlim(0, 100)
    ax.legend(loc="upper center", bbox_to_anchor=(.5, -.23), ncol=3, frameon=False)
    save(fig, ax, "03-cross-six", "Cross-process scheduling share",
         f"Main capture | n B={len(cross['B'])}, C={len(cross['C'])} | stage mean / T05–T21 mean", "Share (%)")

    fine = ["source_resource", "source_failure", "forward_pending", "pending_rpc", "write_ipc_shm", "input_notify_receive",
            "node_validation", "node_candidates", "output_selection", "transfer_request", "transfer_ipc_prepare",
            "transaction_commit", "ack_output_ready", "output_notify_receive", "target_resource", "target_pool"]
    if formal["cross"] and formal["cross"][0].get("queue_backend") == "shared":
        names = {"pending_rpc": "pending_to_write", "write_ipc_shm": "shared_write_to_ready",
                 "transfer_ipc_prepare": "shared_transfer_prepare"}
        fine = [names.get(key, key) for key in fine]
    grouped(cross, "BC", fine, [f"T{i:02}–T{i+1:02}\n{key.replace('_', ' ')}" for i, key in enumerate(fine, 5)],
            "Cross-process scheduling in 16 intervals", "04-cross-fine",
            f"Main capture | n B={len(cross['B'])}, C={len(cross['C'])} | T05–T21 | intervals sum per task", (14.8, 6.2))

    if detail:
        keys = ["validate", "load_lock_wait", "scan_and_score", "score", "sort", "output_check"]
        grouped(d, "BC", keys, ["Validate", "Load lock", "Scan + score", "Score (subset)", "Sort", "Output writable"],
                "Node candidate selection", "05-node", f"Detail capture | n {dn} | at most one candidate; score is included in scan")
        shared = detail["transfer"] and detail["transfer"][0].get("queue_backend") == "shared"
        keys = ["shared_prepare", "shared_transaction_entry"] if shared else ["rpc_prepare", "service_lock_wait"]
        labels = ["Shared prepare", "Transaction entry"] if shared else ["RPC prepare", "Service lock"]
        keys += ["validate", "prepared", "dest_staged", "committed", "source_acked", "output_published", "output_notify_receive"]
        labels += ["Validate", "Prepared", "Dest staged", "Committed", "Source ACK", "Output ready", "Notify + receive"]
        note = "transaction entry is within shared prepare" if shared else "service lock is within RPC prepare"
        grouped(by_function(detail["transfer"]), "BC", keys, labels,
                "Transfer transaction and target delivery", "06-transfer",
                f"Detail capture | n {dn} | {note}; validation is within Prepared", (11, 5.2))


    fig, ax = plt.subplots(figsize=(9, 4.9))
    for i, fn in enumerate("ABCD"):
        values = sorted(row["task_e2e"] / 1000 for row in tasks[fn])
        ax.step(values, np.arange(1, len(values) + 1) / len(values), where="post", label=FOUR[i], color=COLORS[i], lw=1.7)
    ax.set_xscale("log")
    ax.set_ylim(0, 1.01)
    ax.legend(frameon=False)
    save(fig, ax, "07-e2e-cdf", "Task end-to-end latency distribution",
         f"Main capture | n {n} | T03–T24 | empirical CDF, log-scale latency", "Latency (µs)", "Cumulative proportion")

    if detail:
        fig, ax = plt.subplots(figsize=(9, 4.7))
        values = defaultdict(list)
        for row in detail["probes"]:
            if row["sample_phase"] == "measurement" and "probe_ns" in row:
                values[row["cache"]].append(row["probe_ns"])
        labels = ["hit", "self_sample", "wait_sample"]
        counts = [len(values[label]) for label in labels]
        for j, p in enumerate((.5, .95, .99)):
            xs = [quantile(values[l], p) / 1000 if values[l] else np.nan for l in labels]
            ax.bar(np.arange(3) + (j - 1) * .24, xs, width=.23, label=f"P{int(p * 100)}", color=COLORS[j])
        ax.set_xticks(range(3), [f"{label.replace('_', ' ')}\nn={count}" for label, count in zip(labels, counts)])
        ax.legend(frameon=False)
        save(fig, ax, "08-probe-cache", "Resource Probe latency by cache outcome",
             "Detail capture | source + target Probe Read calls | nearest rank | empty categories have zero observed samples",
             ylabel="Latency (µs)")

    fig, ax = plt.subplots(figsize=(9, 4.7))
    rounds = sorted({row["round"] for row in formal["chains"]})
    for i, number in enumerate(rounds):
        warm = [row for row in formal["chains"] if row["sample_phase"] == "warmup" and row["round"] == number]
        ax.plot([r["chain_index"] for r in warm], [r["dispatch_ns"] / 1000 for r in warm],
                label=f"Round {number} (n={len(warm)})", color=COLORS[i], lw=1, alpha=.86)
    ax.legend(frameon=False)
    save(fig, ax, "09-warmup", "Scheduling through full-chain warmup",
         "Main capture | sum of the four T03–T21 intervals for each valid warmup session", "Warmup session", "Scheduling (µs)")

    fig, ax = plt.subplots(figsize=(9, 4.7))
    for i, number in enumerate(rounds):
        xs = [r["dispatch_ns"] for r in formal["chains"] if r["sample_phase"] == "measurement" and r["round"] == number]
        ax.plot([0, 1, 2, 3], [v / 1000 for v in [fmean(xs), *(quantile(xs, p) for p in (.5, .95, .99))]],
                "o-", label=f"Round {number} (n={len(xs)})", color=COLORS[i])
    ax.set_xticks(range(4), ("Mean", "P50", "P95", "P99"))
    ax.legend(frameon=False)
    save(fig, ax, "10-round-stability", "Scheduling stability across deployments",
         "Main capture | sum of the four T03–T21 intervals per measurement chain | nearest rank", ylabel="Scheduling (µs)")
