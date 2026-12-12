"""Summarize the identical log-boundary single-chain overhead comparison."""

import argparse
import collections
import json
import pathlib
import runpy

analysis = runpy.run_path(str(pathlib.Path(__file__).with_name("v07-latency-analyze.py")))
stats = analysis["stats"]


# 读取实验分组证据并输出跟踪开销汇总。
# 返回：读取实验分组证据并输出跟踪开销汇总所得的结果。
def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=pathlib.Path)
    args = parser.parse_args()
    modes = ("baseline", "disabled", "main", "detail")
    summaries = {}
    for mode in modes:
        values = collections.defaultdict(list)
        invalid = []
        for file in sorted((args.results / mode).glob("round-*/result.json")):
            sample = json.loads(file.read_text())
            if sample["status"] != "PASS":
                invalid.append(sample)
                continue
            if "chain_elapsed_ns" in sample:
                values["chain_elapsed_ns"].append(sample["chain_elapsed_ns"])
            else:
                # 旧证据用 Debug 阶段测量逐任务延迟，保留原有统计口径。
                task_ns = 0
                for fn, task in sample["tasks"].items():
                    times = {event["msg"]: event.get("monotonic_raw_ns") for event in task["timeline"]}
                    span = times["Chain Worker calculated"] - times["Chain EventTriggerNotify entered"]
                    values[fn].append(span)
                    task_ns += span
                values["sum_task_ns"].append(task_ns)
            for role in sample["processes"]:
                before = sample["usage_before_submit"][role]
                after = sample["usage_after_settlement"][role]
                values[f"{role}_cpu_seconds"].append(after["cpu_seconds"] - before["cpu_seconds"])
                values[f"{role}_rss_bytes"].append(after["rss_bytes"])
            values["cpu_seconds"].append(sum(values[f"{role}_cpu_seconds"][-1] for role in sample["processes"]))
            values["rss_bytes"].append(sum(values[f"{role}_rss_bytes"][-1] for role in sample["processes"]))
        summaries[mode] = {"stats": {key: stats(rows) for key, rows in values.items()}, "invalid": invalid}
    for mode in modes:
        if mode == "baseline":
            continue
        current = summaries[mode]["stats"]
        baseline = summaries["baseline"]["stats"]
        disabled = summaries["disabled"]["stats"]
        for label, reference in (("baseline", baseline), ("disabled", disabled)):
            summaries[mode][f"difference_from_{label}_pct"] = {
                key: {p: 100 * (result[p] / reference[key][p] - 1)
                      for p in ("mean", "p50", "p95", "p99") if reference[key][p]}
                for key, result in current.items() if key in reference}
    analysis["dump"](args.results / "overhead-summary.json", summaries)
    analysis["table"](args.results / "overhead-summary.csv", [
        dict(mode=mode, metric=key, **result)
        for mode, summary in summaries.items() for key, result in summary["stats"].items()])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
