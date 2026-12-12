"""Compare baseline and instrumented binaries using identical single-chain controls."""

import argparse
import pathlib
import runpy
import tempfile
import traceback

base = runpy.run_path(str(pathlib.Path(__file__).with_name("v07-chain.py")))
ChainRound = base["ChainRound"]


class SingleChain(ChainRound):
    # 采样试验进程的资源使用情况。
    # 返回：采样试验进程的资源使用情况所得的结果。
    def usage(self):
        process_usage = base["shared"]["process_usage"]
        return {name: dict(zip(("cpu_seconds", "rss_bytes"), process_usage(child.pid)))
                for name, child in self.children.items()}

    # 运行一轮用于对照的负载。
    def execute(self):
        self.prepare()
        self.begin_session()
        self.result["usage_before_submit"] = self.usage()
        self.execute_chain()
        self.settle_workers()
        self.result["usage_after_settlement"] = self.usage()


# 解析开销测试参数并启动采样。
# 返回：解析开销测试参数并启动采样所得的结果。
def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=pathlib.Path, required=True)
    parser.add_argument("--instrumented", type=pathlib.Path, required=True)
    parser.add_argument("--delegated-path", type=pathlib.Path, required=True)
    parser.add_argument("--results", type=pathlib.Path, required=True)
    parser.add_argument("--samples", type=int, default=30)
    args = parser.parse_args()
    base["need"](args.samples > 0, "samples must be positive")
    environment = base["preflight"](args.delegated_path)
    args.results.mkdir(parents=True)
    base["write_json"](args.results / "environment.json", dict(environment, log_level="INFO"))
    builds = {"baseline": (args.baseline, "0"), "disabled": (args.instrumented, "0"),
              "main": (args.instrumented, "1"), "detail": (args.instrumented, "detail")}
    modes = list(builds)
    results = {name: [] for name in modes}
    for index in range(1, args.samples + 1):
        # Rotate the order so each mode sees comparable experiment drift.
        offset = (index - 1) % len(modes)
        for mode in modes[offset:] + modes[:offset]:
            build, trace = builds[mode]
            evidence = args.results / mode / f"round-{index:02d}"
            evidence.mkdir(parents=True)
            with tempfile.TemporaryDirectory(prefix="ph-ovh-", dir="/tmp") as directory:
                trial = SingleChain(build, pathlib.Path(directory), evidence, args.delegated_path, index, log_level="INFO")
                trial.deploy.env.update(PHEROMONE_PERF_TRACE=trace, PHEROMONE_PERF_CAPACITY="16384")
                errors = {}
                try:
                    trial.execute()
                    trial.validate_performance()
                    trial.reclaim_data()
                except Exception:
                    errors[trial.phase] = traceback.format_exc()
                finally:
                    try:
                        trial.close()
                    except Exception:
                        errors["cleanup"] = traceback.format_exc()
                    trial.result.update(status="FAIL" if errors else "PASS", errors=errors)
                    trial.save()
            results[mode].append(trial.result)
            print(f"Overhead {index}/{args.samples} {mode} {trial.result['status']}", flush=True)
            for error in errors.values():
                print(error, flush=True)
    for mode, rows in results.items():
        base["write_summary"](args.results / mode, rows)
    return int(any(r["status"] != "PASS" for rows in results.values() for r in rows))


if __name__ == "__main__":
    raise SystemExit(main())
