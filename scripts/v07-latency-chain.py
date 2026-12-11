"""Run consecutive, fully settled A→B→C→D sessions in each Linux deployment."""

import argparse
import csv
import datetime
import gzip
import json
import os
import pathlib
import runpy
import shutil
import signal
import socket
import struct
import tempfile
import traceback
import uuid

base = runpy.run_path(str(pathlib.Path(__file__).with_name("v07-chain.py")))
ChainRound, need, read, raw = (base[key] for key in ("ChainRound", "need", "read", "raw"))
write_json = base["write_json"]
BUSINESSES = base["BUSINESSES"]


def utc():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def compress(source, target):
    with source.open("rb") as reader, gzip.open(target, "wb", compresslevel=4) as writer:
        shutil.copyfileobj(reader, writer)


class Observer:
    """One read-only control connection for all settlement checks in a round."""

    def __init__(self, path):
        self.socket = socket.socket(socket.AF_UNIX)
        self.socket.settimeout(2)
        self.socket.connect(str(path))
        self.file = self.socket.makefile("rb")
        self.identity = uuid.uuid4().hex
        self.sequence = 0

    def call(self, method, payload):
        self.sequence += 1
        request_id = f"{self.identity}:{self.sequence}"
        request = dict(protocol_version=1, client_instance_id=self.identity, request_sequence=self.sequence,
                       request_created_monotonic_raw_ns=raw(), request_id=request_id,
                       message_type=method, payload=payload)
        wire = json.dumps(request).encode()
        self.socket.sendall(struct.pack(">I", len(wire)) + wire)
        while True:
            size = struct.unpack(">I", self.file.read(4))[0]
            response = json.loads(self.file.read(size))
            if response["message_type"] == "RESPONSE":
                need(response["request_id"] == request_id and response["success"], response)
                return response.get("payload")

    def close(self):
        self.file.close()
        self.socket.close()


class LatencyRound(ChainRound):
    def __init__(self, build, run, evidence, parent, number, mode, capacity):
        super().__init__(build, run, evidence, parent, number)
        self.observer = None
        self.deploy.env.update(PHEROMONE_PERF_TRACE=mode, PHEROMONE_PERF_CAPACITY=str(capacity))
        self.clock_domain = {kind: os.readlink(f"/proc/self/ns/{kind}") for kind in ("time", "pid")}
        self.boot_id = read(pathlib.Path("/proc/sys/kernel/random/boot_id"))
        self.index = 0
        self.control_records = []
        self.load_counts = {"Chain CPU load started": 0, "Chain CPU load stopped": 0}

    def collect(self):
        prior = len(self.records)
        super().collect()
        for record in self.records[prior:]:
            message = record["msg"]
            if message in self.load_counts:
                self.load_counts[message] += 1

    def start(self, name, *args):
        super().start(name, *args)
        identity = self.result["processes"][name]
        pid = identity["pid"]
        namespaces = {kind: os.readlink(f"/proc/{pid}/ns/{kind}") for kind in self.clock_domain}
        need(namespaces == self.clock_domain, (namespaces, self.clock_domain))
        identity.update(node_boot_id=self.boot_id, namespaces=namespaces)

    def control(self, name, action, **fields):
        fields.setdefault("session_id", self.session)
        self.control_records.append(dict(timestamp_ns=raw(), process=name, action=action, **fields))
        super().control(name, action, **fields)

    def settled_queues(self):
        if self.observer is None:
            self.observer = Observer(self.run / "queue.sock")
        lanes = [(base["INPUT_QUEUE"], 1, 128)] + [(q["queue_id"], q["queue_generation"], q["capacity"])
                                                  for q in self.result["registered_outputs"]]
        snapshots = []
        for queue_id, generation, capacity in lanes:
            payload = dict(queue_id=queue_id, queue_generation=generation)
            snapshot = self.observer.call("SUBSCRIBE", dict(payload, subscriber_id="latency-controller",
                                                           mode="OBSERVER", event_mask=["QUEUE_STATE_CHANGED"]))
            self.observer.call("UNSUBSCRIBE", dict(queue_id=queue_id, subscription_id=snapshot["subscription_id"]))
            if snapshot["ready_count"] != 0 or snapshot["available_slots"] != capacity or snapshot["capacity"] != capacity:
                return None
            snapshots.append(snapshot)
        return snapshots

    def infra_ready(self):
        pair = self.ready_pair()
        if pair is None:
            return None
        result = {}
        for name in BUSINESSES:
            reports = {r["sampled_at_monotonic_raw_ns"]: r for r in self.events(
                "Node accepted resource snapshot", "node", process_id=self.result["processes"][name]["process_id"])}
            snapshots = self.events("Chain cached snapshot", name)
            if len(snapshots) < 3:
                return None
            evidence = []
            for snapshot in snapshots[-3:]:
                at = snapshot["sampled_at_monotonic_raw_ns"]
                report = reports.get(at)
                if (not report or snapshot["cpu_limit"] != 0.4 or snapshot["cpu_available"] < base["CPU_NEED"]
                        or snapshot["memory_available"] < base["MEMORY_NEED"]
                        or snapshot["cpu_domains"] != self.result["processes"][name]["cpu_domains"]
                        or report["cpu_available"] != snapshot["cpu_available"]):
                    return None
                evidence.append(dict(local=snapshot, node=report))
            if len({entry["local"]["sampled_at_monotonic_raw_ns"] for entry in evidence}) != 3:
                return None
            result[name] = evidence
        return result

    def settle_workers(self):
        for name in BUSINESSES:
            self.wait_event("Chain Worker finished", name, func_name="D" if name == "business-1" else "B",
                            session_id=self.session)
        checks = {}
        found = {}
        for name in BUSINESSES:
            def idle():
                candidates = self.events("Chain Pool inspected", name, queue_length=0, worker_busy=False,
                                         pending=0, load_running=False, session_id=self.session)
                if not candidates or candidates[-1]["monotonic_raw_ns"] < start:
                    self.control(name, "inspect-pool")
                    return None
                return candidates[-1]

            start = raw()
            checks[name] = self.wait(idle, f"{name} idle with no Source Pending")
            found[name] = self.wait(
                lambda: next((r for r in reversed(self.events("Chain runtime counters", name, session_id=self.session))
                              if r["monotonic_raw_ns"] >= checks[name]["monotonic_raw_ns"]), None), "settled runtime counters")
        self.result["runtime_counters"] = found
        self.result["settled_workers"] = checks
        self.result["settled_resources"] = self.wait(self.ready_pair, "both idle business caches and Node reports")
        self.result["settled_at_ns"] = raw()

    def run_sessions(self, warmup, samples, run_id):
        self.prepare()
        self.phase = "infrastructure"
        infra = self.wait(self.infra_ready, "three distinct eligible Local/Node cache updates per business")
        self.result["infrastructure_warmup"] = infra
        persistent = {k: v for k, v in self.result.items() if k not in ("gates", "checks", "session_id")}
        write_json(self.evidence / "deployment.json", persistent)
        startup = [r for r in self.records if r["msg"] in {"Local registered", "Local process state"}]
        counts = {"warmup": {"planned": warmup, "attempted": 0, "functional_pass": 0},
                  "measurement": {"planned": samples, "attempted": 0, "functional_pass": 0}}
        with gzip.open(self.evidence / "sessions.ndjson.gz", "wt", compresslevel=4) as sessions, \
                gzip.open(self.evidence / "resource-samples.csv.gz", "wt", newline="", compresslevel=4) as cpu:
            fields = ["session_id", "chain_index", "sample_phase", *self.samples[0].keys()]
            cpu_writer = csv.DictWriter(cpu, fields, lineterminator="\n")
            cpu_writer.writeheader()
            for index in range(1, warmup + samples + 1):
                status = "warmup" if index <= warmup else "measurement"
                self.index = index
                self.session = f"chain-{uuid.uuid4().hex}"
                self.placeholder = f"chain-test-placeholder:{self.session}"
                self.samples = []
                self.control_records = []
                self.records = startup + [r for r in self.records if r["msg"] in {
                    "Chain cached snapshot", "Node accepted resource snapshot"}][-40:]
                self.result = dict(persistent, session_id=self.session, chain_index=index, sample_phase=status, run_id=run_id,
                                   gates={}, checks={check: "PENDING" for check in base["CHECKS"]})
                self.phase = "begin"
                counts[status]["attempted"] += 1
                fatal = False
                try:
                    for name in BUSINESSES:
                        self.control(name, "begin")
                    for name in BUSINESSES:
                        self.wait_event("Chain session ready", name, session_id=self.session)
                    self.execute_chain()
                    self.settle_workers()
                except (Exception, KeyboardInterrupt):
                    fatal = True
                    self.result.update(status="FAIL", failure_phase=self.phase, error=traceback.format_exc())
                else:
                    try:
                        self.validate()
                        self.result["status"] = "PASS"
                        counts[status]["functional_pass"] += 1
                    except Exception:
                        self.result.update(status="FAIL", failure_phase=self.phase, error=traceback.format_exc())
                self.result["control"] = self.control_records
                payload = {key: value for key, value in self.result.items() if key not in persistent}
                sessions.write(json.dumps(payload, allow_nan=False, separators=(",", ":")) + "\n")
                cpu_writer.writerows(dict(s, session_id=self.session, chain_index=index, sample_phase=status)
                                     for s in self.samples)
                if not fatal:
                    for entry in self.result.get("data", {}).values():
                        (self.run / "data" / entry["data_addr"].removeprefix("mock://batch/")).unlink()
                if index % 25 == 0 or index in (warmup, warmup + samples) or self.result["status"] != "PASS":
                    sessions.flush()
                    cpu.flush()
                    files = {f.name: f.stat().st_size for f in self.run.glob("*.log")}
                    print(f"Round {persistent['round']} {status} {index}/{warmup + samples} "
                          f"{self.result['status']} logs={sum(files.values())}B", flush=True)
                if self.result["status"] != "PASS":
                    print(self.result["error"], flush=True)
                if fatal:
                    break
        return counts

    def close(self):
        if self.observer is not None:
            self.observer.close()
        super().close()
        self.result["cleanup"].update(load_starts=self.load_counts["Chain CPU load started"],
                                      load_stops=self.load_counts["Chain CPU load stopped"])
        need(self.result["cleanup"]["load_starts"] == self.result["cleanup"]["load_stops"],
             self.result["cleanup"])

    def archive(self):
        configs = self.evidence / "configs"
        traces = self.evidence / "raw-traces"
        configs.mkdir()
        traces.mkdir()
        for file in self.run.iterdir():
            if file.suffix in {".yaml", ".json"}:
                shutil.copyfile(file, configs / file.name)
            elif file.suffix in {".log", ".ndjson"}:
                compress(file, traces / (file.name + ".gz"))
        if (self.run / "data").exists() and any((self.run / "data").iterdir()):
            shutil.copytree(self.run / "data", self.evidence / "unsettled-data")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build", type=pathlib.Path)
    parser.add_argument("--delegated-path", type=pathlib.Path, required=True)
    parser.add_argument("--results", type=pathlib.Path, required=True)
    parser.add_argument("--warmup", type=int, default=100)
    parser.add_argument("--samples", type=int, default=1000)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--trace-mode", choices=("1", "detail"), default="1")
    parser.add_argument("--capacity", type=int, default=131072)
    args = parser.parse_args()
    if min(args.samples, args.rounds, args.capacity) < 1 or args.warmup < 0:
        parser.error("samples, rounds and capacity must be positive and warmup nonnegative")
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, base["interrupted"])
    parent = args.delegated_path.resolve(strict=True)
    args.results.mkdir(parents=True)
    try:
        environment = base["preflight"](parent)
    except Exception:
        write_json(args.results / "preflight-failure.json", {"at": utc(), "error": traceback.format_exc()})
        raise
    environment.update(run_id=uuid.uuid4().hex, started=utc(), mode=args.trace_mode, capacity=args.capacity,
                       planned=dict(warmup=args.warmup, samples=args.samples, rounds=args.rounds),
                       baseline_commit="c19890809461cf3a4264527a6713358b7bd2508d",
                       node_boot_id=read(pathlib.Path("/proc/sys/kernel/random/boot_id")),
                       go_env={name: os.getenv(name) for name in ("GOMAXPROCS", "GOGC", "GOMEMLIMIT", "GODEBUG")},
                       governors={str(p): read(p) for p in pathlib.Path("/sys/devices/system/cpu").glob(
                           "cpu[0-9]*/cpufreq/scaling_governor")}, loadavg_before=read(pathlib.Path("/proc/loadavg")))
    write_json(args.results / "environment.json", environment)
    failed = False
    for number in range(1, args.rounds + 1):
        evidence = args.results / f"round-{number:02d}"
        evidence.mkdir()
        with tempfile.TemporaryDirectory(prefix="ph-lat-", dir="/tmp") as run:
            test = LatencyRound(args.build, pathlib.Path(run), evidence, parent, number, args.trace_mode, args.capacity)
            outcome = {"started": utc(), "round": number}
            try:
                outcome["counts"] = test.run_sessions(args.warmup, args.samples, environment["run_id"])
                failed |= any(row["planned"] != row["functional_pass"] for row in outcome["counts"].values())
            except (Exception, KeyboardInterrupt):
                failed = True
                outcome["error"] = traceback.format_exc()
                print(outcome["error"], flush=True)
            finally:
                try:
                    test.close()
                except Exception:
                    outcome["cleanup_error"] = traceback.format_exc()
                    failed = True
                outcome["cleanup"] = test.result.get("cleanup")
                outcome["finished"] = utc()
                test.archive()
                write_json(evidence / "run.json", outcome)
    environment.update(finished=utc(), loadavg_after=read(pathlib.Path("/proc/loadavg")))
    write_json(args.results / "environment.json", environment)
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
