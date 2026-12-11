"""Validate and join real CLOCK_MONOTONIC_RAW traces, then generate latency evidence."""

import argparse
import bisect
import collections
import csv
import gzip
import json
import math
import pathlib
import statistics

NS = "timestamp_ns"
LOCAL = (1, 2, 3, 4, 5, 6, 21, 22, 23, 24, 25)
CROSS = tuple(range(1, 26))
LEVEL = {
    "data_write": (1, 2), "ready_notice": (2, 3), "trigger_match": (3, 4), "task_build": (4, 5),
    "dispatch_enqueue": (5, 21), "worker_wait": (21, 22), "data_read": (22, 23), "function": (23, 24),
    "output_with_control": (24, 25), "schedule": (3, 21), "before_run": (3, 22),
    "task_e2e": (3, 24), "from_data_write": (1, 24), "through_output": (1, 25),
}
SIX = {
    "S1_source_admission": (5, 7), "S2_router_to_input": (7, 10), "S3_input_to_node": (10, 11),
    "S4_node_decision": (11, 14), "S5_node_to_target": (14, 19), "S6_target_admission": (19, 21),
}
FINE_LABELS = (
    "source_resource", "source_failure", "forward_pending", "pending_rpc", "write_ipc_shm", "input_notify_receive",
    "node_validation", "node_candidates", "output_selection", "transfer_request", "transfer_ipc_prepare",
    "transaction_commit", "ack_output_ready", "output_notify_receive", "target_resource", "target_pool",
)
FINE = {label: (i, i + 1) for i, label in enumerate(FINE_LABELS, 5)}
NODE = {
    "validate": ("node.validate_start", "node.validate_end"),
    "load_lock_wait": ("node.load_lock_request", "node.load_lock_acquired"),
    "load_lock_held": ("node.load_lock_acquired", "node.load_lock_release"),
    "scan_and_score": ("node.load_lock_acquired", "node.sort_start"),
    "score": ("node.score_start", "node.score_end"),
    "sort": ("node.sort_start", "node.sort_end"),
    "output_check": ("node.output_check_start", "T14"),
    "decision": ("T11", "T14"),
}
TRANSFER = {
    "request_prepare": ("T14", "T15"), "rpc_prepare": ("T15", "T16"),
    "service_lock_wait": ("D04.lock_request", "D04.lock_acquired"),
    "storage_lock_wait": ("transfer.storage_lock_request", "transfer.storage_lock_acquired"),
    "client_marshal_and_gate": ("T15", "rpc.client_send"),
    "frame_send_to_arrival": ("rpc.client_send", "D04.arrived"),
    "arrival_to_service_lock": ("D04.arrived", "D04.lock_request"),
    "lock_to_transfer_dispatch": ("D04.lock_acquired", "T16"),
    "validate": ("transfer.validate_start", "transfer.validate_end"),
    "journal_find": ("transfer.journal_find_start", "transfer.journal_find_end"),
    "lease_check": ("transfer.lease_start", "transfer.lease_end"),
    "first_payload": ("transfer.payload_start", "transfer.payload_end"),
    "journal_write": ("transfer.journal_write_start", "D08.prepared"),
    "prepared": ("T16", "D08.prepared"), "dest_staged": ("D08.prepared", "D09.dest_staged"),
    "dest_copy": ("transfer.copy_start", "D09.dest_staged"), "dest_crc": ("transfer.crc_start", "transfer.crc_end"),
    "committed": ("D09.dest_staged", "T17"), "source_acked": ("T17", "D10.source_acked"),
    "output_published": ("D10.source_acked", "T18"), "output_notify_receive": ("T18", "T19"),
    "rpc_round_trip": ("T15", "D13.return"), "ledger_admit": ("D05.admit_start", "D05.admit_end"),
}
SOURCE = {
    "pending_lock": ("pending.lock_request", "pending.lock_acquired"),
    "pending_json": ("pending.encode_start", "pending.encode_end"),
    "pending_before_signal": ("T08", "pending.signal"),
    "pending_after_signal": ("pending.signal", "pending.taken"),
    "pending_after_taken": ("pending.taken", "T09"),
    "queued_client_prepare": ("T09", "rpc.client_send"),
    "queue_frame_arrival": ("rpc.client_send", "D04.arrived"),
    "queue_dispatch_lock": ("D04.lock_request", "D04.lock_acquired"),
    "queue_ledger": ("D05.admit_start", "D05.admit_end"),
    "queue_payload_encode": ("input.encode_start", "input.encode_end"),
    "queue_shm_copy_crc": ("input.shm_start", "input.shm_end"),
    "queue_decision_prepare": ("D05.decision_start", "D05.decision_prepared"),
    "queue_decision_apply_to_ready": ("D05.decision_prepared", "T10"),
}
PRETTY = {
    "data_write": "Data write", "ready_notice": "Ready notice", "trigger_match": "Trigger match",
    "task_build": "Task build", "dispatch_enqueue": "Dispatch & enqueue", "worker_wait": "Worker wait",
    "data_read": "Data read", "function": "Function body",
}


def lines(path):
    with gzip.open(path, "rt") as file:
        for line in file:
            yield json.loads(line)


def dump(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n")


def table(path, rows):
    if not rows:
        return
    columns = list(dict.fromkeys(key for row in rows for key in row))
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "wt", newline="") as file:
        writer = csv.DictWriter(file, columns, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def index(records, key):
    result = collections.defaultdict(list)
    for row in records:
        if row.get(key):
            result[row[key]].append(row)
    return result


def group_stages(records):
    grouped = collections.defaultdict(list)
    for row in records:
        grouped[row["stage"]].append(row)
    for group in grouped.values():
        group.sort(key=lambda row: row[NS])
    return grouped


def index_main(records):
    return index((r for r in records if r["stage"].startswith("T")), "task_id")


def one(rows, title):
    if len(rows) != 1:
        raise ValueError(f"{title}: expected one, found {len(rows)}")
    return rows[0]


def first(rows, title):
    if not rows:
        raise ValueError(f"{title}: absent")
    return rows[0]


def segment(stages, a, b):
    return stages[b][NS] - stages[a][NS]


def durations(stages, definition):
    return {label: segment(stages, a, b) for label, (a, b) in definition.items()}


def bounds(records, definition):
    by_stage = group_stages(records)
    return {key: by_stage[end][0][NS] - by_stage[start][0][NS]
            for key, (start, end) in definition.items()
            if by_stage[start] and by_stage[end] and by_stage[end][0][NS] >= by_stage[start][0][NS]}


def union_length(ranges):
    total, end = 0, 0
    for lo, hi in sorted(ranges):
        total += max(0, hi - max(lo, end))
        end = max(hi, end)
    return total


class Trace:
    def __init__(self, directory, deployment, mode):
        self.records, self.metas, self.errors = [], [], []
        for name, process in deployment.get("processes", {}).items():
            path = directory / f"{name}.ndjson.gz"
            if not path.exists():
                self.errors.append(f"missing trace {path.name}")
                continue
            rows = lines(path)
            meta = next(rows)
            self.metas.append(meta)
            if (meta["stage"] != "meta" or meta["dropped"] or meta["clock_errors"] or meta["mode"] != mode
                    or meta["pid"] != process["pid"] or meta["process_role"] != name):
                self.errors.append(f"invalid capture metadata: {meta!r}")
            count = 0
            for row in rows:
                row.update(process_role=name, pid=process["pid"])
                self.records.append(row)
                count += 1
            if count != meta["recorded"]:
                self.errors.append(f"{name} exported {count}, expected {meta['recorded']}")
        self.task = index(self.records, "task_id")
        self.main_task = index_main(self.records)
        self.data = index((r for r in self.records if r["stage"] in {"T01", "T02", "T03", "T04", "D01.return", "task_id.start", "task_id.end"}), "data_addr")
        self.request = index(self.records, "request_id")
        self.delivery = index(self.records, "delivery_id")
        self.session = index(self.records, "session_id")
        self.event = index(self.records, "event_id")
        self.by_queue = {}
        self.empty_node_receive = sorted(
            (r[NS], r["request_id"]) for r in self.records
            if r["stage"] == "D07.return" and r.get("result") == "QUEUE_EMPTY" and r["process_role"] == "node")
        self.empty_node_receive_at = [at for at, _ in self.empty_node_receive]
        for queue, rows in index((r for r in self.records if r.get("event_id")), "queue_id").items():
            self.by_queue[queue] = sorted(rows, key=lambda row: row[NS])

    def main_stages(self, task, func):
        task_id, data = task["task_id"], task["data_addr"]
        source, target = task["source"], task["execution"]
        inputs = group_stages(self.data[data])
        stages = {i: one(inputs[f"T{i:02d}"], f"{task_id}/T{i:02d}") for i in (1, 2, 3, 4)}
        carried = group_stages(self.main_task[task_id])
        for i in (5, 6, 21, 22, 23, 24, 25):
            stages[i] = one(carried[f"T{i:02d}"], f"{task_id}/T{i:02d}")
        if any(stages[i].get("data_addr") != data for i in (*range(1, 7), 21, 22, 23, 24)):
            raise ValueError(f"{task_id} input DataAddr mismatch")
        if stages[4].get("func_name") != func or stages[25]["data_addr"] != task["output_data_addr"]:
            raise ValueError(f"{task_id} function/output mapping mismatch")
        if any(stages[i]["process_role"] != source for i in (1, 2, 3, 4, 5, 6)):
            raise ValueError(f"{task_id} source process mismatch")
        if any(stages[i]["process_role"] != target for i in (21, 22, 23, 24, 25)):
            raise ValueError(f"{task_id} execution process mismatch")
        if func in "BC":
            for i in (7, 8, 9, 10, 11, 12, 13, 14, 17, 18, 19, 20):
                stages[i] = first(carried[f"T{i:02d}"], f"{task_id}/T{i:02d}")
            if stages[7]["reason_code"] != task["reason"] or (func == "B" and stages[7].get("result") != "cpu"):
                raise ValueError(f"{task_id} T07 route reason mismatch")
            delivery = stages[17]["delivery_id"]
            transfer = stages[17]["request_id"]
            stages[15] = first([r for r in self.delivery[delivery] if r["stage"] == "T15"
                                and r[NS] >= stages[14][NS]], f"{task_id}/T15")
            stages[16] = one([r for r in self.request[transfer] if r["stage"] == "T16"], f"{task_id}/T16")
            if (stages[18]["transfer_id"] != stages[17]["transfer_id"]
                    or stages[17]["transfer_id"] != task["transfer"]["transfer_id"]
                    or stages[19]["queue_id"] != task["output_ack"]["queue_id"]
                    or stages[19]["delivery_id"] != task["output_ack"]["delivery_id"]
                    or stages[14]["process_id"] != task["execution_process_id"]
                    or stages[10]["request_id"] not in {r.get("request_id") for r in carried["T09"]}):
                raise ValueError(f"{task_id} Input/Output/Transfer provenance mismatch")
        elif any(carried[f"T{i:02d}"] for i in range(7, 21)):
            raise ValueError(f"{task_id} local task traversed cross-process stages")
        sequence = [stages[i][NS] for i in CROSS if i in stages]
        if sequence != sorted(sequence):
            raise ValueError(f"{task_id} timestamp order: { {i: stages[i][NS] for i in stages} }")
        return stages

    def probe(self, task_id, stage):
        role = stage["operation"]
        rows = [r for r in self.task[task_id] if r["stage"].startswith("D02.") and r.get("operation") == role]
        groups = group_stages(rows)
        status = "unobserved"
        if groups["D02.sample_start"]:
            status = "self_sample"
        elif groups["D02.wait_start"]:
            status = "wait_sample"
        elif groups["D02.cache_hit"]:
            status = "hit"
        output = dict(probe_role=role, cache=status)
        if stage.get("value"):
            output["snapshot_age_ns"] = stage[NS] - stage["value"]
        rows.append(dict(stage, stage="admission"))
        output.update(bounds(rows, {"probe_ns": ("D02.start", "D02.end"),
                                    "evaluate_ns": ("D02.evaluate_start", "admission"),
                                    "cache_lock_ns": ("D02.cache_lock_request", "D02.cache_lock_acquired"),
                                    "self_sample_ns": ("D02.sample_start", "D02.sample_end"),
                                    "wait_sample_ns": ("D02.wait_start", "D02.wait_end"),
                                    "cpu_compute_ns": ("D02.cpu_compute_start", "D02.cpu_compute_end")}))
        a, b = groups["D02.sys_read_start"], groups["D02.sys_read_end"]
        if len(a) == len(b) and a:
            output["system_reads_ns"] = sum(y[NS] - x[NS] for x, y in zip(a, b))
        return output

    def details(self, task_id, s):
        named = [dict(row, stage=f"T{i:02d}") for i, row in s.items()]
        rows = self.task[task_id]
        node_records = named + rows
        node = bounds(node_records, NODE)
        counts = group_stages(rows)["node.counts"]
        if counts:
            c = counts[0]
            visited = group_stages(rows)["node.sort_end"][0].get("value", 0)
            node.update(registered=visited, traversed=visited,
                        ready=c.get("value", 0), source_excluded=c.get("event_sequence", 0),
                        stale_excluded=c.get("queue_generation", 0), insufficient_excluded=c.get("attempt", 0),
                        candidates=c.get("number", 0))
        scores = group_stages(rows)["node.score_end"]
        if scores:
            node["score_value"] = scores[0].get("number", 0)
        node["selections"] = sum(r["stage"] == "T14" for r in rows)
        transfer_records = named + self.request[s[17]["request_id"]]
        transfer = bounds(transfer_records, TRANSFER)
        source_records = named + rows + self.request[s[10]["request_id"]]
        source = bounds(source_records, SOURCE)
        deliveries = {"input": (s[10], s[11], "D07", "D06"), "output": (s[18], s[19], "D12", "D11")}
        for kind, (ready, received, lease_stage, notify_stage) in deliveries.items():
            queue = ready["queue_id"]
            records = [r for r in self.delivery[received["delivery_id"]]
                       if r.get("queue_id") == queue and r["stage"] == lease_stage + ".leased"]
            if records:
                leased = records[0]
                req = self.request[leased["request_id"]]
                prefix = {f"{kind}_rpc_to_lease": (lease_stage + ".call", lease_stage + ".leased"),
                          f"{kind}_caller_prepare": (lease_stage + ".call", "rpc.client_send"),
                          f"{kind}_send_to_arrival": ("rpc.client_send", "D04.arrived"),
                          f"{kind}_server_arrival_to_lease": ("D04.arrived", lease_stage + ".leased"),
                          f"{kind}_response_transport": ("rpc.server_response", "rpc.client_response"),
                          f"{kind}_response_decode_wake": ("rpc.client_response", lease_stage + ".return")}
                source.update(bounds(req, prefix))
                source[f"{kind}_leased_to_delivery"] = received[NS] - leased[NS]
                call = group_stages(req)[lease_stage + ".call"]
                if call:
                    updates = [r for r in self.by_queue.get(queue, []) if r["stage"] == notify_stage + ".watcher"
                               and ready[NS] <= r[NS] <= call[0][NS] and r["process_role"] == received["process_role"]
                               and r.get("queue_generation") == received.get("queue_generation")]
                    if updates:
                        event = updates[-1]
                        source.update(bounds(self.event[event["event_id"]],
                                             {f"{kind}_publish_to_send": (notify_stage + ".published", notify_stage + ".send_start"),
                                              f"{kind}_notify_transport": (notify_stage + ".send_start", "rpc.readable_received"),
                                              f"{kind}_notify_wakeup": ("rpc.readable_received", notify_stage + ".watcher")}))
                        published = group_stages(self.event[event["event_id"]])[notify_stage + ".published"]
                        if published:
                            source[f"{kind}_ready_to_publish"] = published[0][NS] - ready[NS]
                        source[f"{kind}_watcher_to_rpc"] = call[0][NS] - event[NS]
                        source[f"{kind}_event_id"] = event["event_id"]
                        source[f"{kind}_event_sequence"] = event["event_sequence"]
        ack = [r for r in self.delivery[s[19]["delivery_id"]] if r.get("queue_id") == s[19]["queue_id"]]
        source.update(bounds(ack, {"target_ack_rpc": ("D14.call", "D14.return"),
                                   "target_ack_to_settled": ("D14.call", "D14.settled")}))
        source.update(bounds(rows, {"target_validate": ("target.validate_start", "target.validate_end"),
                                    "target_active_after_enqueue": ("T21", "target.active")}))
        pool = [r for r in rows if r["process_role"] == s[21]["process_role"]]
        source.update(bounds(pool, {"pool_lock": ("D03.lock_request", "D03.lock_acquired"),
                                    "pool_to_signal": ("T21", "D03.signaled"),
                                    "worker_signal_to_observe": ("D03.signaled", "worker.wake_observed"),
                                    "worker_observe_to_pop": ("worker.wake_observed", "T22")}))
        lo = bisect.bisect_left(self.empty_node_receive_at, s[11][NS])
        hi = bisect.bisect_right(self.empty_node_receive_at, s[12][NS])
        empty = []
        for _, request_id in self.empty_node_receive[lo:hi]:
            item = bounds(self.request[request_id], {"empty_ns": ("D07.call", "D07.return")})
            if item:
                empty.append(item["empty_ns"])
        source["node_empty_receives"] = len(empty)
        source["node_empty_receive_ns"] = sum(empty)
        responses = group_stages(transfer_records)["D13.return"]
        if responses:
            source["delivery_before_transfer_return"] = int(s[19][NS] < responses[0][NS])
        ack_group = group_stages(ack)
        if ack_group["D14.call"] and ack_group["D14.return"]:
            source["ack_worker_overlap_ns"] = max(0, min(ack_group["D14.return"][0][NS], s[24][NS]) -
                                                  max(ack_group["D14.call"][0][NS], s[22][NS]))
        source.update(input_requests=sum(r["stage"] == "T09" for r in rows),
                      input_deliveries=sum(r["stage"] == "T11" for r in rows),
                      transfer_requests=sum(r["stage"] == "T15" and r.get("delivery_id") == s[17]["delivery_id"]
                                            for r in self.delivery[s[17]["delivery_id"]]),
                      output_deliveries=sum(r["stage"] == "T19" for r in rows))
        return node, transfer, source


def throttling(path):
    counters = collections.defaultdict(dict)
    if not path.exists():
        return counters
    with gzip.open(path, "rt", newline="") as file:
        for row in csv.DictReader(file):
            process = row["process"]
            if not process.startswith("business-"):
                continue
            ns = int(row["monotonic_raw_ns"])
            stat = dict(line.split() for line in row["cpu_stat"].splitlines())
            value = int(stat.get("throttled_usec", 0))
            key = row["session_id"]
            if process in counters[key]:
                first, _, start_ns, _ = counters[key][process]
            else:
                first, start_ns = value, ns
            counters[key][process] = (first, value, start_ns, ns)
    return counters


def experiment_round(folder, mode):
    deployment_path = folder / "deployment.json"
    deployment = json.loads(deployment_path.read_text()) if deployment_path.exists() else {}
    trace = Trace(folder / "raw-traces", deployment, mode)
    output = {k: [] for k in ("tasks", "cross", "chains", "invalid", "node", "transfer", "diagnostics", "probes")}
    output["trace_metas"], output["trace_errors"] = trace.metas, trace.errors
    number = int(folder.name.split("-")[-1])
    session_file = folder / "sessions.ndjson.gz"
    if not session_file.exists():
        output["invalid"].append(dict(round=number, error="session evidence missing"))
        return output
    previous_gc = {}
    cpu_throttle = throttling(folder / "resource-samples.csv.gz")
    for session in lines(session_file):
        key = {k: session[k] for k in ("session_id", "chain_index", "sample_phase", "run_id")}
        key["round"] = number
        gc_counts = session.get("runtime_counters", {})
        gc_change = sum(value["gc_cycles"] - previous_gc.get(proc, value["gc_cycles"])
                        for proc, value in gc_counts.items())
        previous_gc.update({proc: value["gc_cycles"] for proc, value in gc_counts.items()})
        try:
            if session["status"] != "PASS" or trace.errors:
                raise ValueError(session.get("error") or trace.errors)
            collected = {fn: trace.main_stages(task, fn) for fn, task in session["tasks"].items()}
            if set(collected) != set("ABCD"):
                raise ValueError("incomplete chain")
            for left, right in zip("ABC", "BCD"):
                if (collected[left][25][NS] != collected[right][2][NS]
                        or collected[left][25]["data_addr"] != collected[right][2]["data_addr"]
                        or collected[right][2]["producer_task_id"] != session["tasks"][left]["task_id"]):
                    raise ValueError(f"shared commit or producer mismatch: {left}→{right}")
            barriers = group_stages(r for r in trace.session[key["session_id"]] if r["stage"].startswith("D16."))
            control = {}
            for gate in ("a-output", "b-output", "b-worker"):
                enter, release, exit_ = (one([r for r in barriers[stage] if r["operation"] == gate], stage + "/" + gate)
                                         for stage in ("D16.enter", "D16.release", "D16.exit"))
                if not enter[NS] <= release[NS] <= exit_[NS]:
                    raise ValueError(f"invalid gate order: {gate}")
                control[gate] = (enter[NS], exit_[NS])
            for fn in "BC":
                s = collected[fn]
                if segment(s, 5, 21) != sum(durations(s, SIX).values()) or segment(s, 5, 21) != sum(durations(s, FINE).values()):
                    raise ValueError("cross-process sum does not close")
        except (KeyError, ValueError, IndexError) as error:
            output["invalid"].append(dict(key, error=str(error), controller_status=session["status"]))
            continue
        for fn, s in collected.items():
            task = session["tasks"][fn]
            cpu = cpu_throttle[key["session_id"]]
            src_name, dst_name = task["source"], task["execution"]
            src_start, src_end, _, _ = cpu.get(src_name, (0, 0, 0, 0))
            dst_start, dst_end, _, _ = cpu.get(dst_name, (0, 0, 0, 0))
            task_key = dict(key, func_name=fn, task_id=task["task_id"], data_addr=task["data_addr"], route_type=task["dispatch"],
                            reason_code=task["reason"], source=task["source"], execution=task["execution"],
                            source_process_id=task["source_process_id"], execution_process_id=task["execution_process_id"],
                            gc_cycle_delta=gc_change, source_throttled_us=src_end - src_start,
                            execution_throttled_us=dst_end - dst_start)
            row = dict(task_key, **durations(s, LEVEL))
            row.update({f"T{i:02d}": event[NS] for i, event in s.items()})
            row["source_probe_to_admission"] = segment(s, 5, 6)
            row["local_admission_to_pool"] = segment(s, 6, 21) if fn in "AD" else None
            row["a_b_output_gate"] = (control["a-output"][1] - control["a-output"][0] if fn == "A" else
                                      control["b-output"][1] - control["b-output"][0] if fn == "B" else 0)
            local_execution = [r for r in trace.task[task["task_id"]] if r["process_role"] == s[21]["process_role"]]
            diag = bounds(trace.data[task["data_addr"]], {"task_id_ns": ("task_id.start", "task_id.end")})
            diag.update(bounds(local_execution, {"pool_lock_ns": ("D03.lock_request", "D03.lock_acquired"),
                                                  "worker_read_ns": ("worker.read_start", "T23"),
                                                  "worker_wake_to_pop_ns": ("worker.wake_observed", "T22")}))
            ready_call = group_stages(trace.data[task["data_addr"]])["D01.return"]
            if ready_call:
                diag["notify_call_ns"] = ready_call[0][NS] - s[3][NS]
            if fn == "D":
                c_finished = group_stages(trace.task[session["tasks"]["C"]["task_id"]])["D15.finished"]
                if c_finished:
                    row["prev_worker_overlap"] = max(0, min(s[22][NS], c_finished[0][NS]) - s[21][NS])
            for stage in (6, 20) if fn in "BC" else (6,):
                probe = trace.probe(task["task_id"], s[stage])
                evidence = task["source_admission"] if stage == 6 else task["target_admission"]
                output["probes"].append(dict(task_key, **probe, cpu_used=evidence["cpu_used"],
                                             cpu_limit=evidence["cpu_limit"], cpu_available=evidence["cpu_available"],
                                             memory_available=evidence["memory_available"], cgroup=evidence["cgroup"],
                                             cpu_domains=" ".join(evidence["cpu_domains"]), passed=evidence["passed"]))
            output["tasks"].append(row)
            if fn in "BC":
                cross = dict(task_key, **durations(s, SIX), **durations(s, FINE), cross_total=segment(s, 5, 21),
                             input_request_id=s[10]["request_id"], input_delivery_id=s[11]["delivery_id"],
                             output_delivery_id=s[19]["delivery_id"], transfer_id=s[17]["transfer_id"],
                             transfer_request_id=s[17]["request_id"])
                output["cross"].append(cross)
                if mode == "detail":
                    node, transfer, specifics = trace.details(task["task_id"], s)
                    output["node"].append(dict(task_key, **node))
                    output["transfer"].append(dict(task_key, **transfer))
                    diag.update(specifics)
            if mode == "detail":
                output["diagnostics"].append(dict(task_key, **diag))
        start, end = collected["A"][1][NS], collected["D"][25][NS]
        on_path = union_length((max(start, lo), min(end, hi))
                               for name, (lo, hi) in control.items() if name != "b-worker")
        cpu = session["tasks"]["B"]["cpu_stat_evidence"]
        commands = {c["action"]: c[NS] for c in session["control"]}
        start_load, stop_load = commands.get("start-load", 0), commands.get("stop-load", 0)
        load_ready = max(r["monotonic_raw_ns"] for r in session["gates"]["B"]["business-1"].values())
        recover_ready = max(r["monotonic_raw_ns"] for r in session["gates"]["C"]["business-1"].values())
        placeholder = group_stages(trace.task[session["gates"]["placeholder"]["task_id"]])["T21"]
        place_start = commands.get("placeholder", 0)
        place_ns = placeholder[0][NS] - place_start if placeholder and place_start else None
        output["chains"].append(dict(key, chain_e2e_ns=end - start, control_ns=on_path, settled_ns=session["settled_at_ns"] - start,
                                     dispatch_ns=sum(segment(s, 3, 21) for s in collected.values()),
                                     function_ns=sum(segment(s, 23, 24) for s in collected.values()),
                                     a_output_ns=control["a-output"][1] - control["a-output"][0],
                                     b_output_ns=control["b-output"][1] - control["b-output"][0],
                                     b_worker_ns=control["b-worker"][1] - control["b-worker"][0],
                                     load_construction_ns=load_ready - start_load if start_load else None,
                                     resource_recovery_ns=recover_ready - stop_load if stop_load else None,
                                     placeholder_fill_ns=place_ns,
                                     worker_gate_overlap_ns=max(0, min(end, control["b-worker"][1]) - max(start, control["b-worker"][0])),
                                     gc_cycle_delta=gc_change, b_cpu_stat_ns=cpu["monotonic_raw_ns"]))
    return output


def stats(values):
    xs = sorted(values)
    n = len(xs)
    if not n:
        return {}
    return dict(n=n, mean=statistics.fmean(xs), p50=xs[math.ceil(n * .50) - 1],
                p95=xs[math.ceil(n * .95) - 1], p99=xs[math.ceil(n * .99) - 1], min=xs[0], max=xs[-1])


def aggregate(data, mode):
    report = {"mode": mode, "groups": {}, "validity": {}, "tails": {}}
    scope = report["groups"]
    metrics = {"tasks": (*LEVEL, "source_probe_to_admission", "local_admission_to_pool", "prev_worker_overlap", "a_b_output_gate"),
               "cross": (*SIX, *FINE, "cross_total"), "node": tuple(NODE), "transfer": tuple(TRANSFER),
               "probes": ("probe_ns", "snapshot_age_ns", "evaluate_ns", "cache_lock_ns", "self_sample_ns", "wait_sample_ns",
                          "cpu_compute_ns", "system_reads_ns"),
               "chains": ("chain_e2e_ns", "control_ns", "settled_ns", "dispatch_ns", "function_ns",
                          "a_output_ns", "b_output_ns", "b_worker_ns", "load_construction_ns",
                          "resource_recovery_ns", "placeholder_fill_ns", "worker_gate_overlap_ns")}
    for group, rows in data.items():
        if group in ("trace_metas", "trace_errors", "invalid"):
            continue
        grouped = collections.defaultdict(list)
        for row in rows:
            if row["sample_phase"] != "measurement":
                continue
            key = row.get("func_name", "all")
            if group == "probes":
                key += "/" + row["probe_role"] + "/" + row["cache"]
            grouped[key].append(row)
        scope[group] = {}
        for key, samples in grouped.items():
            fields = metrics.get(group)
            if fields is None:
                fields = sorted({field for r in samples for field, value in r.items()
                                 if type(value) is int and field not in ("round", "chain_index", "input_event_sequence",
                                                                         "output_event_sequence", "gc_cycle_delta", "source_throttled_us",
                                                                         "execution_throttled_us")})
            m = scope[group][key] = {}
            for field in fields:
                have = [r for r in samples if r.get(field) is not None]
                result = stats(r[field] for r in have)
                if not result:
                    continue
                denominator = None
                if group == "cross":
                    denominator = "cross_total"
                elif group == "tasks":
                    if field in tuple(LEVEL)[2:8] or field in ("schedule", "before_run"):
                        denominator = "task_e2e"
                    elif field in ("data_write", "ready_notice"):
                        denominator = "from_data_write"
                    elif field in ("output_with_control", "a_b_output_gate", "through_output"):
                        denominator = "through_output"
                    elif field in ("source_probe_to_admission", "local_admission_to_pool"):
                        denominator = "dispatch_enqueue"
                    elif field == "prev_worker_overlap":
                        denominator = "worker_wait"
                elif group == "node":
                    denominator = "decision"
                elif group == "chains" and field != "settled_ns":
                    denominator = "chain_e2e_ns"
                if denominator:
                    total = statistics.fmean(r[denominator] for r in have)
                    if total > 0:
                        result["mean_share_pct"] = result["mean"] * 100 / total
                        result["mean_share_denominator"] = denominator
                m[field] = result
            if group == "tasks":
                count = max(1, math.ceil(len(samples) * .01))
                tail = sorted(samples, key=lambda row: row["task_e2e"], reverse=True)[:count]
                report["tails"][key] = {"count": count, "tasks": [r["task_id"] for r in tail],
                                        "with_gc_cycle_delta": sum(r["gc_cycle_delta"] > 0 for r in tail),
                                        "all_with_gc_cycle_delta": sum(r["gc_cycle_delta"] > 0 for r in samples),
                                        "with_source_throttling": sum(r["source_throttled_us"] > 0 for r in tail),
                                        "all_with_source_throttling": sum(r["source_throttled_us"] > 0 for r in samples),
                                        "with_execution_throttling": sum(r["execution_throttled_us"] > 0 for r in tail),
                                        "all_with_execution_throttling": sum(r["execution_throttled_us"] > 0 for r in samples),
                                        "stages": {f: stats(r[f] for r in tail) for f in LEVEL}}
                if key in "BC":
                    xs = {r["task_id"]: r for r in data["cross"]}
                    report["tails"][key]["cross_stages"] = {f: stats(xs[r["task_id"]][f] for r in tail) for f in SIX}
    report["validity"] = {"valid_warmup": sum(r["sample_phase"] == "warmup" for r in data["chains"]),
                          "valid_measurement": sum(r["sample_phase"] == "measurement" for r in data["chains"]),
                          "invalid": len(data["invalid"]), "trace_errors": data["trace_errors"], "trace_meta": data["trace_metas"]}
    return report


FILES = {"tasks": "task-latency.csv.gz", "cross": "cross-process-breakdown.csv.gz",
         "chains": "chain-latency.csv", "node": "node-detail.csv", "transfer": "transfer-detail.csv",
         "probes": "resource-probe.csv.gz", "diagnostics": "diagnostic-latency.csv.gz"}


def analyze(root):
    env = json.loads((root / "environment.json").read_text())
    mode = env["mode"]
    combined = collections.defaultdict(list)
    rounds = {}
    for folder in sorted(root.glob("round-*")):
        print(f"Analyze {folder}", flush=True)
        data = experiment_round(folder, mode)
        for key, name in FILES.items():
            table(folder / name, data[key])
        dump(folder / "invalid-samples.json", data["invalid"])
        rounds[folder.name] = aggregate(data, mode)
        run = json.loads((folder / "run.json").read_text())
        rounds[folder.name]["validity"]["run"] = run
        dump(folder / "summary.json", rounds[folder.name])
        for key, rows in data.items():
            combined[key].extend(rows)
    report = aggregate(combined, mode)
    report["rounds"] = {name: row["validity"] for name, row in rounds.items()}
    report["plan"] = env["planned"]
    report["counts"] = {"warmup": {}, "measurement": {}}
    for phase, field in (("warmup", "warmup"), ("measurement", "samples")):
        counts = report["counts"][phase]
        counts["planned"] = env["planned"][field] * env["planned"]["rounds"]
        counts["attempted"] = sum(row["validity"]["run"].get("counts", {}).get(phase, {}).get("attempted", 0)
                                  for row in rounds.values())
        counts["valid"] = report["validity"]["valid_" + phase]
        counts["failed"] = counts["attempted"] - counts["valid"]
    report["warmup_trend"] = {}
    for round_name in rounds:
        rows = [r["dispatch_ns"] for r in combined["chains"]
                if r["sample_phase"] == "warmup" and r["round"] == int(round_name.split("-")[-1])]
        width = min(25, len(rows))
        if width:
            report["warmup_trend"][round_name] = {"first": stats(rows[:width]), "last": stats(rows[-width:]),
                                                  "block_means_ns": [statistics.fmean(rows[i:i+25])
                                                                     for i in range(0, len(rows), 25)]}
    dump(root / "summary.json", report)
    tail_ids = {task for row in report["tails"].values() for task in row["tasks"]}
    table(root / "tail-samples.csv.gz", [r for r in combined["tasks"] if r["task_id"] in tail_ids])
    summary_rows = []
    for name, scope in dict(combined=report, **rounds).items():
        for family, funcs in scope["groups"].items():
            for function, metrics in funcs.items():
                for metric, values in metrics.items():
                    summary_rows.append(dict(round=name, family=family, function=function, metric=metric, **values))
    table(root / "summary.csv", summary_rows)
    dump(root / "invalid-samples.json", combined["invalid"])
    return combined, report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=pathlib.Path)
    parser.add_argument("--detail", type=pathlib.Path, help="independent diagnostic run")
    parser.add_argument("--charts", action="store_true")
    args = parser.parse_args()
    data, report = analyze(args.results)
    detail, diagnostic = analyze(args.detail) if args.detail else (None, None)
    if args.charts:
        from importlib import import_module
        import_module("v07_latency_charts").draw(args.results, data, detail)
    for result in (report, diagnostic):
        if result is not None:
            print(result["validity"], flush=True)
    return int(any(result["validity"]["invalid"] or result["validity"]["trace_errors"] or
                   any(v["valid"] != v["planned"] for v in result["counts"].values())
                   for result in (report, diagnostic) if result is not None))


if __name__ == "__main__":
    raise SystemExit(main())
