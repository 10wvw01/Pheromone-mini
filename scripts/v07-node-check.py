"""Exercise live Node RPCs with this process's kernel identity."""

import json
import os
import pathlib
import socket
import struct
import sys
import time
import uuid


class Connection:
    # 打开 Node 或 Queue 验收套接字并准备请求身份。
    # 参数：path 为文件或套接字路径；queue 为是否采用 Queue 协议。
    def __init__(self, path, queue=False):
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.socket.settimeout(3)
        self.socket.connect(str(path))
        self.stream = self.socket.makefile("rb")
        self.queue = queue
        self.client = uuid.uuid4().hex
        self.sequence = 0
        self.events = []

    # 调用给定协议操作并等待响应。
    # 参数：operation 为IPC 操作名称；payload 为请求的业务字段。
    # 返回：与请求标识匹配的响应。
    def rpc(self, operation, payload):
        self.sequence += 1
        request_id = f"{self.client}:{self.sequence}"
        request = {"protocol_version": 1, "client_instance_id": self.client,
                   "request_sequence": self.sequence, "request_id": request_id,
                   "message_type": operation, "payload": payload}
        if self.queue:
            request["request_created_monotonic_raw_ns"] = time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)
        wire = json.dumps(request).encode()
        self.socket.sendall(struct.pack(">I", len(wire)) + wire)
        while True:
            response = self.frame()
            if response.get("request_id") == request_id:
                return response
            self.events.append(response)

    # 读取一个完整的协议消息帧。
    # 返回：解码后的协议消息。
    def frame(self):
        header = self.stream.read(4)
        if len(header) != 4:
            raise RuntimeError("IPC peer closed before a complete frame")
        return json.loads(self.stream.read(struct.unpack(">I", header)[0]))

    # 等待指定进程进入给定状态。
    # 参数：process 为用于缩小搜索范围的进程；expected 为预期的状态或结果。
    # 返回：等待指定进程进入给定状态所得的结果。
    def wait_state(self, process, expected):
        while True:
            event = self.events.pop(0) if self.events else self.frame()
            payload = event.get("payload", {})
            if payload.get("process_id") == process and payload.get("process_state") == expected:
                return event

    # 关闭验收客户端。
    def close(self):
        self.stream.close()
        self.socket.close()


# 检查 RPC 响应成功并提取负载。
# 参数：reply 为待检查的 RPC 响应。
# 返回：成功响应中的业务负载。
def ok(reply):
    assert reply["success"], reply
    return reply.get("payload")


# 执行 Node 注册、状态和清理契约检查。
def main():
    root = pathlib.Path(sys.argv[1])
    node = Connection(root / "node.sock")
    queue = Connection(root / "queue.sock", queue=True)
    try:
        outputs = ok(queue.rpc("LIST_TASK_OUTPUTS", {}))
        assert outputs
        pid = os.getpid()
        fields = pathlib.Path("/proc/self/stat").read_text().rsplit(")", 1)[1].split()
        start_ticks = int(fields[19])
        boot = pathlib.Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        identity = {"pid": pid, "start_ticks": start_ticks,
                    "node_boot_id": boot, "config_digest": outputs[0]["config_digest"]}
        wrong = dict(identity, config_digest="wrong-digest")
        assert node.rpc("REGISTER_PROCESS", wrong)["error_code"] == "CONFIG_DIGEST_MISMATCH"
        wrong = dict(identity, start_ticks=start_ticks + 1)
        assert node.rpc("REGISTER_PROCESS", wrong)["error_code"] == "INVALID_PROCESS_IDENTITY"
        registered = ok(node.rpc("REGISTER_PROCESS", identity))
        again = ok(node.rpc("REGISTER_PROCESS", identity))
        assert registered == again and registered["process_state"] == "NOT_READY", (registered, again)
        pid_key = registered["process_id"]
        (root / "node-contract-owner").write_text(pid_key)
        output = registered["task_output"]
        assert registered["task_input"]["queue_generation"] > 0
        # Submit as a registered NOT_READY source with no Output consumer.
        session = "not-ready-source"
        task = {"task_id": uuid.uuid4().hex + ":1", "source_process_id": pid_key, "target_process_id": "",
                "app_name": "ingest", "func_name": "normalize", "so_name": "normalize.so",
                "data_addr": sys.argv[2], "session_id": session}
        task_input = registered["task_input"]
        result = ok(queue.rpc("TRY_WRITE", {"queue_id": task_input["queue_id"],
                                            "queue_generation": task_input["queue_generation"], "task": task}))
        assert result["accepted"], result
        execution = None
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and execution is None:
            for line in (root / "business-b.log").read_text().splitlines():
                if session in line:
                    record = json.loads(line)
                    if record["msg"] == "business task executed":
                        execution = record
                        break
            time.sleep(.01)
        assert execution is not None and execution["sum"] == 42 and execution["data_addr"] == task["data_addr"], execution

        now = time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)
        base = {"process_id": pid_key, "node_boot_id": boot, "cpu_available_cores": 1.0,
                "memory_available_bytes": 67108864, "cpu_resource_domain_ids": ["UNKNOWN"],
                "memory_resource_domain_ids": ["UNKNOWN"], "cgroup_version": 0, "cgroup_path": ""}

        # 向 Node 提交指定进程的资源报告。
        # 参数：seq 为负载报告序号；when 为采样时刻；status 为报告中的进程状态；fields 为需要匹配或随控制消息传递的字段。
        def report(seq, when, status, **fields):
            request = dict(base, sequence=seq, sampled_at_monotonic_raw_ns=when, **fields)
            result = ok(node.rpc("PROCESS_LOAD_REPORT", request))
            assert result["status"] == status, result

        report(1, now - 201000000, "STALE")
        report(2, now + 1000000000, "INVALID_REPORT")
        report(3, now, "ACCEPTED")
        report(3, now, "DUPLICATE")
        conflict = dict(base, sequence=3, sampled_at_monotonic_raw_ns=now)
        conflict["cpu_available_cores"] = 2.0
        assert ok(node.rpc("PROCESS_LOAD_REPORT", conflict))["status"] == "SEQUENCE_CONFLICT"
        report(2, now, "STALE")
        assert ok(node.rpc("REGISTER_PROCESS", identity))["process_state"] == "NOT_READY"
        snap = ok(queue.rpc("SUBSCRIBE", {
            "queue_id": output["queue_id"], "queue_generation": output["queue_generation"],
            "subscriber_id": pid_key, "mode": "CONSUMER", "event_mask": ["READABLE"],
        }))
        ready = node.wait_state(pid_key, "READY")
        # No newer sample arrives, so absolute time must revoke eligibility.
        stale = node.wait_state(pid_key, "NOT_READY")
        assert stale["event_sequence"] > ready["event_sequence"]
        assert stale["payload"]["reason"] == "STALE", stale
        report(4, time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW), "ACCEPTED")
        node.wait_state(pid_key, "READY")
        ok(queue.rpc("UNSUBSCRIBE", {"queue_id": output["queue_id"], "subscription_id": snap["subscription_id"]}))
        unsubscribed = node.wait_state(pid_key, "NOT_READY")
        assert unsubscribed["payload"]["reason"] == "OUTPUT_UNAVAILABLE", unsubscribed
        response = ok(node.rpc("UNREGISTER_PROCESS", {"process_id": pid_key, "reason_code": "NORMAL_SHUTDOWN"}))
        assert response["queue_state"] == "RETIRED", response
        repeat = ok(node.rpc("UNREGISTER_PROCESS", {"process_id": pid_key, "reason_code": "NORMAL_SHUTDOWN"}))
        assert repeat["queue_state"] == "RETIRED", repeat
        print(json.dumps({"process_id": pid_key, "pid": pid, "output_generation": output["queue_generation"],
                          "ready_event": ready, "stale_event": stale, "unsubscribe_event": unsubscribed,
                          "not_ready_source_execution": execution, "unregister": response}))
    finally:
        node.close()
        queue.close()


if __name__ == "__main__":
    main()
