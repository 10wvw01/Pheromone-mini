"""Forward real Node IPC and drop one state event for the selected business PID."""

import json
import socket
import socketserver
import struct
import threading


class NodeEventGap(socketserver.ThreadingUnixStreamServer):
    daemon_threads = True

    # 初始化转发代理的前端连接和后端地址。
    # 参数：front 为前端客户端连接；backend 为后端连接或套接字地址。
    def __init__(self, front, backend):
        super().__init__(str(front), ProxyConnection)
        self.backend = str(backend)
        self.active_process = ""
        self.dropped = None
        self.guard = threading.Lock()

    # 判断当前响应是否应被测试代理丢弃。
    # 参数：body 为接收到的 IPC 帧正文。
    # 返回：是否丢弃该响应。
    def should_drop(self, body):
        response = json.loads(body)
        if response.get("message_type") != "PROCESS_STATE_CHANGED":
            return False
        state = response["payload"]
        with self.guard:
            if self.dropped is not None or state["process_id"] != self.active_process or state["reason"] != "STALE":
                return False
            self.dropped = response
            return True


class ProxyConnection(socketserver.BaseRequestHandler):
    # 双向代理一条连接并应用响应过滤。
    def handle(self):
        with socket.socket(socket.AF_UNIX) as backend:
            backend.connect(self.server.backend)
            upstream = threading.Thread(target=self.forward_requests, args=(backend,), daemon=True)
            upstream.start()
            try:
                with backend.makefile("rb") as frames:
                    while header := frames.read(4):
                        body = frames.read(struct.unpack(">I", header)[0])
                        if not self.server.should_drop(body):
                            self.request.sendall(header + body)
            except (ConnectionError, OSError):
                pass
            finally:
                shutdown(self.request)
                shutdown(backend)
                upstream.join()

    # 把前端请求持续转发至后端。
    # 参数：backend 为后端连接或套接字地址。
    def forward_requests(self, backend):
        try:
            while chunk := self.request.recv(8192):
                backend.sendall(chunk)
        except (ConnectionError, OSError):
            pass
        finally:
            shutdown(backend)


# 关闭连接并处理已经断开的情况。
# 参数：conn 为待操作的套接字连接。
def shutdown(conn):
    try:
        conn.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
