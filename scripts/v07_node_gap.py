"""Forward real Node IPC and drop one state event for the selected business PID."""

import json
import socket
import socketserver
import struct
import threading


class NodeEventGap(socketserver.ThreadingUnixStreamServer):
    daemon_threads = True

    def __init__(self, front, backend):
        super().__init__(str(front), ProxyConnection)
        self.backend = str(backend)
        self.active_process = ""
        self.dropped = None
        self.guard = threading.Lock()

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

    def forward_requests(self, backend):
        try:
            while chunk := self.request.recv(8192):
                backend.sendall(chunk)
        except (ConnectionError, OSError):
            pass
        finally:
            shutdown(backend)


def shutdown(conn):
    try:
        conn.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
