"""Tiny read-only HTTP service with a release manifest."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from email.utils import formatdate
from io import BytesIO
import json
import selectors
import signal
import socket
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import BoundedSemaphore, Event


class LabHTTPServer(ThreadingHTTPServer):
    request_queue_size = 1024
    worker_count = 8

    def __init__(self, *args, **kwargs):
        self.workers = ThreadPoolExecutor(max_workers=self.worker_count)
        self.slots = BoundedSemaphore(self.worker_count)
        super().__init__(*args, **kwargs)

    def server_bind(self):
        if hasattr(socket, "TCP_DEFER_ACCEPT"):
            # The Linux listener can wait for data before waking up accept().
            self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_DEFER_ACCEPT, 1)
        super().server_bind()

    def process_request(self, request, client_address):
        # A complete request is ready to parse without a thread handoff.
        # Fragmented headers and idle connections still use bounded workers.
        if hasattr(socket, "MSG_DONTWAIT"):
            try:
                head = request.recv(4096, socket.MSG_PEEK | socket.MSG_DONTWAIT)
            except BlockingIOError:
                head = b""
            if (head.startswith(b"GET ") and head.endswith(b"\r\n\r\n")
                    and head.count(b"\r\n\r\n") == 1):
                request.settimeout(1)
                raw = request.recv(len(head))
                if raw != head:
                    raise ConnectionError("Incomplete request")
                request.sendall(self.render(raw, int(time.time())))
                self.shutdown_request(request)
                return
        self.slots.acquire()
        try:
            job = self.workers.submit(self.process_request_thread, request, client_address)
        except Exception:
            self.slots.release()
            raise
        job.add_done_callback(lambda _: self.slots.release())

    def server_close(self):
        super().server_close()
        self.workers.shutdown()


class MeshHTTPServer(ThreadingHTTPServer):
    """Serve the mesh's short, bodyless GETs on one event loop per replica."""
    request_queue_size = 512

    def __init__(self, address, handler, serving, health):
        super().__init__(address, handler)
        self.stopped = Event()
        self.routes = {b"/": health, b"/healthz": health, b"/version": serving, b"/readyz": serving}

    @staticmethod
    @lru_cache(maxsize=12)
    def reply(code, body, second):
        date = formatdate(second, usegmt=True)
        return (f"HTTP/1.1 {code} {BaseHTTPRequestHandler.responses[code][0]}\r\n"
                f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n"
                f"Cache-Control: no-store\r\nDate: {date}\r\n\r\n").encode() + body

    def shutdown(self):
        self.stopped.set()

    def serve_forever(self, poll_interval=0.25):
        # The proxy pools connections. An idle upstream connection must not
        # reserve a thread or make a busy replica wait for another request.
        self.socket.setblocking(False)
        pool = selectors.DefaultSelector()
        pool.register(self.socket, selectors.EVENT_READ)
        try:
            while not self.stopped.is_set():
                for key, _ in pool.select(poll_interval):
                    sock = key.fileobj
                    if sock is self.socket:
                        conn, _ = sock.accept()
                        conn.setblocking(False)
                        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                        pool.register(conn, selectors.EVENT_READ, b"")
                        continue
                    try:
                        data = sock.recv(16384)
                        if data and self.respond(pool, sock, key.data + data):
                            continue
                    except OSError:
                        pass
                    pool.unregister(sock)
                    sock.close()
        finally:
            for key in list(pool.get_map().values()):
                if key.fileobj is not self.socket:
                    key.fileobj.close()
            pool.close()

    def respond(self, pool, sock, data):
        while data:
            head, sep, data = data.partition(b"\r\n\r\n")
            if len(head) > 16384:
                return False
            if not sep:
                pool.modify(sock, selectors.EVENT_READ, head)
                return True
            request, _, headers = head.partition(b"\r\n")
            parts = request.split()
            if len(parts) != 3 or parts[0] != b"GET" or parts[2] != b"HTTP/1.1":
                return False
            fields = headers.lower()
            if b"transfer-encoding:" in fields or b"content-length:" in fields:
                for line in fields.split(b"\r\n"):
                    if line.startswith(b"transfer-encoding:") or (
                            line.startswith(b"content-length:") and line.split(b":", 1)[1].strip() != b"0"):
                        return False
            code, body = self.routes.get(parts[1], (404, b'{"error":"not found"}'))
            sock.sendall(self.reply(code, body, int(time.time())))
            if b"connection: close" in fields:
                return False
        if pool.get_key(sock).data:
            pool.modify(sock, selectors.EVENT_READ, b"")
        return True


def load_release(path):
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get("version"), str) or not data["version"]:
        raise ValueError("a non-empty version is required")
    if type(data.get("healthy")) is not bool:
        raise ValueError("healthy must be a boolean")
    return data


def make_server(host, port, manifest, *, mesh=False):
    # Each read-only image carries one release. A new Pod loads a new manifest.
    try:
        release = load_release(manifest)
        healthy = release["healthy"]
        status = 200 if healthy else 503
        body = json.dumps({"version": release["version"],
                           "status": "ok" if healthy else "unhealthy"}).encode()
        # A routable canary can fail a deeper health check. In the Istio
        # experiment only, v3 still serves valid traffic during that fault.
        serving = status, body
        if mesh and release["version"] == "v3":
            serving = 200, b'{"version":"v3","status":"ok"}'
    except (OSError, ValueError):
        status, body = 503, b'{"status":"unavailable"}'
        serving = status, body

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1" if mesh else "HTTP/1.0"
        timeout = 90 if mesh else 1
        wbufsize = 4096

        def do_GET(self):
            if self.path not in ("/", "/healthz", "/version"):
                self.reply(404, b'{"error":"not found"}')
                return
            self.reply(status, body)

        def reply(self, status, body):
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    if mesh:
        return MeshHTTPServer((host, port), Handler, serving, (status, body))

    class BufferedHandler(Handler):
        def setup(self):
            self.rfile = BytesIO(self.request)
            self.wfile = BytesIO()

        def finish(self):
            self.response = self.wfile.getvalue()
            super().finish()

    server = LabHTTPServer((host, port), Handler)

    @lru_cache(maxsize=32)
    def render(raw, second):
        # A release is immutable. Key the rendered response on the complete GET
        # and current second (HTTP Date), with a separate cache for each server.
        return BufferedHandler(raw, (host, port), server).response

    server.render = render
    return server


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--manifest", default="release.json")
    parser.add_argument("--mesh", action="store_true", help="Use the Istio experiment's readiness and HTTP/1.1")
    args = parser.parse_args()
    # As PID 1 in the Pod, explicitly handle SIGTERM after preStop has drained
    # Service routing. The context manager waits for remaining worker requests.
    def terminate(*_):
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, terminate)
    with make_server(args.host, args.port, args.manifest, mesh=args.mesh) as server:
        print(f"Listening on {args.host}:{server.server_port}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
