"""Tiny read-only HTTP service with a release manifest."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from email.utils import formatdate
from io import BytesIO
import json
import signal
import socket
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import BoundedSemaphore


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
            if mesh and self.path == "/version" and not self.close_connection:
                self.wfile.write(version_reply(int(time.time())))
                return
            if mesh and self.path in ("/readyz", "/version"):
                self.reply(*serving)
                return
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
        # Envoy pools HTTP/1.1 connections. Each active upstream socket
        # needs its own handler so idle keep-alives never block new requests.
        # These immutable GET replies do not depend on per-request Envoy
        # headers. Cache rendering while still parsing each HTTP request.
        @lru_cache(maxsize=4)
        def version_reply(second):
            code, payload = serving
            return (f"HTTP/1.1 {code} {Handler.responses[code][0]}\r\n"
                    f"Content-Type: application/json\r\nContent-Length: {len(payload)}\r\n"
                    f"Cache-Control: no-store\r\nDate: {formatdate(second, usegmt=True)}\r\n\r\n"
                    ).encode() + payload

        class MeshHTTPServer(ThreadingHTTPServer):
            request_queue_size = 1024

        return MeshHTTPServer((host, port), Handler)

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
