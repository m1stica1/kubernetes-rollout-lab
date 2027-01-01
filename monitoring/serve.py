"""Read-only metrics endpoint. Only kubectl exec can replace its local snapshot."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import sys

SNAPSHOT = Path("/snapshots/metrics")


def publish(stream):
    temporary = SNAPSHOT.with_suffix(".tmp")
    for line in stream:
        temporary.write_text(json.loads(line), encoding="utf-8")
        temporary.replace(SNAPSHOT)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/healthz":
            data = b"ready\n"
        elif self.path == "/metrics":
            data = SNAPSHOT.read_bytes() if SNAPSHOT.is_file() else b""
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *_):
        pass


if __name__ == "__main__":
    if sys.argv[1:] == ["publish"]:
        publish(sys.stdin)
    else:
        with HTTPServer(("0.0.0.0", 9100), Handler) as server:
            server.serve_forever()
