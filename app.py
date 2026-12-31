"""Tiny read-only HTTP service with a release manifest."""
import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


class LabHTTPServer(ThreadingHTTPServer):
    # Absorb brief scheduling stalls while a single ready replica serves the load.
    request_queue_size = 128


def load_release(path):
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get("version"), str) or not data["version"]:
        raise ValueError("a non-empty version is required")
    if type(data.get("healthy")) is not bool:
        raise ValueError("healthy must be a boolean")
    return data


def make_server(host, port, manifest):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path not in ("/", "/healthz", "/version"):
                self.reply(404, {"error": "not found"})
                return
            try:
                release = load_release(manifest)
            except (OSError, ValueError):
                self.reply(503, {"status": "unavailable"})
                return
            healthy = release["healthy"]
            self.reply(200 if healthy else 503,
                       {"version": release["version"], "status": "ok" if healthy else "unhealthy"})

        def reply(self, status, payload):
            body = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    return LabHTTPServer((host, port), Handler)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--manifest", default="release.json")
    args = parser.parse_args()
    with make_server(args.host, args.port, args.manifest) as server:
        print(f"Listening on {args.host}:{server.server_port}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
