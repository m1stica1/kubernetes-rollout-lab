"""Read-only metrics endpoint and independent release health sampler."""
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, HTTPServer
import ipaddress
import json
import os
from pathlib import Path
import sys
from threading import Thread
import time

SNAPSHOT = Path("/snapshots/metrics")
TARGET = Path("/snapshots/target.json")
AUDIT = Path("/snapshots/probes.jsonl")
PRIVATE = tuple(map(ipaddress.ip_network, ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7")))


def publish(stream):
    temporary = SNAPSHOT.with_suffix(".tmp")
    for line in stream:
        temporary.write_text(json.loads(line), encoding="utf-8")
        temporary.replace(SNAPSHOT)


def configure(args):
    """Only the runner can switch targets, via kubectl exec after Pod checks."""
    if args == ["baseline"]:
        cycle, host = 0, "demo"
    elif args == ["mesh-stable"]:
        cycle, host = 0, "demo-stable.rollout-lab.svc.cluster.local"
    elif args == ["mesh-canary"]:
        cycle, host = 1, "demo-canary.rollout-lab.svc.cluster.local"
    elif len(args) == 3 and args[0] == "candidate" and args[1] in ("1", "2", "3", "4", "5"):
        address = ipaddress.ip_address(args[2])
        if "%" in args[2] or not any(address in net for net in PRIVATE):
            raise ValueError("Expected a private Pod IP")
        cycle, host = int(args[1]), str(address)
    else:
        raise ValueError("Unknown release probe target")
    tmp = TARGET.with_suffix(".tmp")
    tmp.write_text(json.dumps(dict(cycle=cycle, host=host)), encoding="utf-8")
    tmp.replace(TARGET)


def probe(cycle, host):
    conn = HTTPConnection(host, 8080, timeout=1)
    status, version, ok, failure = 0, "unknown", False, False
    try:
        conn.request("GET", "/healthz")
        response = conn.getresponse()
        status = response.status
        data = response.read(1025)
        if len(data) <= 1024:
            body = json.loads(data)
            if isinstance(body, dict) and body.get("version") in ("v1", "v2", "v3"):
                version = body["version"]
                expected = ("v3",) if cycle else ("v1", "v2")
                ok = (status == 200 and version in expected and
                      body == {"version": version, "status": "ok"})
                failure = bool(cycle and status == 503 and
                               body == {"version": "v3", "status": "unhealthy"})
    except (OSError, HTTPException, ValueError):
        pass
    finally:
        conn.close()
    return dict(time_ms=time.time_ns() // 1_000_000, cycle=cycle, status=status,
                version=version, ok=ok, v3_failure=failure)


class ReleaseSampler:
    def __init__(self):
        self.good = self.bad = self.cycle = self.failures = self.last_ms = 0
        self.snapshot = self.render()

    def render(self):
        lines = [
            "# TYPE rollout_release_probes_total counter",
            f'rollout_release_probes_total{{result="ok"}} {self.good}',
            f'rollout_release_probes_total{{result="error"}} {self.bad}',
            f"rollout_release_v3_failures {self.failures}",
            f"rollout_release_last_timestamp_seconds {self.last_ms / 1000:.3f}",
        ]
        if self.cycle:
            lines.append(f'rollout_release_active{{cycle="{self.cycle}"}} 1')
        return ("\n".join(lines) + "\n").encode()

    def sample(self):
        if not TARGET.exists():
            return
        row = probe(**json.loads(TARGET.read_text(encoding="utf-8")))
        with AUDIT.open("ab") as log:
            line = (json.dumps(row, separators=(",", ":")) + "\n").encode()
            if log.tell() + len(line) > 4 * 1024 * 1024:
                raise RuntimeError("Release audit limit reached")
            log.write(line)
            log.flush()
            os.fsync(log.fileno())
        if self.cycle != row["cycle"]:
            self.cycle, self.failures = row["cycle"], 0
        self.failures += row["v3_failure"]
        self.good += row["ok"]
        self.bad += not row["ok"]
        self.last_ms = row["time_ms"]
        # A scrape always sees a complete set of counters backed by the audit.
        self.snapshot = self.render()

    def run(self):
        deadline = time.monotonic()
        while True:
            self.sample()
            deadline = max(deadline + 0.2, time.monotonic())
            time.sleep(max(0, deadline - time.monotonic()))


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/healthz":
            data = b"ready\n"
        elif self.path == "/metrics":
            data = SNAPSHOT.read_bytes() if SNAPSHOT.is_file() else b""
            data += self.server.sampler.snapshot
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
    elif sys.argv[1:]:
        configure(sys.argv[1:])
    else:
        with HTTPServer(("0.0.0.0", 9100), Handler) as server:
            server.sampler = ReleaseSampler()
            Thread(target=server.sampler.run, daemon=True).start()
            server.serve_forever()
