"""Probe a loopback-only HTTP fixture at 10 RPS for the alert delivery drill."""
from collections import Counter
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import math
from pathlib import Path
from threading import Thread
import time


ROOT = Path("/drill")
WINDOWS = (("outage", 60, 100), ("errors", 200, 240), ("latency", 340, 380))
LIMITS = (0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 1)


def phase_at(offset_ms):
    for name, start, end in WINDOWS:
        if start * 1000 <= offset_ms < end * 1000:
            return name
    return "healthy"


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, data=b""):
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *_):
        pass


class Fixture(Handler):
    def do_GET(self):
        if self.path == "/latency":
            time.sleep(0.080)
        self.reply({"/outage": 503, "/errors": 500}.get(self.path, 200))


class Exporter(Handler):
    def do_GET(self):
        if self.path == "/healthz":
            self.reply(200, b"ready\n")
        elif self.path == "/metrics":
            self.reply(200, self.server.snapshot)
        else:
            self.reply(404)


def probe(port, phase, index):
    if phase == "errors" and index % 10 != 0:
        phase = "healthy"
    conn = HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        start = time.monotonic()
        conn.request("GET", "/" + phase)
        response = conn.getresponse()
        response.read()
        return str(response.status), time.monotonic() - start
    finally:
        conn.close()


class Metrics:
    def __init__(self):
        self.codes = Counter()
        self.buckets = Counter()
        self.total_seconds = 0.0

    def observe(self, code, seconds):
        self.codes[code] += 1
        self.total_seconds += seconds
        for limit in LIMITS:
            if seconds <= limit:
                self.buckets[limit] += 1

    def render(self):
        count = self.codes.total()
        success = self.codes["200"]
        name = "rollout_request_duration_seconds"
        lines = [
            "# TYPE rollout_requests_total counter",
            f'rollout_requests_total{{version="v2",result="ok"}} {success}',
            f'rollout_requests_total{{version="v2",result="error"}} {count - success}',
            "# TYPE drill_http_responses_total counter",
            *(f'drill_http_responses_total{{code="{code}"}} {self.codes[code]}'
              for code in ("200", "500", "503")),
            f"# TYPE {name} histogram",
            *(f'{name}_bucket{{le="{limit}"}} {self.buckets[limit]}' for limit in LIMITS),
            f'{name}_bucket{{le="+Inf"}} {count}',
            f"{name}_count {count}",
            f"{name}_sum {self.total_seconds}",
        ]
        return ("\n".join(lines) + "\n").encode()


def record(phase, start_ms, end_ms, samples):
    durations = sorted(duration for _, duration in samples)
    p95 = durations[math.ceil(0.95 * len(durations)) - 1]
    row = dict(phase=phase, start_ms=start_ms, end_ms=end_ms,
               counts=Counter(code for code, _ in samples), p95_ms=round(p95 * 1000, 3))
    with (ROOT / "phases.jsonl").open("a", encoding="utf-8") as output:
        print(json.dumps(row), file=output)


def run(port, exporter, metrics):
    marker = ROOT / "start-ms.txt"
    origin = None
    phase = "healthy"
    samples = []
    deadline = time.monotonic()
    while True:
        if origin is None and marker.exists():
            value = marker.read_text().strip()
            if value:
                origin = int(value)
        now = time.time_ns() // 1_000_000
        current = phase_at(now - origin) if origin is not None else "healthy"
        if current != phase:
            if samples:
                record(phase, started, now, samples)
                samples.clear()
            phase, started = current, now
        sample = probe(port, phase, len(samples))
        if phase != "healthy":
            samples.append(sample)
        metrics.observe(*sample)
        exporter.snapshot = metrics.render()
        deadline = max(deadline + 0.1, time.monotonic())
        time.sleep(max(0, deadline - time.monotonic()))


if __name__ == "__main__":
    with (HTTPServer(("127.0.0.1", 0), Fixture) as fixture,
          HTTPServer(("0.0.0.0", 9101), Exporter) as exporter):
        metrics = Metrics()
        exporter.snapshot = metrics.render()
        for server in (fixture, exporter):
            Thread(target=server.serve_forever, daemon=True).start()
        run(fixture.server_port, exporter, metrics)
