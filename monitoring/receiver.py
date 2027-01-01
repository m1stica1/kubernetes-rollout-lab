"""Receive Alertmanager v4 webhooks inside the disposable rollout lab."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from threading import Lock
import time

EVENTS = Path("/events/notifications.jsonl")
MAX_BODY = 128 * 1024
MAX_LOG = 1024 * 1024
WRITE_LOCK = Lock()


def records(payload, received_ms):
    """Validate the entire notification before recording any member of a group."""
    if not isinstance(payload, dict) or payload.get("version") != "4" or payload.get("truncatedAlerts"):
        raise ValueError("Expected a complete v4 webhook")
    receiver = payload.get("receiver")
    alerts = payload.get("alerts")
    if not isinstance(receiver, str) or not receiver or not isinstance(alerts, list) or not 1 <= len(alerts) <= 64:
        raise ValueError("Missing receiver or invalid alert count")
    rows = []
    for alert in alerts:
        if not isinstance(alert, dict) or alert.get("status") not in ("firing", "resolved"):
            raise ValueError("Invalid alert status")
        for field in ("labels", "annotations"):
            values = alert.get(field)
            if not isinstance(values, dict) or not all(isinstance(v, str) for v in values.values()):
                raise ValueError("Invalid label or annotation")
        if not all(alert["labels"].get(key) for key in ("alertname", "job")):
            raise ValueError("Missing routing labels")
        if not all(isinstance(alert.get(k), str) and alert[k] for k in ("startsAt", "endsAt", "fingerprint")):
            raise ValueError("Missing alert identity or timestamps")
        row = {k: alert[k] for k in ("status", "labels", "annotations", "startsAt", "endsAt", "fingerprint")}
        rows.append(json.dumps(dict(received_ms=received_ms, receiver=receiver, **row)) + "\n")
    return "".join(rows)


class Handler(BaseHTTPRequestHandler):
    timeout = 5

    def do_GET(self):
        if self.path != "/healthz":
            self.send_error(404)
            return
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ready\n")

    def do_POST(self):
        if self.path != "/alerts":
            self.send_error(404)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= MAX_BODY:
                self.send_error(413)
                return
            body = self.rfile.read(length)
            if len(body) != length:
                raise ValueError("Incomplete webhook")
            lines = records(json.loads(body), time.time_ns() // 1_000_000)
        except (ValueError, RecursionError):
            self.send_error(400)
            return
        try:
            with WRITE_LOCK, EVENTS.open("ab") as log:
                data = lines.encode()
                if log.tell() + len(data) > MAX_LOG:
                    self.send_error(507)
                    return
                log.write(data)
                log.flush()
                os.fsync(log.fileno())
                print(lines, end="", flush=True)
        except OSError:
            self.send_error(503)
            return
        self.send_response(204)
        self.end_headers()

    def log_message(self, *_):
        pass


if __name__ == "__main__":
    EVENTS.touch(exist_ok=True)
    with ThreadingHTTPServer(("0.0.0.0", 9094), Handler) as server:
        server.serve_forever()
