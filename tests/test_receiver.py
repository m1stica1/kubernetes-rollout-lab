from http.client import HTTPConnection
from io import StringIO
import json
from pathlib import Path
import tempfile
from threading import Thread
import unittest
from unittest.mock import patch

from monitoring import receiver


def webhook(status):
    alert = dict(status=status, labels={"alertname": "HighLatency", "job": "rollout-drill",
                                        "severity": "warning"},
                 annotations={"summary": "p95 exceeded its threshold"},
                 startsAt="2027-01-01T10:00:00Z", fingerprint="0123456789abcdef",
                 endsAt="2027-01-01T10:01:00Z" if status == "resolved" else "0001-01-01T00:00:00Z")
    return dict(version="4", receiver="lab-webhook", alerts=[alert], status=status, truncatedAlerts=0)


class ReceiverTests(unittest.TestCase):
    def setUp(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(root) / "notifications.jsonl"
        self.enterContext(patch.object(receiver, "EVENTS", self.path))
        self.output = self.enterContext(patch("sys.stdout", new_callable=StringIO))
        server = self.enterContext(receiver.ThreadingHTTPServer(("127.0.0.1", 0), receiver.Handler))
        self.address = server.server_address
        worker = Thread(target=server.serve_forever, args=(0.02,))
        worker.start()
        self.addCleanup(worker.join)
        self.addCleanup(server.shutdown)

    def send(self, body=None, path="/alerts"):
        conn = HTTPConnection(*self.address, timeout=3)
        try:
            conn.request("GET" if body is None else "POST", path, body)
            reply = conn.getresponse()
            reply.read()
            return reply.status
        finally:
            conn.close()

    def test_delivery_and_recovery_persist_before_ack(self):
        self.assertEqual(self.send(path="/healthz"), 200)
        for status in ("firing", "resolved"):
            message = webhook(status)
            self.assertEqual(self.send(json.dumps(message)), 204)
            lines = self.path.read_text().splitlines()
            self.assertEqual(lines, self.output.getvalue().splitlines())
            event = json.loads(lines[-1])
            self.assertGreater(event.pop("received_ms"), 0)
            self.assertEqual(event, dict(receiver="lab-webhook", **message["alerts"][0]))
        self.assertEqual(len(lines), 2)

    def test_invalid_or_partial_group_is_never_recorded(self):
        message = webhook("firing")
        for invalid in (dict(message, version="3"), dict(message, truncatedAlerts=1),
                        dict(message, alerts=message["alerts"] + [{}]),
                        dict(message, alerts=[dict(message["alerts"][0], labels={})])):
            self.assertEqual(self.send(json.dumps(invalid)), 400)
        self.assertEqual(self.send(b"{"), 400)
        self.assertEqual(self.send(b"{}" * (receiver.MAX_BODY // 2 + 1)), 413)
        self.assertEqual(self.send(b"{}", path="/healthz"), 404)
        self.assertFalse(self.path.exists())
        self.assertEqual(self.output.getvalue(), "")

    def test_storage_failure_is_not_acknowledged(self):
        with patch.object(receiver, "EVENTS", self.path.parent):
            self.assertEqual(self.send(json.dumps(webhook("firing"))), 503)
        self.assertEqual(self.output.getvalue(), "")
