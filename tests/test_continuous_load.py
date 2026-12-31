from http.client import HTTPConnection
from pathlib import Path
import threading
import unittest
from unittest.mock import patch

from app import make_server
from scripts import continuous_load as load


class ContinuousClientTests(unittest.TestCase):
    def test_rate_and_capacity_for_one_second_of_pending_connections(self):
        self.assertEqual(load.RPS, 100)
        self.assertEqual(load.PERIOD_NS, 10_000_000)
        self.assertGreater(load.MAX_IN_FLIGHT, load.RPS)

    def test_real_http_responses_and_cold_start(self):
        manifest = Path(__file__).resolve().parents[1] / "releases" / "v1.json"
        with make_server("127.0.0.1", 0, manifest) as server:
            with patch.object(load, "HTTPConnection",
                              side_effect=lambda *a, **kw: HTTPConnection("127.0.0.1", server.server_port, **kw)):
                worker = threading.Thread(target=server.serve_forever, daemon=True)
                worker.start()
                try:
                    self.assertEqual(load.request(), (200, "v1", "ok"))
                finally:
                    server.shutdown()
                    worker.join(timeout=3)
        with patch.object(load, "HTTPConnection") as create:
            create.return_value.request.side_effect = ConnectionRefusedError
            self.assertEqual(load.request(), (0, "unknown", "transport"))
            create.return_value.request.assert_called_once()
            create.return_value.close.assert_called_once()

    def test_single_attempt_no_retry_or_redirect(self):
        for status, body, outcome in (
            (503, b'{"version":"v3","status":"unhealthy"}', "http"),
            (302, b"", "http"),
            (200, b"not json", "invalid"),
            (200, b'{"version":"v2","status":"unhealthy"}', "invalid"),
            (200, b'{"version":"v1","status":"ok","extra":true}', "invalid"),
            (200, b'{"version":"v2","status":"ok"}', "ok"),
        ):
            with self.subTest(status=status, body=body), patch.object(load, "HTTPConnection") as create:
                conn = create.return_value
                response = conn.getresponse.return_value
                response.status = status
                response.read.return_value = body
                self.assertEqual(load.request()[2], outcome)
                create.assert_called_once_with("demo.rollout-lab.svc.cluster.local", 8080, timeout=1)
                conn.request.assert_called_once_with("GET", "/version", headers={"Connection": "close"})
                conn.close.assert_called_once()

    def test_timeout_remains_visible(self):
        with patch.object(load, "HTTPConnection") as create:
            create.return_value.getresponse.side_effect = TimeoutError
            self.assertEqual(load.request(), (0, "unknown", "timeout"))
            create.return_value.request.assert_called_once()
            create.return_value.close.assert_called_once()
