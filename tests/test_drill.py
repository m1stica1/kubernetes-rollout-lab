from http.server import HTTPServer
import json
from pathlib import Path
import tempfile
from threading import Thread
import unittest
from unittest.mock import patch

from monitoring import drill


class AlertDrillTests(unittest.TestCase):
    def test_fault_windows_recover_automatically(self):
        for phase, start, end in (("outage", 60, 100), ("errors", 200, 240), ("latency", 340, 380)):
            self.assertEqual(drill.phase_at(start * 1000 - 1), "healthy")
            self.assertEqual(drill.phase_at(start * 1000), phase)
            self.assertEqual(drill.phase_at(end * 1000 - 1), phase)
            self.assertEqual(drill.phase_at(end * 1000), "healthy")

    def test_loopback_responses_and_measured_delay(self):
        with HTTPServer(("127.0.0.1", 0), drill.Fixture) as server:
            worker = Thread(target=server.serve_forever, args=(0.02,), daemon=True)
            worker.start()
            try:
                port = server.server_port
                self.assertEqual(drill.probe(port, "outage", 0)[0], "503")
                codes = [drill.probe(port, "errors", i)[0] for i in range(20)]
                self.assertEqual(codes.count("500"), 2)
                self.assertEqual(codes.count("200"), 18)
                code, duration = drill.probe(port, "latency", 0)
                self.assertEqual(code, "200")
                self.assertGreaterEqual(duration, 0.075)
                self.assertEqual(drill.probe(port, "healthy", 0)[0], "200")
            finally:
                server.shutdown()
                worker.join()

    def test_http_counts_and_cumulative_histogram(self):
        metric = drill.Metrics()
        self.assertIn(b'rollout_requests_total{version="v2",result="error"} 0\n', metric.render())
        metric.observe("200", 0.005)
        metric.observe("500", 0.08)
        metric.observe("503", 1.1)
        text = metric.render().decode()
        self.assertIn('rollout_requests_total{version="v2",result="error"} 2\n', text)
        self.assertIn('drill_http_responses_total{code="503"} 1\n', text)
        for limit, count in (("0.005", 1), ("0.075", 1), ("0.1", 2), ("+Inf", 3)):
            self.assertIn(f'rollout_request_duration_seconds_bucket{{le="{limit}"}} {count}\n', text)
        self.assertIn("rollout_request_duration_seconds_count 3\n", text)

    def test_phase_evidence_uses_measured_nearest_rank(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(drill, "ROOT", Path(tmp)):
            drill.record("errors", 100, 200, [("200", 0.003)] * 19 + [("500", 0.6)])
            row = json.loads((drill.ROOT / "phases.jsonl").read_text())
        self.assertEqual(row, {"phase": "errors", "start_ms": 100, "end_ms": 200,
                               "counts": {"200": 19, "500": 1}, "p95_ms": 3.0})
