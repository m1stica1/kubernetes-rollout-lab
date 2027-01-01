from http.client import HTTPConnection
import json
from pathlib import Path
import tempfile
from threading import Thread
import unittest
from unittest.mock import patch

from app import make_server
from monitoring import serve


class ReleaseProbeTests(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.multiple(serve, TARGET=root / "target.json",
                                         AUDIT=root / "probes.jsonl", SNAPSHOT=root / "metrics"))
        self.sampler = serve.ReleaseSampler()

    def test_idle_until_enabled_and_only_private_candidate_ips(self):
        self.sampler.sample()
        self.assertFalse(serve.AUDIT.exists())
        self.assertNotIn(b"rollout_release_active", self.sampler.snapshot)
        serve.configure(["baseline"])
        for value in ("127.0.0.1", "169.254.1.1", "https://demo", "10.1.1.1:8080", "192.0.2.1"):
            with self.assertRaises(ValueError):
                serve.configure(["candidate", "1", value])
        for cycle in ("0", "6", "1\n"):
            with self.assertRaises(ValueError):
                serve.configure(["candidate", cycle, "10.244.0.5"])
        self.assertEqual(json.loads(serve.TARGET.read_bytes()), dict(cycle=0, host="demo"))

    def test_real_health_probes_and_session_reset(self):
        def sample(release, expected_host):
            manifest = Path(__file__).resolve().parents[1] / "releases" / f"{release}.json"
            with make_server("127.0.0.1", 0, manifest) as web:
                worker = Thread(target=web.serve_forever, args=(0.02,))
                worker.start()
                try:
                    with patch.object(serve, "HTTPConnection",
                                      return_value=HTTPConnection("127.0.0.1", web.server_port, timeout=1)) as dial:
                        self.sampler.sample()
                        dial.assert_called_once_with(expected_host, 8080, timeout=1)
                finally:
                    web.shutdown()
                    worker.join()

        serve.configure(["baseline"])
        sample("v1", "demo")
        serve.configure(["candidate", "2", "10.244.0.7"])
        sample("v3", "10.244.0.7")
        self.assertIn(b'rollout_release_active{cycle="2"} 1', self.sampler.snapshot)
        self.assertIn(b"rollout_release_v3_failures 1", self.sampler.snapshot)
        serve.configure(["baseline"])
        sample("v2", "demo")
        rows = [json.loads(s) for s in serve.AUDIT.read_text().splitlines()]
        self.assertEqual([(r["cycle"], r["version"], r["status"], r["ok"], r["v3_failure"]) for r in rows],
                         [(0, "v1", 200, True, False), (2, "v3", 503, False, True),
                          (0, "v2", 200, True, False)])
        self.assertNotIn(b"rollout_release_active", self.sampler.snapshot)
        self.assertIn(b"rollout_release_v3_failures 0", self.sampler.snapshot)
        self.assertIn(b'rollout_release_probes_total{result="ok"} 2', self.sampler.snapshot)
        self.assertIn(b'rollout_release_probes_total{result="error"} 1', self.sampler.snapshot)

    def test_malformed_wrong_version_and_timeout_are_not_verified_failures(self):
        with patch.object(serve, "HTTPConnection") as dial:
            response = dial.return_value.getresponse.return_value
            for cycle, status, payload in [(1, 503, b"{"), (1, 503, b'{"version":"v3","status":"ok"}'),
                                           (1, 503, b'{"version":"v2","status":"unhealthy"}'),
                                           (0, 200, b'{"version":"v3","status":"ok"}')]:
                response.status = status
                response.read.return_value = payload
                row = serve.probe(cycle, "10.244.0.7")
                self.assertFalse(row["ok"] or row["v3_failure"])
            dial.return_value.request.side_effect = TimeoutError()
            row = serve.probe(1, "10.244.0.7")
            self.assertEqual(row["status"], 0)
            self.assertFalse(row["v3_failure"] or row["ok"])

    def test_audit_failure_cannot_publish_new_counts(self):
        serve.configure(["candidate", "1", "10.244.0.7"])
        original = self.sampler.snapshot
        with patch.object(serve, "probe", return_value={"status": 503}), \
                patch.object(serve.os, "fsync", side_effect=OSError("full")):
            with self.assertRaises(OSError):
                self.sampler.sample()
        self.assertEqual(original, self.sampler.snapshot)

    def test_metrics_endpoint_keeps_main_snapshot_separate(self):
        serve.SNAPSHOT.write_bytes(b"rollout_requests_total 100\n")
        with serve.HTTPServer(("127.0.0.1", 0), serve.Handler) as server:
            server.sampler = self.sampler
            worker = Thread(target=server.serve_forever, args=(0.02,))
            worker.start()
            conn = HTTPConnection("127.0.0.1", server.server_port, timeout=2)
            try:
                conn.request("GET", "/metrics")
                self.assertEqual(conn.getresponse().read(), serve.SNAPSHOT.read_bytes() + self.sampler.snapshot)
            finally:
                conn.close()
                server.shutdown()
                worker.join()
