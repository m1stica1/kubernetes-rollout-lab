"""Fixtures validate proof logic; they are not observations of a real cluster."""
from pathlib import Path
import threading
import unittest

from app import make_server

from scripts.check_candidate import validate, validate_promotion
from scripts.probe_candidate import probe, validate_response


class CandidateEvidenceTests(unittest.TestCase):
    def fixture(self):
        def pod(uid, ip, version, ready):
            return {
                "metadata": {"uid": uid},
                "spec": {"containers": [{"name": "web", "image": f"demo:{version}"}]},
                "status": {
                    "phase": "Running", "podIP": ip,
                    "conditions": [{"type": "Ready", "status": "True" if ready else "False"}],
                    "containerStatuses": [{"name": "web", "ready": ready, "state": {"running": {}}}],
                },
            }

        def endpoint(uid, ip, ready):
            return {"targetRef": {"uid": uid}, "addresses": [ip], "conditions": {"ready": ready}}

        pods = {"items": [pod("old1", "10.0.0.1", "v2", True),
                           pod("old2", "10.0.0.2", "v2", True),
                           pod("candidate", "10.0.0.3", "v3", False)]}
        slices = {"items": [{"metadata": {"labels": {"kubernetes.io/service-name": "demo"}},
                              "endpoints": [endpoint("old1", "10.0.0.1", True),
                                            endpoint("old2", "10.0.0.2", True),
                                            endpoint("candidate", "10.0.0.3", False)]}]}
        return pods, slices

    def check(self, pods, slices):
        return validate(pods, slices, "demo:v3", "demo:v2", 2)

    def test_running_unready_candidate_and_distinct_ready_old_endpoints(self):
        self.assertEqual(self.check(*self.fixture()), "10.0.0.3")

    def test_promotion_requires_retirement_and_two_ready_v2_endpoints(self):
        pods, slices = self.fixture()
        old = pods["items"][-1]
        old["metadata"]["deletionTimestamp"] = "2026-01-01T00:00:00Z"
        with self.assertRaisesRegex(ValueError, "not drained"):
            validate_promotion(pods, slices, "demo:v2", 2)
        pods["items"].pop()
        validate_promotion(pods, slices, "demo:v2", 2)
        slices["items"][0]["endpoints"][0]["conditions"]["ready"] = False
        with self.assertRaisesRegex(ValueError, "insufficient distinct"):
            validate_promotion(pods, slices, "demo:v2", 2)

    def test_candidate_can_be_absent_from_slices(self):
        pods, slices = self.fixture()
        slices["items"][0]["endpoints"].pop()
        self.assertEqual(self.check(pods, slices), "10.0.0.3")

    def test_rejects_never_started_candidate(self):
        pods, slices = self.fixture()
        pods["items"][2]["status"]["containerStatuses"][0]["state"] = {"waiting": {"reason": "ErrImageNeverPull"}}
        with self.assertRaises(ValueError):
            self.check(pods, slices)

    def test_rejects_ready_candidate(self):
        pods, slices = self.fixture()
        pods["items"][2]["status"]["conditions"][0]["status"] = "True"
        with self.assertRaises(ValueError):
            self.check(pods, slices)

    def test_rejects_ready_candidate_endpoint(self):
        pods, slices = self.fixture()
        slices["items"][0]["endpoints"][2]["conditions"]["ready"] = True
        with self.assertRaises(ValueError):
            self.check(pods, slices)

    def test_rejects_unknown_candidate_endpoint_readiness(self):
        pods, slices = self.fixture()
        slices["items"][0]["endpoints"][2]["conditions"] = {}
        with self.assertRaises(ValueError):
            self.check(pods, slices)

    def test_rejects_candidate_ip_with_wrong_target_ref(self):
        pods, slices = self.fixture()
        endpoint = slices["items"][0]["endpoints"][2]
        endpoint["conditions"]["ready"] = True
        endpoint["targetRef"]["uid"] = "old1"
        with self.assertRaises(ValueError):
            self.check(pods, slices)

    def test_rejects_missing_ready_v2_endpoint(self):
        pods, slices = self.fixture()
        slices["items"][0]["endpoints"].pop(0)
        with self.assertRaises(ValueError):
            self.check(pods, slices)

    def test_rejects_duplicate_endpoint_instead_of_distinct_pods(self):
        pods, slices = self.fixture()
        endpoints = slices["items"][0]["endpoints"]
        endpoints[1] = endpoints[0]
        with self.assertRaises(ValueError):
            self.check(pods, slices)

    def test_rejects_mismatched_ready_v2_target_ip(self):
        pods, slices = self.fixture()
        slices["items"][0]["endpoints"][0]["addresses"] = ["10.0.0.99"]
        with self.assertRaises(ValueError):
            self.check(pods, slices)

    def test_rejects_other_service_slice(self):
        pods, slices = self.fixture()
        slices["items"][0]["metadata"]["labels"]["kubernetes.io/service-name"] = "other"
        with self.assertRaises(ValueError):
            self.check(pods, slices)


class CandidateHttpEvidenceTests(unittest.TestCase):
    def test_accepts_exact_503_body(self):
        validate_response(503, {"version": "v3", "status": "unhealthy"})

    def test_rejects_unexpected_status(self):
        with self.assertRaises(ValueError):
            validate_response(200, {"version": "v3", "status": "unhealthy"})

    def test_rejects_wrong_release(self):
        with self.assertRaises(ValueError):
            validate_response(503, {"version": "v2", "status": "unhealthy"})

    def test_rejects_generic_503(self):
        with self.assertRaises(ValueError):
            validate_response(503, {"status": "unavailable"})

    def test_direct_http_probe_against_real_unhealthy_app(self):
        manifest = Path(__file__).resolve().parents[1] / "releases" / "v3.json"
        with make_server("127.0.0.1", 0, manifest) as server:
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                probe("127.0.0.1", server.server_port)
            finally:
                server.shutdown()
                worker.join(timeout=3)

    def test_direct_http_probe_rejects_real_healthy_app(self):
        manifest = Path(__file__).resolve().parents[1] / "releases" / "v2.json"
        with make_server("127.0.0.1", 0, manifest) as server:
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                with self.assertRaises(ValueError):
                    probe("127.0.0.1", server.server_port)
            finally:
                server.shutdown()
                worker.join(timeout=3)
