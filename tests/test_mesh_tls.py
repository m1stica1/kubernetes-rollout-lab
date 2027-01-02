"""Fixtures for the mesh traffic observer. Live proof comes from the kind run."""
import unittest
from unittest.mock import patch

from scripts import mesh_tls as tls


def series(count, source="demo-load", code=200, version="v1", policy="mutual_tls"):
    return ('istio_requests_total{reporter="destination",'
            f'source_principal="{tls.PRINCIPAL}{source}",destination_principal="{tls.WEB}",'
            f'destination_version="{version}",response_code="{code}",'
            f'connection_security_policy="{policy}"}} {count}')


def snapshot(t, rows):
    pods = [dict(uid=uid, ip=f"10.244.0.{uid}", version=v, plaintext="reset",
                 destination_metrics=tls.counters([series(n, version=v)], v))
            for uid, v, n in rows]
    return dict(time_ms=t, control_uid="control", pods=pods)


class MeshProofTests(unittest.TestCase):
    def test_destination_client_successes_and_control_counts(self):
        before = snapshot(1, [(1, "v1", 50), (2, "v2", 30)])
        after = snapshot(2, [(2, "v2", 35), (1, "v1", 145)])
        after["pods"][0]["destination_metrics"] += tls.counters(
            [series(500, "demo-probe", 503, "v2"), series(500, "demo-probe", 200, "v2")], "v2")
        self.assertEqual(tls.compare(before, after, {"v1", "v2"}),
                         dict(by_version={"v1": 95, "v2": 5}, requests=100, plaintext_rejections=4))

    def test_stale_samples_missing_pods_and_counter_reset(self):
        before = snapshot(1, [(1, "v2", 90)])
        for after in (snapshot(1, [(1, "v2", 95)]), snapshot(2, []), snapshot(2, [(2, "v2", 98)]),
                      snapshot(2, [(1, "v2", 90)]), snapshot(2, [(1, "v2", 4)])):
            with self.subTest(after=after), self.assertRaises(ValueError):
                tls.compare(before, after, {"v2"})

    def test_rejects_plaintext_wrong_principal_or_version(self):
        for line in (series(1, policy="unknown"), series(1, source="other"), series(1, version="v2"),
                     series(1).replace("demo-web", "other"), series("NaN")):
            with self.subTest(line=line), self.assertRaises(ValueError):
                tls.counters([line], "v1")
        self.assertEqual(tls.counters([series(500).replace('reporter="destination"', 'reporter="source"')],
                                      "v1"), [])

    def test_zero_counter_and_probe_only_are_not_proof(self):
        before = snapshot(1, [(1, "v2", 0)])
        after = snapshot(2, [(1, "v2", 0)])
        after["pods"][0]["destination_metrics"] = tls.counters([series(900, "demo-probe", 200, "v2")], "v2")
        with self.assertRaisesRegex(ValueError, "No new mTLS"):
            tls.compare(before, after, {"v2"})

    @patch("scripts.mesh_tls.socket.create_connection")
    def test_plaintext_requires_established_connection_then_eof_or_reset(self, connect):
        recv = connect.return_value.__enter__.return_value.recv
        recv.return_value = b""
        self.assertEqual(tls.plaintext("10.244.0.1"), "eof")
        recv.return_value = b"H"
        with self.assertRaisesRegex(ValueError, "received"):
            tls.plaintext("10.244.0.1")
        recv.side_effect = ConnectionResetError
        self.assertEqual(tls.plaintext("10.244.0.1"), "reset")
        recv.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            tls.plaintext("10.244.0.1")
        connect.side_effect = ConnectionRefusedError
        with self.assertRaises(ConnectionRefusedError):
            tls.plaintext("10.244.0.1")

    def test_target_must_be_ready_injected_web_pod_in_the_lab(self):
        image = "rollout-lab-12123434"
        pod = {"metadata": {"name": "demo-1", "uid": "a", "namespace": "rollout-lab",
                            "labels": {"app": "rollout-demo", "version": "v2"}},
               "spec": {"containers": [{"name": "web", "image": image + ":v2"}],
                        "initContainers": [{"name": "istio-proxy", "image": "proxy"}],
                        "serviceAccountName": "demo-web"},
               "status": {"podIP": "10.244.0.6", "conditions": [{"type": "Ready", "status": "True"}],
                          "containerStatuses": [{"name": "web", "ready": True, "state": {"running": {}}}],
                          "initContainerStatuses": [{"name": "istio-proxy", "ready": True,
                                                     "state": {"running": {}}}]}}
        self.assertEqual(tls.targets([pod], image, {"v2"})[0]["uid"], "a")
        with self.assertRaisesRegex(ValueError, "Missing active version"):
            tls.targets([pod], image, {"v1", "v2"})
        pod["status"]["initContainerStatuses"][0]["ready"] = False
        with self.assertRaisesRegex(ValueError, "Unverified"):
            tls.targets([pod], image, {"v2"})
