"""Fixture checks for the live Istio route and reconciliation verifier."""
from copy import deepcopy
from pathlib import Path
import unittest

import yaml

from scripts import istio_rollout as mesh


DIR = Path(__file__).resolve().parents[1] / "manifests"


class RouteTests(unittest.TestCase):
    def setUp(self):
        self.items = list(yaml.safe_load_all((DIR / "istio.yaml").read_text()))
        self.vs, = [d for d in self.items if d["kind"] == "VirtualService"]
        self.analysis, self.rollout = yaml.safe_load_all((DIR / "mesh-rollout.yaml").read_text())

    def test_strict_covers_both_revisions(self):
        policy, = [d["spec"] for d in self.items if d["kind"] == "PeerAuthentication"]
        template = self.rollout["spec"]["template"]
        self.assertEqual(policy["selector"]["matchLabels"], {"app": template["metadata"]["labels"]["app"]})
        self.assertEqual(policy["mtls"]["mode"], "STRICT")
        self.assertEqual(template["spec"]["serviceAccountName"], "demo-web")
        rules = {d["spec"]["host"]: d["spec"]["trafficPolicy"]["tls"]["mode"]
                 for d in self.items if d["kind"] == "DestinationRule"}
        self.assertEqual(rules, {h + ".rollout-lab.svc.cluster.local": "ISTIO_MUTUAL"
                                 for h in mesh.weights(self.vs)})

    def test_route_and_controller_agree(self):
        spec = self.rollout["spec"]
        config = spec["strategy"]["canary"]
        self.assertEqual(config["trafficRouting"]["istio"]["virtualService"],
                         {"name": self.vs["metadata"]["name"], "routes": ["primary"]})
        self.assertEqual(mesh.weights(self.vs), {config["stableService"]: 100, config["canaryService"]: 0})
        self.assertEqual(spec["replicas"], 2)
        scale, *steps = config["steps"]
        self.assertEqual(scale, {"setCanaryScale": {"replicas": 2}})
        self.assertEqual([step["setWeight"] for step in steps[::3]], [5, 25, 50, 100])
        self.assertEqual([s["analysis"]["args"][0]["value"] for s in steps[2::3]], ["5","25","50","100"])
        self.assertIn("result[0] < 175", self.analysis["spec"]["metrics"][0]["successCondition"])

    def test_live_weights_require_the_exact_backends_and_no_retry(self):
        route = self.vs["spec"]["http"][0]
        route["route"][0]["weight"] = 75
        with self.assertRaises(ValueError):
            mesh.weights(self.vs)
        route["route"][1]["weight"] = 25
        self.assertEqual(mesh.weights(self.vs)["demo-canary"], 25)
        route["retries"]["attempts"] = 1
        with self.assertRaises(ValueError):
            mesh.weights(self.vs)
        route["retries"]["attempts"] = 0
        route["route"][1]["destination"]["host"] = "elsewhere"
        with self.assertRaises(ValueError):
            mesh.weights(self.vs)


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.stable = {"metadata": {"uid": "demo"}, "status": {"stableRS": "good"},
                       "spec": {"template": {"metadata": {"labels": {"version": "v2"}},
                                             "spec": {"containers": [{"name": "web", "image": "lab:v2"}]}}}}
        self.failed = deepcopy(self.stable)
        self.failed["metadata"]["generation"] = 3
        self.failed["spec"]["template"]["metadata"]["labels"]["version"] = "v3"
        self.failed["spec"]["template"]["spec"]["containers"][0]["image"] = "lab:v3"
        self.failed["status"].update(abort=True, phase="Degraded", currentPodHash="bad", conditions=[
            {"type": "Progressing", "status": "False", "reason": "RolloutAborted"}])

    def test_exclusive_write_to_template_after_guard_checks(self):
        *guards, write = mesh.rollback_patch(self.failed, self.stable, "lab")
        self.assertEqual(write, {"op": "replace", "path": "/spec/template",
                                 "value": self.stable["spec"]["template"]})
        self.assertTrue(all(g["op"] == "test" for g in guards))
        self.assertEqual({g["path"] for g in guards},
                         {"/metadata/uid", "/metadata/generation", "/status/abort", "/status/stableRS",
                          "/status/currentPodHash", "/spec/template"})

    def test_changed_rollout_and_spurious_abort_cannot_reconcile(self):
        for field, key, value in (("metadata", "uid", "other"), ("status", "stableRS", "other"),
                                  ("status", "abort", False), ("status", "conditions", [])):
            doc = deepcopy(self.failed)
            doc[field][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                mesh.rollback_patch(doc, self.stable, "lab")
