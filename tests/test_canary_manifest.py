"""Verify that the Argo strategy, traffic generator and gate contract agree."""
from copy import deepcopy
from pathlib import Path
import unittest

import yaml

from scripts.continuous_load import CLIENTS, RPS


MANIFESTS = Path(__file__).resolve().parents[1] / "manifests"


class CanaryManifestTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        workload = yaml.safe_load_all((MANIFESTS / "workload.yaml").read_text())
        cls.bootstrap = {item["kind"]: item["spec"] for item in workload if "spec" in item}
        objects = list(yaml.safe_load_all((MANIFESTS / "canary.yaml").read_text()))
        cls.templates = {item["metadata"]["name"]: item["spec"]
                         for item in objects if item["kind"] == "AnalysisTemplate"}
        cls.rollout, = [item["spec"] for item in objects if item["kind"] == "Rollout"]
        cls.canary = cls.rollout["strategy"]["canary"]

    def test_same_service_and_workload_with_divided_cpu_request(self):
        self.assertEqual(self.bootstrap["Service"]["selector"], self.rollout["selector"]["matchLabels"])
        pod = deepcopy(self.bootstrap["Deployment"]["template"])
        pod["spec"]["containers"][0]["resources"]["requests"]["cpu"] = "35m"
        self.assertEqual(self.rollout["template"], pod)
        self.assertEqual(self.canary["maxUnavailable"], 0)
        self.assertEqual(self.canary["maxSurge"], 5)

    def test_each_weight_representable_and_gated_before_advancing(self):
        steps = self.canary["steps"]
        self.assertEqual(len(steps), 12)
        for i, (weight, pods) in enumerate([(5, 1), (25, 5), (50, 10), (100, 20)]):
            change, pause, gate = steps[3*i:3*i+3]
            self.assertEqual(change, {"setWeight": weight})
            self.assertEqual(self.rollout["replicas"] * weight, pods * 100)
            self.assertEqual(pause, {"pause": {"duration": "65s"}})
            self.assertEqual(gate["analysis"]["templates"], [{"templateName": "canary-gate"}])
            self.assertEqual(gate["analysis"]["args"], [{"name": "weight", "value": str(weight)}])

    def test_inline_gates_measure_real_clients_and_both_slos(self):
        spec = self.templates["canary-gate"]
        self.assertEqual(spec["args"], [{"name": "weight"}])
        metrics = {m["name"]: m for m in spec["metrics"]}
        self.assertEqual(set(metrics), {"request-rate", "service-success", "latency-sli",
                                        "canary-share", "canary-success"})
        queries = {k: m["provider"]["prometheus"]["query"] for k, m in metrics.items()}
        for name, metric in metrics.items():
            self.assertEqual((metric["count"], metric["interval"]), (3, "10s"))
            self.assertIn("[20s]", queries[name])
        for field in ("up", "rollout_clients", "rollout_window_active", "rollout_snapshot_timestamp_seconds"):
            self.assertIn(field + '{job="rollout"}', queries["request-rate"])
        self.assertIn(f"== {len(CLIENTS)}", queries["request-rate"])
        for limit in (RPS * 0.95, RPS * 1.05):
            self.assertIn(str(int(limit)), metrics["request-rate"]["successCondition"])
        for name in ("canary-success", "service-success"):
            self.assertIn('result="ok"', queries[name])
            self.assertIn(">= 0.999", metrics[name]["successCondition"])
        for name in ("canary-share", "canary-success"):
            self.assertIn('version="v2"', queries[name])
        self.assertIn("{{args.weight}}", metrics["canary-share"]["successCondition"])
        self.assertIn('le="0.01"', queries["latency-sli"])
        self.assertIn(">= 0.99", metrics["latency-sli"]["successCondition"])

    def test_background_can_abort_before_first_ready_candidate(self):
        self.assertEqual(self.canary["analysis"], {"templates": [{"templateName": "release-health"}]})
        self.assertFalse(self.rollout["progressDeadlineAbort"])
        metric, = self.templates["release-health"]["metrics"]
        self.assertNotIn("count", metric)
        self.assertEqual(metric["interval"], "5s")
        query = metric["provider"]["prometheus"]["query"]
        self.assertIn("rollout_release_v3_failures", query)
        self.assertIn("rollout_release_last_timestamp_seconds", query)
        self.assertIn("result[0] < 5", metric["successCondition"])

    def test_every_metric_requires_one_live_series_and_no_failed_sample(self):
        for template in self.templates.values():
            self.assertNotIn("dryRun", template)
            for metric in template["metrics"]:
                self.assertEqual(metric["failureLimit"], 0)
                self.assertTrue(metric["successCondition"].startswith("len(result) == 1 &&"))
                self.assertNotIn("failureCondition", metric)
                provider = metric["provider"]["prometheus"]
                self.assertEqual(provider["address"], "http://prometheus.rollout-lab.svc.cluster.local:9090")
                self.assertIn('job="rollout"', provider["query"])
                self.assertNotIn("rollout-drill", provider["query"])
