"""Synthetic Argo fixtures exercise the verifier separately from the live cluster."""
import json
import unittest

from scripts import argo_canary as argo


def analysis(revision, index, weight=None):
    labels = {argo.HASH: revision, "rollout-type": "Background"}
    args = []
    if weight:
        labels.update({"rollout-type": "Step", "step-index": str(index)})
        args.append({"name": "weight", "value": str(weight)})
        metrics = {"request-rate": 5000, "canary-share": weight, "service-success": 1,
                   "canary-success": 1, "latency-sli": .99}
    else:
        metrics = {"v3-failures": 0 if revision == "good" else 7}
    phase = "Failed" if revision == "bad" else "Successful"
    results = [{"name": k, "phase": phase, "measurements": [
        {"phase": phase, "value": json.dumps([v])} for _ in range(3 if weight else 1)
    ]} for k, v in metrics.items()]
    return {"metadata": {"name": f"{revision}-{index}", "labels": labels,
                         "ownerReferences": [{"uid": "demo", "controller": True}]},
            "spec": {"args": args, "metrics": [
                {"name": k, "provider": {"prometheus": {"address": argo.ADDRESS}}} for k in metrics]},
            "status": {"phase": phase, "metricResults": results}}


class AnalysisTests(unittest.TestCase):
    def setUp(self):
        self.items = [analysis("good", i, w) for i, w in zip((2, 5, 8, 11), (5, 25, 50, 100))]
        self.items.extend([analysis("good", None), analysis("bad", None)])
        self.promoted = {"metadata": {"uid": "demo"}, "status": {"stableRS": "good"}}
        self.aborted = {"metadata": {"uid": "demo"},
                        "status": {"stableRS": "good", "currentPodHash": "bad", "abort": True}}

    def audit(self):
        return argo.audit_runs(self.items, self.promoted, self.aborted)

    def test_analysis_is_identified_by_revision_and_step_not_list_order(self):
        self.items.reverse()
        report = self.audit()
        self.assertEqual([x["weight"] for x in report["steps"]], [5, 25, 50, 100])
        self.assertEqual(report["background"]["v3"]["final_failures"], 7)

    def test_wrong_owner_is_rejected(self):
        self.items[0]["metadata"]["ownerReferences"][0]["uid"] = "previous"
        with self.assertRaisesRegex(ValueError, "Unrelated"):
            self.audit()

    def test_empty_stale_and_non_finite_samples_cannot_authorize_promotion(self):
        first = self.items[3]["status"]["metricResults"][1]["measurements"][0]
        for value in ("[]", "[99.99]", "[NaN]", "[100,100]"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                first["value"] = value
                self.audit()

    def test_two_samples_are_insufficient(self):
        self.items[2]["status"]["metricResults"][0]["measurements"].pop()
        with self.assertRaisesRegex(ValueError, "request-rate"):
            self.audit()

    def test_unrelated_abort_is_rejected(self):
        self.items[-1]["status"]["metricResults"][0]["measurements"][0]["value"] = "[4]"
        with self.assertRaisesRegex(ValueError, "v3 health"):
            self.audit()

    def test_abort_must_preserve_the_promoted_revision(self):
        self.aborted["status"]["stableRS"] = "other"
        with self.assertRaisesRegex(ValueError, "stable revision"):
            self.audit()


class SplitTests(unittest.TestCase):
    def test_distinct_pod_uids_and_ips_must_match_ready_endpoints(self):
        pods, endpoints = [], []
        for i in range(20):
            uid, ip = str(i), f"10.0.0.{i+1}"
            image = "demo:v2" if i < 5 else "demo:v1"
            pods.append({"metadata": {"uid": uid}, "spec": {"containers": [{"name": "web", "image": image}]},
                         "status": {"phase": "Running", "podIP": ip,
                                    "conditions": [{"type": "Ready", "status": "True"}],
                                    "containerStatuses": [{"name": "web", "ready": True,
                                                           "state": {"running": {}}}]}})
            endpoints.append({"targetRef": {"uid": uid}, "addresses": [ip], "conditions": {"ready": True}})
        slices = {"items": [{"metadata": {"labels": {"kubernetes.io/service-name": "demo"}},
                             "endpoints": endpoints}]}
        self.assertEqual(argo.split_counts({"items": pods}, slices, "demo"), 5)
        endpoints[-1]["targetRef"]["uid"] = "0"
        with self.assertRaisesRegex(ValueError, "endpoint"):
            argo.split_counts({"items": pods}, slices, "demo")
