"""Contract tests for the soak alert chain and archived evidence."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

import yaml

from scripts import check_alerts

ROOT = Path(__file__).resolve().parents[1] / "monitoring"


class AlertConfigTests(unittest.TestCase):
    def test_isolated_targets_and_local_receiver(self):
        items = [obj for source in ROOT.glob("*.yaml")
                 for obj in yaml.safe_load_all(source.read_text(encoding="utf-8"))]
        configs = {k: yaml.safe_load(v) for obj in items if obj["kind"] == "ConfigMap"
                   for k, v in obj["data"].items()}
        prom = configs["prometheus.yml"]
        self.assertEqual(prom["rule_files"], ["/etc/prometheus/alerts.yml", "/etc/prometheus/slo.yml",
                                              "/etc/prometheus/candidate.yml"])
        self.assertEqual(prom["alerting"]["alertmanagers"],
                         [{"static_configs": [{"targets": ["alertmanager:9093"]}]}])
        self.assertEqual({j["job_name"]: j["static_configs"][0]["targets"]
                          for j in prom["scrape_configs"]},
                         {"rollout": ["exporter:9100"], "rollout-drill": ["alert-drill:9101"]})
        rules = configs["alerts.yml"]["groups"][0]["rules"]
        self.assertEqual({r["alert"]: r["labels"]["severity"] for r in rules if "alert" in r},
                         {name: severity for _, _, name, severity in check_alerts.PLAN})
        am = configs["alertmanager.yml"]
        self.assertEqual(am["route"]["receiver"], "lab-webhook")
        self.assertEqual(am["route"]["group_by"], ["alertname", "job"])
        self.assertEqual(am["receivers"], [{"name": "lab-webhook", "webhook_configs": [
            {"url": "http://alert-receiver:9094/alerts", "send_resolved": True}]}])
        pods = {r["metadata"]["name"]: r["spec"]["template"]["spec"]
                for r in items if r["kind"] == "Deployment"}
        for r in items:
            if r["kind"] == "Service":
                self.assertEqual(r["spec"]["type"], "ClusterIP")
                self.assertEqual(r["spec"]["selector"]["app"], r["metadata"]["name"])
        for name in ("alertmanager", "alert-drill", "alert-receiver"):
            self.assertFalse(pods[name]["automountServiceAccountToken"])
            self.assertTrue(pods[name]["securityContext"]["runAsNonRoot"])
            c = pods[name]["containers"][0]
            self.assertTrue(c["securityContext"]["readOnlyRootFilesystem"])
            if name == "alertmanager":
                self.assertRegex(c["image"], r"^prom/alertmanager:v[\d.]+@sha256:[0-9a-f]{64}$")
                self.assertIn("--cluster.listen-address=", c["args"])

    def test_drill_does_not_pollute_dashboard_counts(self):
        service = json.loads((ROOT / "dashboards/service.json").read_bytes())
        for panel in service["panels"]:
            for query in panel["targets"]:
                self.assertIn('job="rollout"', query["expr"])
                self.assertNotIn("rollout-drill", query["expr"])


class AlertEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.phases, self.events, self.series = [], [], []
        codes = [{"503": 400}, {"200": 360, "500": 40}, {"200": 400}]
        for i, (phase, offset, name, severity) in enumerate(check_alerts.PLAN):
            start = offset * 1000
            self.phases.append(dict(phase=phase, start_ms=start, end_ms=start + 40000,
                                    counts=codes[i], p95_ms=81 if i == 2 else 1))
            labels = dict(job="rollout-drill", alertname=name, severity=severity)
            for status, after in (("firing", 16000), ("resolved", 50000)):
                self.events.append(dict(labels=dict(labels), status=status, received_ms=start + after,
                                        receiver="lab-webhook", annotations={"summary": name},
                                        fingerprint=str(i), startsAt="2027-01-01T10:00:00Z"))
            self.series.append(dict(metric=dict(labels, alertstate="firing"),
                                    values=[[offset + t, "1"] for t in range(14, 42, 2)]))

    def test_success_and_recovery_delay_use_different_origins(self):
        rows = check_alerts.validate(0, self.phases, self.events, self.series)
        self.assertEqual([r["firing_ms"] for r in rows], [16000] * 3)
        self.assertEqual([r["recovery_ms"] for r in rows], [10000] * 3)

    def test_rejects_missed_and_misrouted_notifications(self):
        with self.assertRaisesRegex(ValueError, "six delivered"):
            check_alerts.validate(0, self.phases, self.events[:-1], self.series)
        self.events[0]["labels"]["job"] = "rollout"
        with self.assertRaisesRegex(ValueError, "wrong receiver"):
            check_alerts.validate(0, self.phases, self.events, self.series)

    def test_rejects_unpaired_or_mistimed_recovery(self):
        self.events[1]["fingerprint"] = "other"
        with self.assertRaisesRegex(ValueError, "mismatched recovery"):
            check_alerts.validate(0, self.phases, self.events, self.series)
        self.events[1].update(fingerprint="0", received_ms=90000)
        with self.assertRaisesRegex(ValueError, "mistimed"):
            check_alerts.validate(0, self.phases, self.events, self.series)

    def test_rejects_unproven_fault_and_false_alarm(self):
        self.phases[2]["p95_ms"] = 5
        with self.assertRaisesRegex(ValueError, "slow HTTP"):
            check_alerts.validate(0, self.phases, self.events, self.series)
        self.series[1]["metric"]["job"] = "rollout"
        with self.assertRaisesRegex(ValueError, "measured Service"):
            check_alerts.validate(0, self.phases, self.events, self.series)

    def test_rule_coverage_for_both_jobs_is_mandatory(self):
        with tempfile.TemporaryDirectory() as root:
            folder = Path(root)
            (folder / "start-ms.txt").write_text("0")
            for name, rows in (("notifications", self.events), ("drill", self.phases)):
                (folder / f"{name}.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
            api = Mock()
            api.prom.side_effect = [self.series, [{"values": [[2*i, "1"] for i in range(300)]}], []]
            with self.assertRaisesRegex(ValueError, "Missing rule evaluations"):
                check_alerts.verify(api, folder)
            self.assertNotIn("status", json.loads((folder / "alerts.json").read_text()))
