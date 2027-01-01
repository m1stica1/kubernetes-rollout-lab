from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from scripts import check_rollback as checks


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()


class RollbackEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.actions, self.probes, self.events, self.history = [], [], [], []
        self.burn = [dict(metric=dict(job="rollout", window=w),
                          values=[[t, "0"] for t in range(2, 601, 2)]) for w in ("10s", "60s")]
        for cycle in range(1, 6):
            arm = 60000 + (cycle-1)*120000
            start, end = arm+8000, arm+12000
            labels = dict(alertname=checks.ALERT, cycle=str(cycle), job="rollout",
                          scope="candidate", severity="critical")
            self.history.append(dict(metric=dict(labels, alertstate="firing"),
                                     values=[[start/1000, "1"], [start/1000+2, "1"]]))
            for series in self.burn:
                for t in range(arm+4000, arm+20000, 2000):
                    series["values"][t//2000-1][1] = "25"
            self.probes.extend(dict(cycle=cycle, status=503, version="v3", ok=False, v3_failure=True,
                                    time_ms=arm+n*200) for n in range(1, 11))
            self.probes.append(dict(cycle=0, status=200, version="v2", ok=True,
                                    v3_failure=False, time_ms=arm+17000))
            for status, at in (("firing", start), ("resolved", end)):
                self.events.append(dict(status=status, labels=labels, receiver="lab-webhook",
                                        fingerprint=str(cycle), startsAt=iso(start), endsAt=iso(end),
                                        received_ms=at+1000))
            self.actions.append(dict(cycle=cycle, uid="demo", revision=str(4*cycle-2), generation=4*cycle-1,
                                     restored_generation=4*cycle, trigger=checks.ALERT, fingerprint=str(cycle),
                                     armed_ms=arm, received_ms=start+1000, patch_ms=arm+9500,
                                     restored_ms=arm+16500, burn_10s=25, burn_60s=25))

    def validate(self):
        return checks.validate(0, self.actions, self.probes, self.events, self.burn, self.history)

    def test_records_five_matched_incidents_and_ignores_drill(self):
        self.events.insert(0, dict(labels=dict(alertname="AvailabilityFastBurn", job="rollout-drill")))
        with tempfile.TemporaryDirectory() as root:
            folder = Path(root)
            (folder / "start-ms.txt").write_text("0")
            for key, rows in (("notifications", self.events), ("probes", self.probes),
                              ("rollbacks", self.actions)):
                (folder / f"{key}.jsonl").write_text("".join(json.dumps(r)+"\n" for r in rows))
            api = Mock()
            api.prom.side_effect = [self.burn, self.history]
            with patch.dict(checks.os.environ, {"GITHUB_STEP_SUMMARY": ""}), patch("builtins.print"):
                checks.verify(api, folder)
            report = json.loads((folder / "rollback.json").read_text())
            self.assertEqual(report["status"], "passed")
            self.assertEqual(len(report["notifications"]), 10)
            self.assertEqual(len(report["cycles"]), 5)
            self.assertTrue(all(c["webhook_to_patch_ms"] == 500 and c["patch_to_restored_ms"] == 7000
                                and c["v3_503_before_patch"] == 10 for c in report["cycles"]))

    def test_rollback_cannot_precede_webhook(self):
        self.actions[1]["patch_ms"] = self.actions[1]["received_ms"] - 1
        with self.assertRaisesRegex(ValueError, "rollback order"):
            self.validate()

    def test_rejects_replayed_or_mismatched_notifications(self):
        self.events[1]["fingerprint"] = "previous"
        with self.assertRaisesRegex(ValueError, "identity mismatch"):
            self.validate()
        self.events.append(self.events[-1])
        with self.assertRaisesRegex(ValueError, "five candidate"):
            self.validate()

    def test_one_window_below_limit_during_hold(self):
        self.burn[1]["values"][31][1] = "14.4"  # 64 s, four seconds before firing
        with self.assertRaisesRegex(ValueError, "both windows"):
            self.validate()

    def test_cannot_infer_firing_from_webhook_alone(self):
        self.history[2]["values"].pop()
        with self.assertRaisesRegex(ValueError, "firing history"):
            self.validate()

    def test_wrong_payload_is_not_candidate_failure(self):
        for row in self.probes[:6]:
            row["v3_failure"] = False
        with self.assertRaisesRegex(ValueError, "genuine v3"):
            self.validate()

    def test_rejects_replacement_deployment_or_extra_generation(self):
        self.actions[-1]["uid"] = "new"
        with self.assertRaisesRegex(ValueError, "Deployment identity"):
            self.validate()
        self.actions[-1]["uid"] = "demo"
        self.actions[-1]["restored_generation"] += 1
        with self.assertRaisesRegex(ValueError, "generation"):
            self.validate()

    def test_requires_post_rollback_v2_and_cleared_short_window(self):
        self.probes.pop()
        with self.assertRaisesRegex(ValueError, "healthy v2"):
            self.validate()
        for row in self.burn[0]["values"]:
            if row[0] > 540:
                row[1] = "30"
        with self.assertRaisesRegex(ValueError, "short burn"):
            self.validate()
