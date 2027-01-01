"""Controller policy tests. No real Kubernetes context is used."""
from copy import deepcopy
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from scripts import burn_rollback as guard

TAG = "rollout-lab-01234567"


def deployment(version, generation):
    return dict(metadata=dict(uid="demo-uid", name="demo", namespace="rollout-lab",
                              annotations={"deployment.kubernetes.io/revision": str(generation)},
                              generation=generation),
                spec=dict(replicas=2, template=dict(spec=dict(containers=[
                    dict(name="web", image=f"{TAG}:{version}")]))),
                status=dict(observedGeneration=generation, updatedReplicas=2, availableReplicas=2))


class RollbackGuardTests(unittest.TestCase):
    def setUp(self):
        self.stable, self.current = deployment("v2", 2), deployment("v3", 3)
        self.enterContext(patch.object(guard, "now_ms", return_value=20000))
        self.state = guard.arm(self.stable, self.current, TAG, 1)
        self.state["armed_ms"] = 10000
        self.event = dict(status="firing", receiver="lab-webhook", labels=guard.expected_labels(1),
                          startsAt=datetime.fromtimestamp(17, timezone.utc).isoformat(),
                          received_ms=18000, fingerprint="incident-one")

    def test_only_the_current_candidate_can_authorize(self):
        self.assertEqual(guard.firing([self.event], self.state, 20000), self.event)
        for key, value in (("job", "rollout-drill"), ("cycle", "2"), ("severity", "warning"),
                           ("scope", "service"), ("alertname", "AvailabilityFastBurn")):
            event = dict(self.event, labels={**self.event["labels"], key: value})
            self.assertIsNone(guard.firing([event], self.state, 20000))

    def test_stale_future_or_resolved_incident(self):
        for now in (17500, 28000):
            self.assertIsNone(guard.firing([self.event], self.state, now))
        self.assertIsNone(guard.firing([self.event, dict(self.event, status="resolved")], self.state, 20000))
        self.assertIsNone(guard.firing([self.event], dict(self.state, armed_ms=17500), 20000))

    def test_duplicate_delivery_and_conflicting_incidents(self):
        self.assertEqual(guard.firing([self.event] * 2, self.state, 20000), self.event)
        with self.assertRaisesRegex(ValueError, "Ambiguous"):
            guard.firing([self.event, dict(self.event, fingerprint="other")], self.state, 20000)

    def test_both_windows_and_fresh_genuine_failures_are_required(self):
        api = Mock()
        observations = [1, 0.1, 1, 0.2, 1, 25, 30, 7]
        api.scalar.side_effect = observations
        self.assertEqual(guard.confirm(api, 1)["burn_60s"], 30)
        for index, value in enumerate((0, 5, 0, 5, 0, 14.4, 14.4, 4)):
            with self.subTest(index=index), self.assertRaises(ValueError):
                bad = observations.copy()
                bad[index] = value
                api.scalar.side_effect = bad
                guard.confirm(api, 1)

    def test_never_targets_an_unrelated_change(self):
        for key, value in (("generation", 5), ("uid", "replacement"), ("namespace", "default"),
                           ("name", "other"), ("deletionTimestamp", "pending")):
            doc = deepcopy(self.current)
            doc["metadata"][key] = value
            with self.assertRaises(ValueError):
                guard.arm(self.stable, doc, TAG, 1)
        self.current["spec"]["template"]["spec"]["hostNetwork"] = True
        with self.assertRaisesRegex(ValueError, "beyond the web image"):
            guard.arm(self.stable, self.current, TAG, 1)

    def test_atomic_patch_checks_identity_and_image(self):
        ops = guard.patch_for(self.state, TAG)
        self.assertEqual([x["op"] for x in ops], ["test"] * 4 + ["replace"])
        self.assertEqual([x["value"] for x in ops], ["demo-uid", 3, "web", TAG+":v3", TAG+":v2"])
        with self.assertRaises(ValueError):
            guard.patch_for(dict(self.state, target="other:v2"), TAG)

    def test_no_webhook_no_patch_even_at_timeout(self):
        with tempfile.TemporaryDirectory() as work, patch.object(guard.subprocess, "check_output") as run:
            (Path(work) / "guard-1.json").write_text(json.dumps(self.state))
            run.return_value = ""
            with patch.object(guard.time, "monotonic", side_effect=[0, 1, 31]), patch.object(guard.time, "sleep"):
                with self.assertRaises(TimeoutError):
                    guard.main("wait", TAG, "test-config", work, work, 1, 3000)
            self.assertEqual(run.call_count, 1)
            self.assertNotIn("patch", run.call_args.args[0])

    def test_generation_change_after_webhook_prevents_write(self):
        with tempfile.TemporaryDirectory() as work, patch.object(guard.subprocess, "check_output") as run:
            state = dict(self.state, fingerprint=self.event["fingerprint"], starts_at=self.event["startsAt"])
            (Path(work) / "guard-1.json").write_text(json.dumps(state))
            run.side_effect = [json.dumps(self.event), json.dumps(deployment("v3", 4))]
            with self.assertRaisesRegex(ValueError, "Deployment changed"):
                guard.main("apply", TAG, "test-config", work, work, 1, 3000)
            self.assertTrue(all("patch" not in call.args[0] for call in run.call_args_list))
