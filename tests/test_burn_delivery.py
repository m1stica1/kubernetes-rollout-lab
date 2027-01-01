"""Exercise fail-closed checks independently of a live Prometheus instance."""
from datetime import datetime, timezone
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from scripts import check_slo
from scripts.analyze_soak import budget


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()


class SloComparisonTests(unittest.TestCase):
    def test_exact_counts_and_ratios_must_agree(self):
        goals = dict(availability=budget(10000, 0, 1000), latency=budget(10000, 50, 100))
        api = Mock()
        observations = [10000, 10000, 9950, 1, 1, 0.995, 0.5]
        api.scalar.side_effect = observations
        self.assertEqual(check_slo.service(api, goals), dict(availability=10000, latency=9950))
        for index in (0, 1, 2, 5, 6):
            with self.subTest(index=index), self.assertRaises(ValueError):
                bad = observations.copy()
                bad[index] -= 0.1
                api.scalar.side_effect = bad
                check_slo.service(api, goals)

    def test_missing_and_nonfinite_history_are_rejected(self):
        api = Mock()
        with tempfile.TemporaryDirectory() as name:
            api.prom.return_value = []
            with self.assertRaisesRegex(ValueError, "Unexpected burn"):
                check_slo.windows(api, Path(name), 0)
            api.prom.return_value = [dict(metric=dict(job="rollout", slo="latency", window="10s"),
                                          values=[[t, "NaN"] for t in range(2, 601, 2)])]
            with self.assertRaisesRegex(ValueError, "Insufficient"):
                check_slo.windows(api, Path(name), 0)


class BurnDeliveryTests(unittest.TestCase):
    def setUp(self):
        self.rates = {}
        phases = {"outage": 60000, "errors": 200000, "latency": 340000}
        events, history = [], {}
        for phase, label, speed in check_slo.EXPECTED:
            start = phases[phase]
            name = label.title() + speed + "Burn"
            short, long, limit, severity = check_slo.PAIRS[speed]
            labels = dict(job="rollout-drill", slo=label, alertname=name, severity=severity)
            first, end = start+16000, start+46000
            # Repeated availability incidents share a fingerprint, not a start time.
            for status, timestamp in (("firing", first), ("resolved", end)):
                events.append(dict(labels=labels, receiver="lab-webhook", fingerprint=name,
                                   startsAt=iso(first), endsAt=iso(end), received_ms=timestamp+1000,
                                   status=status))
            points = history.setdefault(name, dict(metric=labels, values=[]))["values"]
            points.extend([t/1000, "1"] for t in range(first, end, 2000))
            for w in (short, long):
                series = self.rates.setdefault(("rollout-drill", label, w), {})
                series.update({t: limit+1 for t in range(first-4000, end, 2000)})
                series[end] = 0 if w == short else limit+1
        self.alerts = dict(start_ms=0, notifications=events, prometheus_firing=list(history.values()),
                           drill=[dict(phase=k, start_ms=v, end_ms=v+40000) for k,v in phases.items()])

    def test_repeated_fingerprint_and_overlapping_alerts(self):
        self.alerts["notifications"].sort(key=lambda e: e["received_ms"])
        rows = check_slo.validate(self.alerts, self.rates)
        self.assertEqual(len(rows), 5)
        self.assertTrue(all(r["firing_ms"] == 17000 and r["recovery_ms"] == 7000 for r in rows))

    def test_one_window_below_threshold_during_hold_fails(self):
        self.rates["rollout-drill", "availability", 60][74000] = 14.4
        with self.assertRaisesRegex(ValueError, "inconsistent window"):
            check_slo.validate(self.alerts, self.rates)

    def test_resolved_requires_a_window_to_clear(self):
        self.rates["rollout-drill", "availability", 10][106000] = 15
        with self.assertRaisesRegex(ValueError, "inconsistent window"):
            check_slo.validate(self.alerts, self.rates)

    def test_missing_recovery_and_mismatched_fingerprint_fail(self):
        events = self.alerts["notifications"]
        events[1]["fingerprint"] = "replaced"
        with self.assertRaisesRegex(ValueError, "recovery mismatch"):
            check_slo.validate(self.alerts, self.rates)
        events.pop()
        with self.assertRaisesRegex(ValueError, "five SLO incidents"):
            check_slo.validate(self.alerts, self.rates)

    def test_burn_on_real_service_fails(self):
        self.alerts["prometheus_firing"][0]["metric"]["job"] = "rollout"
        with self.assertRaisesRegex(ValueError, "Unexpected SLO alert"):
            check_slo.validate(self.alerts, self.rates)
