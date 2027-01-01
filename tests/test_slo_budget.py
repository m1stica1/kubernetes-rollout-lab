from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import analyze_soak as soak


class BudgetTests(unittest.TestCase):
    def test_exact_limits_and_signed_overspend(self):
        for per_miss, target in ((1000, 0.999), (100, 0.99)):
            with self.subTest(target=target):
                result = soak.budget(3_000_000, 3_000_000 // per_miss, per_miss)
                self.assertEqual(result["target"], target)
                self.assertEqual(result["sli"], target)
                self.assertTrue(result["met"])
                self.assertEqual(result["remaining_bad"], 0)
                self.assertEqual(result["remaining_ratio"], 0)
                self.assertEqual(result["burn_rate"], 1)
                over = soak.budget(3_000_000, result["bad"] + 1, per_miss)
                self.assertFalse(over["met"])
                self.assertEqual(over["remaining_bad"], -1)
                self.assertLess(over["remaining_ratio"], 0)

    def test_integer_allowance_does_not_round_the_burn_rate(self):
        result = soak.budget(1999, 1, 1000)
        self.assertEqual(result["allowed_bad"], 1)
        self.assertEqual(result["remaining_bad"], 0)
        self.assertEqual(result["burn_rate"], 1000 / 1999)
        self.assertAlmostEqual(result["remaining_ratio"], 999 / 1999)
        self.assertEqual(result["good"], 1998)
        self.assertTrue(result["met"])
        self.assertFalse(soak.budget(999, 1, 1000)["met"])

    def test_absence_of_requests_is_not_success(self):
        for row in soak.Stats().slo().values():
            self.assertFalse(row["met"])
            self.assertEqual(row["requests"], 0)
            for key in ("sli", "burn_rate", "remaining_ratio"):
                self.assertIsNone(row[key])

    def test_timing_is_inclusive_and_independent_of_validity(self):
        stats = soak.Stats()
        for version, elapsed in (("v1", 10_000), ("v2", 10_001), ("v2", 0)):
            row = dict(version=version, elapsed_us=elapsed, http=200, outcome="ok")
            stats.add(row, soak.valid(row, "1-rollback"))
        slo = stats.slo()
        self.assertEqual(slo["availability"]["good"], 2)
        self.assertEqual(slo["latency"]["good"], 2)
        self.assertEqual(slo["latency"]["sli"], 2 / 3)
        self.assertEqual(slo["latency"]["bad"], 1)

    def test_slow_window_fails_even_without_response_errors(self):
        # Replay a ten-minute clock at 10 RPS. The first and last starts
        # fall outside the shared window and must not affect either SLI.
        times = [0]
        for phase in soak.EXPECTED:
            seconds = {"startup": 20, "v1": 10, "reset": 10, "promote": 10, "drain": 5,
                       "v2": 5, "rejected": 50, "rollback": 10, "restored": 20}
            times.append(times[-1] + seconds[phase.split("-")[-1]] * soak.SECOND)
        times[-1] += 200_000

        def replay(path, client, markers, start, end, clients, failures):
            clients[client] = {"measured": 6000}
            for i, phase in enumerate(soak.EXPECTED):
                for t in range(markers[i], markers[i+1], 100_000):
                    elapsed = 10_001 if start <= t < end else 1
                    yield t, client, dict(version=soak.EXPECTED[phase][-1], http=200,
                                          outcome="ok", elapsed_us=elapsed)

        with tempfile.TemporaryDirectory() as tmp, patch.multiple(
                soak, RPS=10, CLIENTS=("a",), client_rows=replay), patch.object(
                soak, "markers", return_value=times):
            folder = Path(tmp)
            (folder / "window-us.txt").write_text("100000")
            report = soak.analyze(folder)
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["outside_window"], 2)
        self.assertEqual(report["failures"], ["latency SLO not met"])
        self.assertEqual(report["slo"]["latency"]["bad"], 6000)
        self.assertEqual(report["slo"]["availability"]["sli"], 1)
