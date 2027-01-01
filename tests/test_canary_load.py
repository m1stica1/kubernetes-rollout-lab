import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import analyze_canary as canary
from scripts import analyze_soak as soak


class CanaryReplayTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        load = patch.multiple(soak, CLIENTS=("a",), CLIENT_RPS=10, RPS=10)
        load.start()
        self.addCleanup(load.stop)
        self.origin = 10 * soak.SECOND
        self.stages = [
            dict(weight=w, start_us=self.origin + t * soak.SECOND,
                 end_us=self.origin + (t + 30) * soak.SECOND)
            for w, t in zip((5, 25, 50, 100), (30, 60, 90, 120))
        ]

    def replay(self, overrides=None):
        # A ten-minute timeline with adjacent half-open stages and a short v3 abort.
        overrides = overrides or {}
        (self.folder / "window-us.txt").write_text(str(self.origin))
        (self.folder / "stages.json").write_text(json.dumps(self.stages))
        with (self.folder / "a.jsonl").open("w") as stream:
            def emit(**fields):
                print(json.dumps(fields), file=stream)

            boundaries = {0: "startup", 300: "1-promote", 1500: "1-v2",
                          2200: "1-rejected", 2300: "1-restored"}
            for seq in range(6000):
                us = seq * 100_000
                if seq in boundaries:
                    name = boundaries[seq]
                    marker = dict(client="a", target_rps=10, origin_us=self.origin) if not seq else {}
                    emit(event="phase", phase=name, us=us, **marker)
                percentage = (0, 5, 25, 50, 100)[min(seq // 300, 4)]
                version = "v2" if seq % 100 < percentage else "v1"
                emit(event="request", phase=name, seq=seq, us=us, elapsed_us=100 + seq % 100,
                     version=overrides.get(seq, version), http=200, outcome="ok")
            emit(event="phase", phase="stop", us=600 * soak.SECOND)
            emit(event="end", count=6000)
        return canary.analyze(self.folder)

    def test_exact_boundaries_raw_shares_and_percentiles(self):
        report, traffic = self.replay()
        self.assertEqual(report["status"], "passed", report["failures"])
        self.assertEqual(report["overall"]["requests"], 6000)
        self.assertEqual(report["phases"]["1-rejected"]["duration_us"], 10 * soak.SECOND)
        self.assertEqual([s["v2_percent"] for s in traffic["stages"]], [5, 25, 50, 100])
        for stage in traffic["stages"]:
            self.assertEqual(stage["requests"], 300)
            self.assertEqual(stage["versions"]["v1"], 300 - 3 * stage["weight"])
            self.assertEqual(stage["p95_us"], 194)

    def test_split_tolerance_and_strict_final_weight(self):
        changes = {i: "v2" for i in range(310, 313)}
        self.assertEqual(self.replay(changes)[1]["status"], "passed")
        for change in ({**changes, 313: "v2"}, {1200: "v1"}):
            with self.subTest(change=change):
                report, traffic = self.replay(change)
                self.assertEqual(report["status"], "failed")
                self.assertIn("Unexpected v2 share", traffic["failures"][0])

    def test_rejected_candidate_must_never_serve_a_request(self):
        report, traffic = self.replay({2250: "v3"})
        self.assertEqual(report["phases"]["1-rejected"]["errors"], 1)
        self.assertEqual(traffic["status"], "failed")

    def test_stage_order_timing_and_identity(self):
        for field in ({"weight": 25}, {"weight": 5.0}, {"start_us": 40_000_001}):
            with self.subTest(field=field), self.assertRaises(ValueError):
                canary.intervals([{**self.stages[0], **field}, *self.stages[1:]])
        with self.assertRaises(ValueError):
            canary.intervals(self.stages[:-1])
        for index, key, delta in ((0, "start_us", -1), (1, "end_us", 1), (3, "end_us", 1)):
            self.stages[index][key] += delta
            with self.subTest(index=index), self.assertRaisesRegex(ValueError, "out-of-phase"):
                self.replay()
            self.stages[index][key] -= delta

    def test_load_must_match_each_window_even_if_aggregate_rate_is_correct(self):
        for requests, valid in ((296, False), (297, True), (303, True), (304, False)):
            failures = []
            canary.check_rate(dict(requests=requests, duration_us=30 * soak.SECOND), "stage", failures)
            self.assertEqual(not failures, valid)
