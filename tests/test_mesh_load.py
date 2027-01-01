"""Exercise Istio traffic and the scope of the deliberately exposed v3 release."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import analyze_mesh as mesh, analyze_soak as soak, live_metrics as live


class MeshReplayTests(unittest.TestCase):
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
                 end_us=self.origin + (t + 20) * soak.SECOND)
            for w, t in zip((5, 25, 50, 100, 5, 0), (20, 40, 60, 80, 120, 160))
        ]

    def replay(self, changes=None):
        changes = changes or {}
        (self.folder / "window-us.txt").write_text(str(self.origin))
        (self.folder / "stages.json").write_text(json.dumps(self.stages))
        markers = {0: "startup", 200: "1-promote", 1000: "1-v2",
                   1200: "1-rejected", 1600: "1-restored"}
        with (self.folder / "a.jsonl").open("w") as stream:
            for seq in range(6000):
                us = seq * 100_000
                if seq in markers:
                    name = markers[seq]
                    marker = dict(client="a", target_rps=10, origin_us=self.origin) if not seq else {}
                    print(json.dumps(dict(event="phase", phase=name, us=us, **marker)), file=stream)
                weight = (0, 5, 25, 50, 100)[min(seq // 200, 4)]
                version = "v2" if seq % 100 < weight else "v1"
                if 1200 <= seq < 1400 and seq % 100 < 5:
                    version = "v3"
                row = dict(event="request", phase=name, seq=seq, us=us, elapsed_us=100 + seq % 100,
                           version=version, http=200, outcome="ok")
                row.update(changes.get(seq, {}))
                print(json.dumps(row), file=stream)
            print(json.dumps(dict(event="phase", phase="stop", us=600 * soak.SECOND)), file=stream)
            print(json.dumps(dict(event="end", count=6000)), file=stream)
        return mesh.analyze(self.folder)

    def test_measures_promotion_rejection_and_full_restoration(self):
        report, traffic = self.replay()
        self.assertEqual(report["status"], "passed", report["failures"])
        self.assertEqual(report["overall"]["requests"], 6000)
        self.assertEqual(report["slo"]["availability"]["sli"], 1)
        self.assertEqual(report["phases"]["1-rejected"]["versions"], {"v2": 390, "v3": 10})
        rows = traffic["stages"]
        self.assertEqual([s["v2_percent"] for s in rows], [5, 25, 50, 100, 95, 100])
        self.assertEqual([s["v3_percent"] for s in rows], [0, 0, 0, 0, 5, 0])
        self.assertEqual(rows[-1]["versions"], {"v1": 0, "v2": 200, "v3": 0})
        self.assertTrue(all(s["rps"] == 10 and s["p99_us"] == 198 for s in rows))

    def test_rejection_window_requires_actual_v3_traffic_and_one_point_tolerance(self):
        changes = {i: {"version": "v2"} for i in (1200, 1201)}
        self.assertEqual(self.replay(changes)[1]["status"], "passed")
        changes[1202] = {"version": "v2"}
        report, traffic = self.replay(changes)
        self.assertEqual(report["overall"]["errors"], 0)
        self.assertEqual(traffic["status"], "failed")
        self.assertIn("Unexpected traffic share for 5% v3", traffic["failures"])

    def test_full_weight_is_strict_even_though_promotion_allows_both_versions(self):
        report, traffic = self.replay({800: {"version": "v1"}})
        self.assertEqual(report["overall"]["errors"], 0)
        self.assertEqual(traffic["status"], "failed")
        self.assertIn("Unexpected traffic share for 100% v2", traffic["failures"])

    def test_wrong_version_or_http_failure_anywhere_fails_the_whole_run(self):
        for index, fault in [(200, {"version": "v3"}),
                             (1200, {"http": 503, "outcome": "http"}),
                             (1600, {"version": "v3"}), (5900, {"version": "v3"})]:
            with self.subTest(index=index):
                report, traffic = self.replay({index: fault})
                self.assertEqual(traffic["status"], "failed")
                self.assertEqual(report["overall"]["errors"], 1)

    def test_rejects_missing_short_and_out_of_phase_windows(self):
        with self.assertRaises(ValueError):
            mesh.intervals(self.stages[:-1])
        self.stages[4]["end_us"] -= 1
        with self.assertRaises(ValueError):
            mesh.intervals(self.stages)
        self.stages[4]["end_us"] += 1
        self.stages[5]["start_us"] -= 1
        with self.assertRaisesRegex(ValueError, "out-of-phase"):
            self.replay()

    def test_live_and_replayed_v3_success_are_limited_to_mesh_rejection(self):
        for enabled in (False, True):
            metrics = live.Metrics(mesh=enabled)
            metrics.update("a", dict(event="phase", phase="startup", origin_us=self.origin), self.origin)
            for phase in soak.MESH_EXPECTED:
                event = dict(event="request", us=200, phase=phase, version="v3",
                             http=200, elapsed_us=100, outcome="ok")
                metrics.update("a", event, self.origin)
                self.assertFalse(soak.valid(event, phase))
                self.assertEqual(soak.valid(event, phase, soak.MESH_EXPECTED), phase == "1-rejected")
            self.assertEqual(metrics.counts["v3", "ok"], int(enabled))
            self.assertEqual(metrics.counts["v3", "error"], 5 - int(enabled))
