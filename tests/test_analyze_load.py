from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts.analyze_load import ALLOWED, analyze, main


def stream():
    records = []
    seq = 0
    for phase in ALLOWED:
        records.append(dict(event="phase", phase=phase, us=seq * 500))
        for _ in range(10):
            version = "v1" if seq < 25 else "v2"
            records.append(dict(event="request", seq=seq, phase=phase, us=seq * 500,
                                elapsed_us=6_001, http=200, version=version, outcome="ok"))
            seq += 1
    records.append(dict(event="phase", phase="stop", us=seq * 500))
    records.append(dict(event="end", count=seq))
    records[0]["target_rps"] = 2000
    records[1].update(http=0, version="unknown", outcome="timeout", elapsed_us=1_000_000)
    return records


class LoadTests(unittest.TestCase):
    def test_arrival_order_and_cold_start(self):
        rows = stream()
        rows.insert(-1, rows.pop(1))  # The first attempt finishes last.
        report = analyze(rows)
        self.assertEqual(report["status"], "passed")
        self.assertEqual((report["cold"], report["measured"], report["errors"]), (1, 79, 0))
        self.assertEqual(report["phases"]["promote"]["versions"], {"v1": 5, "v2": 5})
        self.assertEqual(report["duration_ms"], 40)
        self.assertEqual(report["target_rps"], 2000)
        self.assertEqual(report["serving_rps"], 2000)
        self.assertEqual(report["phases"]["rollback"]["actual_rps"], 2000)
        self.assertEqual(report["p95_ms"], 7)
        self.assertEqual(report["max_gap_ms"], 1)

    def test_first_completed_v1_sets_the_boundary_even_when_an_older_start_succeeds(self):
        rows = stream()
        rows[1].update(http=200, version="v1", outcome="ok", elapsed_us=100_000)
        rows[2].update(http=0, version="unknown", outcome="timeout", elapsed_us=1_000_000)
        report = analyze(rows)
        self.assertEqual(report["status"], "passed")
        self.assertEqual((report["first_v1_seq"], report["first_v1_ms"]), (2, 8))
        self.assertEqual((report["cold_valid"], report["cold_unanswered"]), (1, 1))
        self.assertEqual((report["measured"], report["valid"]), (78, 78))
        rows[4].update(http=0, outcome="timeout")
        self.assertEqual(analyze(rows)["errors"], 1)

    def test_no_healthy_reply_before_promotion(self):
        rows = stream()
        for r in rows:
            if r.get("phase") in ("startup", "v1") and r["event"] == "request":
                r["elapsed_us"] = 300_000
        self.assertIn("No healthy v1 response before promotion", analyze(rows)["failures"])

    def test_failures_after_readiness_are_never_excused(self):
        for phase in ALLOWED:
            for change in (dict(outcome="timeout", http=0), dict(http=503), dict(outcome="invalid"),
                           dict(version="v3")):
                with self.subTest(phase=phase, change=change):
                    rows = stream()
                    row = next(r for r in rows if r.get("phase") == phase and r.get("seq", 0) > 2)
                    row.update(change)
                    report = analyze(rows)
                    self.assertEqual(report["status"], "failed")
                    self.assertEqual(report["phases"][phase]["errors"], 1)

    def test_drain_tracks_old_replies_and_requires_v2(self):
        rows = stream()
        drain = [r for r in rows if r.get("phase") == "drain" and r["event"] == "request"]
        drain[0]["version"] = "v1"
        report = analyze(rows)
        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["phases"]["drain"]["versions"], {"v1": 1, "v2": 9})
        for r in drain:
            r["version"] = "v1"
        self.assertEqual(analyze(rows)["status"], "failed")

    def test_v1_is_rejected_after_promotion_to_v2(self):
        for phase in ("v2", "rejected", "rollback", "restored"):
            with self.subTest(phase=phase):
                rows = stream()
                row = next(r for r in rows if r["event"] == "request" and r["phase"] == phase)
                row["version"] = "v1"
                report = analyze(rows)
                self.assertEqual(report["status"], "failed")
                self.assertEqual(report["phases"][phase]["errors"], 1)

    def test_startup_cannot_hide_a_bad_server_or_a_missing_baseline(self):
        rows = stream()
        rows[1].update(http=503, outcome="http")
        self.assertEqual(analyze(rows)["status"], "failed")
        for r in rows:
            if r.get("phase") in ("startup", "v1") and r["event"] == "request":
                r.update(http=0, outcome="transport", version="unknown")
        self.assertIn("No successful v1 baseline", analyze(rows)["failures"])

    def test_sequence_and_phase_integrity(self):
        for index in (0, 7, 11, -1):
            rows = stream()
            rows.pop(index)
            self.assertEqual(analyze(rows)["status"], "failed")
        rows = stream()
        rows[4]["seq"] = 2
        self.assertEqual(analyze(rows)["status"], "failed")
        rows = stream()
        rows[12]["phase"] = "startup"
        self.assertEqual(analyze(rows)["status"], "failed")

    def test_gaps_and_sustained_rate_are_independent_gates(self):
        rows = stream()
        rows[-2]["us"] += 249_501
        self.assertEqual(analyze(rows)["max_gap_ms"], 251)
        self.assertEqual(analyze(rows)["status"], "failed")
        rows = stream()
        for row in rows[:-1]:
            row["us"] *= 2
        report = analyze(rows)
        self.assertEqual(report["max_gap_ms"], 1)
        self.assertEqual(report["serving_rps"], 1000)
        self.assertEqual(report["status"], "failed")

    def test_sustained_rate_boundary_at_1900_rps(self):
        rows = stream()
        rows[1].update(http=200, version="v1", outcome="ok", elapsed_us=6_001)
        for row in rows[:-1]:
            row["us"] = row["us"] * 2000 // 1900
        report = analyze(rows)
        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["serving_rps"], 1900.01)
        rows[-2]["us"] += 1  # First microsecond below the minimum rate.
        self.assertIn("Request rate below 95% of target", analyze(rows)["failures"])

    def test_slow_phase_cannot_hide_behind_a_passing_average(self):
        rows = stream()
        for row in rows[:-1]:
            if row["us"] >= 35_000:
                row["us"] += 1_250
        report = analyze(rows)
        self.assertGreater(report["serving_rps"], 1900)
        self.assertEqual(report["phases"]["rollback"]["actual_rps"], 1600)
        self.assertEqual(report["failures"], ["rollback request rate below 95% of target"])

    def test_reject_mismatched_generator_target(self):
        rows = stream()
        rows[0]["target_rps"] = 1000
        report = analyze(rows)
        self.assertEqual(report["status"], "failed")
        self.assertIn("Generator target differs", report["failures"][0])

    def test_cli_writes_evidence_even_on_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            src, dst, md = (Path(tmp) / name for name in ("traffic.jsonl", "load.json", "summary.md"))
            src.write_text("".join(json.dumps(r) + "\n" for r in stream()), encoding="utf-8")
            with patch.dict(os.environ, GITHUB_STEP_SUMMARY=str(md)), redirect_stdout(io.StringIO()) as out:
                main(src, dst)
                self.assertEqual(out.getvalue(), "PASS: continuous load 2000 rps, 79/79 valid, 0 errors, "
                                 "40 ms, p95 7 ms, max gap 1 ms, cold 1/80, actual 2000.00 rps\n")
                self.assertIn("| rollback | 2000.00 |", md.read_text(encoding="utf-8"))
                src.write_text("truncated", encoding="utf-8")
                with self.assertRaises(SystemExit):
                    main(src, dst)
                self.assertEqual(json.loads(dst.read_bytes())["status"], "failed")
                self.assertEqual(out.getvalue().count("PASS:"), 1)


if __name__ == "__main__":
    unittest.main()
