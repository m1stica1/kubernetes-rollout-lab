import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import scripts.analyze_soak as soak


def stream():
    """A complete client timeline with just one request per phase."""
    rows = []
    phases = soak.phases(cycles=5)
    for seq, (phase, versions) in enumerate(phases.items()):
        rows.append(dict(event="phase", phase=phase, us=seq * 2000))
        rows.append(dict(event="request", phase=phase, seq=seq, us=seq * 2000 + 100,
                         elapsed_us=700, http=200, version=versions[0], outcome="ok"))
    rows[0].update(client="client", origin_us=100_000, target_rps=500)
    rows.append(dict(event="phase", phase="stop", us=len(phases) * 2000))
    rows.append(dict(event="end", count=len(phases)))
    return rows


class SoakPhaseTests(unittest.TestCase):
    def test_reset_only_between_cycles_and_no_extra_transition_after_recovery(self):
        release = ["promote", "drain", "v2", "rejected", "rollback", "restored"]
        expected = ["startup"] + [f"1-{step}" for step in release]
        self.assertEqual(list(soak.phases(cycles=1)), expected)
        for cycle in range(2, 6):
            expected.extend(f"{cycle}-{step}" for step in ["reset", "v1", *release])
        self.assertEqual(list(soak.phases(cycles=5)), expected)

    def test_only_transitions_allow_both_healthy_versions(self):
        for phase, versions in soak.phases(cycles=5).items():
            step = phase.split("-")[-1]
            if step in ("reset", "promote", "drain"):
                allowed = {"v1", "v2"}
            else:
                allowed = {"v1"} if step in ("startup", "v1") else {"v2"}
            with self.subTest(phase=phase):
                self.assertEqual(set(versions), allowed)
                for version in ("v1", "v2", "v3", "unknown"):
                    row = dict(http=200, outcome="ok", version=version, elapsed_us=999_999)
                    self.assertEqual(soak.valid(row, phase), version in allowed)

    def test_failure_during_rollback_cannot_be_counted_as_healthy_v2(self):
        good = dict(http=200, version="v2", outcome="ok", elapsed_us=200)
        for change in (dict(http=503), dict(outcome="invalid"), dict(elapsed_us=1_000_000),
                       dict(http=0, outcome="timeout"), dict(http=0, outcome="transport")):
            with self.subTest(change=change):
                self.assertFalse(soak.valid({**good, **change}, "5-rollback"))


class SoakStreamTests(unittest.TestCase):
    def test_completion_after_stop_keeps_original_start_order_and_phase(self):
        rows = stream()
        rows[1]["elapsed_us"] = 100_000
        expected = [r.copy() for r in rows if r["event"] == "request"]
        rows.insert(-1, rows.pop(1))
        self.assertEqual(list(soak.ordered_requests(iter(rows))), expected)

    def test_duplicate_sequence_in_pending_buffer_or_after_emission(self):
        for pending in (True, False):
            rows = stream()
            rows.insert(4, rows[3].copy())
            if pending:
                rows.insert(-1, rows.pop(1))  # Both copies of seq 1 precede seq 0.
            with self.subTest(pending=pending), self.assertRaises(ValueError):
                list(soak.ordered_requests(iter(rows)))

    def test_missing_sequence_even_if_final_count_matches_number_of_rows(self):
        rows = stream()
        del rows[3]
        rows[-1]["count"] -= 1
        with self.assertRaises(ValueError):
            list(soak.ordered_requests(iter(rows)))

    def test_request_start_clock_cannot_reverse(self):
        rows = stream()
        rows[3]["us"] = rows[1]["us"] - 1
        with self.assertRaises(ValueError):
            list(soak.ordered_requests(iter(rows)))

    def test_end_marker_is_mandatory_accurate_and_final(self):
        rows = stream()
        incorrect = dict(event="end", count=rows[-1]["count"] + 1)
        for suffix in ([], [incorrect], [rows[-1], rows[1]], [rows[-1], rows[-1]]):
            with self.subTest(suffix=suffix), self.assertRaises(ValueError):
                list(soak.ordered_requests(iter(rows[:-1] + suffix)))


class SoakReplayTests(unittest.TestCase):
    def replay(self, folder, *, fault=False):
        # Two small streams with identical clocks and starts on each phase boundary.
        (folder / "window-us.txt").write_text("1000000\n")
        durations = {"v1": 10, "promote": 10, "drain": 5, "v2": 5, "rejected": 50,
                     "rollback": 10, "restored": 20, "reset": 10, "startup": 20}
        for client in ("a", "b"):
            seq = 0
            with (folder / f"{client}.jsonl").open("w") as stream:
                def emit(**fields):
                    print(json.dumps(fields), file=stream)

                for name, versions in soak.phases().items():
                    marker = {"origin_us": 1000000, "client": client, "target_rps": 5} if not seq else {}
                    emit(event="phase", phase=name, us=seq * 200000, **marker)
                    for _ in range(durations[name.split("-")[-1]] * 5):
                        bad = fault and client == "b" and seq == 1500
                        emit(event="request", phase=name, us=seq * 200000, seq=seq,
                             http=503 if bad else 200, outcome="http" if bad else "ok",
                             version="v3" if bad else versions[-1], elapsed_us=100 + seq % 2)
                        seq += 1
                emit(event="phase", phase="stop", us=seq * 200000)
                emit(event="end", count=seq)
        with patch.multiple(soak, CLIENTS=("a", "b"), CLIENT_RPS=5, RPS=10):
            return soak.analyze(folder)

    def test_exact_common_window_and_all_cycles(self):
        with tempfile.TemporaryDirectory() as tmp:
            report = self.replay(Path(tmp))
            self.assertEqual(len((Path(tmp) / "seconds.csv").read_text().splitlines()), 601)
            self.assertEqual(report["status"], "passed", report["failures"])
            self.assertEqual((report["min_second"], report["max_second"]), (10, 10))
            self.assertEqual(report["overall"]["duration_us"], 600_000_000)
            self.assertEqual(report["overall"]["requests"], 6000)
            self.assertEqual(report["overall"]["p95_us"], 101)
            self.assertEqual([r["requests"] for r in report["cycles"].values()], [1200] * 5)
            (Path(tmp) / "window-us.txt").write_text("1000001\n")
            with patch.multiple(soak, CLIENTS=("a", "b"), CLIENT_RPS=5, RPS=10):
                with self.assertRaisesRegex(ValueError, "entire measurement window"):
                    soak.analyze(Path(tmp))

    def test_one_v3_error_fails_the_whole_soak(self):
        with tempfile.TemporaryDirectory() as tmp:
            report = self.replay(Path(tmp), fault=True)
            self.assertEqual(report["status"], "failed")
            self.assertEqual(report["overall"]["errors"], 1)
            self.assertEqual(report["phases"]["3-rejected"]["errors"], 1)
            self.assertEqual(report["examples"][0]["client"], "b")
