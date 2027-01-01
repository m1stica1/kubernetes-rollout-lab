import unittest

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
