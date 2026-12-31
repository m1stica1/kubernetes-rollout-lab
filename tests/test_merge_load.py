import json
from pathlib import Path
import tempfile
import unittest

from scripts.analyze_load import ALLOWED, analyze
from scripts.continuous_load import CLIENTS
from scripts.merge_load import main, merge


def client_stream(name, origin):
    rows = []
    seq = 0
    for phase in ALLOWED:
        rows.append(dict(event="phase", phase=phase, us=seq * 2000))
        for _ in range(20):
            rows.append(dict(event="request", seq=seq, phase=phase, us=seq * 2000,
                             elapsed_us=700, http=200, outcome="ok", version="v1" if seq < 50 else "v2"))
            seq += 1
    rows[0].update(client=name, origin_us=origin, target_rps=500)
    rows.append(dict(event="phase", phase="stop", us=seq * 2000))
    rows.append(dict(event="end", count=seq))
    return rows


class MergeTests(unittest.TestCase):
    def setUp(self):
        self.streams = {name: client_stream(name, 100_000 + i * 200)
                        for i, name in enumerate(CLIENTS)}
        self.a = self.streams["client"]
        self.b = self.streams["client-b"]

    def test_merge_uses_real_offsets_and_keeps_every_request(self):
        self.a.insert(-1, self.a.pop(1))
        records = merge(self.streams)
        report = analyze(records)
        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["valid"], 1600)
        self.assertEqual(report["target_rps"], 5000)
        self.assertEqual(report["actual_rps"], round(1600 / 0.3218, 2))
        self.assertEqual(report["phases"]["rollback"]["actual_rps"], 5000)
        self.assertEqual(report["phases"]["promote"]["versions"], {"v1": 100, "v2": 100})
        self.assertEqual([r["us"] for r in records if r["event"] == "request"],
                         list(range(0, 320_000, 200)))
        self.assertEqual((records[-3]["client"], records[-3]["client_seq"]), ("client-j", 159))

    def test_tied_starts_belong_to_the_new_phase(self):
        for rows in self.streams.values():
            rows[0]["origin_us"] = 100_000
        report = analyze(merge(self.streams))
        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["actual_rps"], 5000)
        self.assertEqual(report["phases"]["v2"]["valid"], 200)

    def test_one_global_baseline_keeps_second_clients_timeout(self):
        self.b[1].update(http=0, version="unknown", outcome="timeout", elapsed_us=1_000_000)
        self.assertEqual(analyze(self.b, target_rps=500)["status"], "passed")
        combined = analyze(merge(self.streams))
        self.assertEqual(combined["status"], "failed")
        self.assertEqual(combined["errors"], 1)

    def test_missing_extra_or_duplicate_clients_are_rejected(self):
        for name in CLIENTS:
            with self.subTest(missing=name), self.assertRaisesRegex(ValueError, "Expected client"):
                merge({k: v for k, v in self.streams.items() if k != name})
        with self.assertRaisesRegex(ValueError, "Expected client"):
            merge({**self.streams, "unexpected": self.a})
        with self.assertRaisesRegex(ValueError, "identity"):
            merge({**self.streams, "client-j": self.a})

    def test_no_client_can_hide_a_broken_stream_or_bad_response(self):
        for name, rows in self.streams.items():
            with self.subTest(client=name):
                with self.assertRaisesRegex(ValueError, "end marker"):
                    merge({**self.streams, name: rows[:-1]})
                broken = [r.copy() for r in rows]
                req = next(r for r in broken if r.get("phase") == "rejected" and r["event"] == "request")
                req.update(http=503, version="v3", outcome="http")
                with self.assertRaisesRegex(ValueError, f"{name}: rejected"):
                    merge({**self.streams, name: broken})

    def test_slow_client_and_inconsistent_clock_are_rejected(self):
        self.b[0]["origin_us"] += 40_000
        with self.assertRaisesRegex(ValueError, "overlap"):
            merge(self.streams)
        self.b[0]["origin_us"] = 100_200
        for row in self.b[:-1]:
            row["us"] *= 2
        with self.assertRaisesRegex(ValueError, "rate"):
            merge(self.streams)

    def test_replay_raw_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            for name, items in self.streams.items():
                (folder / f"{name}.jsonl").write_text(
                    "".join(json.dumps(r) + "\n" for r in items), encoding="utf-8")
            main(folder)
            records = [json.loads(line) for line in (folder / "requests.jsonl").read_bytes().splitlines()]
            self.assertEqual(records, merge(self.streams))
