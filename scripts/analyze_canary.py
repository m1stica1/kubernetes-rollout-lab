"""Verify the Argo traffic split independently from the controller and Prometheus."""
import json
from pathlib import Path
import sys

if __package__:
    from . import analyze_soak as soak
else:
    import analyze_soak as soak

PHASES = ("startup", "1-promote", "1-v2", "1-rejected", "1-restored")
WEIGHTS = (5, 25, 50, 100)


def intervals(stages):
    if not isinstance(stages, list) or len(stages) != len(WEIGHTS):
        raise ValueError("Expected four canary stages")
    windows = []
    for weight, stage in zip(WEIGHTS, stages):
        if not isinstance(stage, dict) or any(type(stage.get(key)) is not int
                                              for key in ("weight", "start_us", "end_us")):
            raise ValueError("Expected integer weight and monotonic timestamps")
        if stage["weight"] != weight or stage["end_us"] - stage["start_us"] < 30 * soak.SECOND:
            raise ValueError(f"Expected a {weight}% stage lasting at least 30 seconds")
        windows.append(("1-promote", stage["start_us"], stage["end_us"]))
    return windows


def check_rate(stats, label, failures):
    # Compare unrounded counts against the scheduled load in this exact window.
    expected = soak.RPS * stats["duration_us"]
    if 100 * abs(stats["requests"] * soak.SECOND - expected) > expected:
        failures.append(f"{label} outside 1% of {soak.RPS} requests/s")


def analyze(folder):
    windows = intervals(json.loads((folder / "stages.json").read_text()))
    report, measurements = soak.replay(folder, PHASES, windows)
    failures = report["failures"]
    check_rate(report["overall"], "Overall load", failures)
    stages = []
    for weight, (_, a, b), stats in zip(WEIGHTS, windows, measurements):
        check_rate(stats, f"{weight}% stage", failures)
        total = stats["requests"]
        counts = stats["versions"]
        counts.setdefault("v1", 0)
        counts.setdefault("v2", 0)
        v2 = counts["v2"]
        # A percentage point of sampling variation is allowed in mixed traffic.
        tolerance = 0 if weight == 100 else total
        if not total or abs(100 * v2 - weight * total) > tolerance:
            failures.append(f"Unexpected v2 share at {weight}% stage")
        stages.append(dict(weight=weight, start_us=a, end_us=b,
                           v2_percent=round(100 * v2 / total, 6) if total else None, **stats))
    report["status"] = "failed" if failures else "passed"
    traffic = dict(status=report["status"], failures=failures, target_rps=soak.RPS, stages=stages)
    return report, traffic


def main(folder):
    report, traffic = analyze(folder)
    (folder / "traffic.json").write_text(json.dumps(traffic, indent=2) + "\n", encoding="utf-8")
    lines = ["", "### Canary traffic by client request start time", "",
             "| Target v2 | Observed v2 | v1 | v2 | RPS | Errors | p99 ms |",
             "|---:|---:|---:|---:|---:|---:|---:|"]
    for stage in traffic["stages"]:
        versions = stage["versions"]
        share = f"{stage['v2_percent']:.4f}%" if stage["requests"] else "n/a"
        lines.append(f"| {stage['weight']}% | {share} | {versions['v1']} | {versions['v2']} | "
                     f"{stage['rps']} | {stage['errors']} | {stage.get('p99_us', 0)/1000:.3f} |")
    soak.write_report(folder, report, lines)


if __name__ == "__main__":
    main(Path(sys.argv[1]))
