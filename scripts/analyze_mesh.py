"""Verify the Istio rollout and v3 traffic rollback from individual client responses."""
import json
from pathlib import Path
import sys

if __package__:
    from . import analyze_canary as canary, analyze_soak as soak
else:
    import analyze_canary as canary
    import analyze_soak as soak

# During the failed release, the target becomes v3. Its 0% window proves
# that all requests returned to the previously promoted v2.
PLAN = (
    *(("1-promote", "v2", weight) for weight in canary.WEIGHTS),
    ("1-rejected", "v3", 5),
    ("1-restored", "v3", 0),
)


def intervals(stages):
    if not isinstance(stages, list) or len(stages) != len(PLAN):
        raise ValueError("Expected four promotion, one rejection and one recovery window")
    windows = []
    for (phase, version, weight), stage in zip(PLAN, stages):
        if not isinstance(stage, dict) or any(type(stage.get(key)) is not int
                                              for key in ("weight", "start_us", "end_us")):
            raise ValueError("Expected integer weight and monotonic timestamps")
        start, end = stage["start_us"], stage["end_us"]
        if stage["weight"] != weight or end - start < 20 * soak.SECOND:
            raise ValueError(f"Expected {weight}% {version} for at least 20 seconds")
        windows.append((phase, start, end))
    return windows


def analyze(folder):
    windows = intervals(json.loads((folder / "stages.json").read_text()))
    report, measurements = soak.replay(folder, tuple(soak.MESH_EXPECTED), windows,
                                       expected=soak.MESH_EXPECTED)
    failures = report["failures"]
    canary.check_rate(report["overall"], "Overall load", failures)
    stages = []
    for (phase, candidate, weight), (_, start, end), stats in zip(PLAN, windows, measurements):
        label = f"{weight}% {candidate}"
        canary.check_rate(stats, label, failures)
        total = stats["requests"]
        counts = stats["versions"]
        for version in ("v1", "v2", "v3"):
            counts.setdefault(version, 0)
        # Compare integer counts before rounding. Both 100% v2 and 0% v3 are strict.
        tolerance = 0 if weight in (0, 100) else total
        if not total or abs(100 * counts[candidate] - weight * total) > tolerance:
            failures.append(f"Unexpected traffic share for {label}")
        stages.append(dict(phase=phase, weight=weight, candidate=candidate, start_us=start, end_us=end,
                           v2_percent=round(100 * counts["v2"] / total, 6) if total else None,
                           v3_percent=round(100 * counts["v3"] / total, 6) if total else None, **stats))
    report["status"] = "failed" if failures else "passed"
    traffic = dict(status=report["status"], failures=failures, target_rps=soak.RPS, stages=stages)
    return report, traffic


def main(folder):
    report, traffic = analyze(folder)
    (folder / "traffic.json").write_text(json.dumps(traffic, indent=2) + "\n", encoding="utf-8")
    lines = ["", "### Istio traffic observed by the load clients", "",
             "| Target | Observed | v1 | v2 | v3 | RPS | Errors | p99 ms |",
             "|---|---:|---:|---:|---:|---:|---:|---:|"]
    for row in traffic["stages"]:
        version = row["candidate"]
        percent = row[version + "_percent"]
        share = f"{percent:.4f}%" if percent is not None else "n/a"
        counts = row["versions"]
        lines.append(f"| {version} {row['weight']}% | {share} | {counts['v1']} | {counts['v2']} | "
                     f"{counts['v3']} | {row['rps']} | {row['errors']} | {row.get('p99_us', 0)/1000:.3f} |")
    soak.write_report(folder, report, lines)


if __name__ == "__main__":
    main(Path(sys.argv[1]))
