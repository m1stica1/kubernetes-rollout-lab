"""Verify the in-cluster request stream using actual monotonic start times."""
import json
import os
from collections import Counter
from pathlib import Path
import sys


if __package__:
    from .continuous_load import RPS
else:
    from continuous_load import RPS

MAX_GAP_US = 250_000
ALLOWED = {
    "startup": ("v1",), "v1": ("v1",), "promote": ("v1", "v2"), "drain": ("v1", "v2"),
    "v2": ("v2",), "rejected": ("v2",), "rollback": ("v2",), "restored": ("v2",),
}


def milliseconds(us):
    return (us + 999) // 1000


def accepted(row):
    return (row["outcome"] == "ok" and row["http"] == 200 and
            row["version"] in ALLOWED[row["phase"]])


def stats(rows):
    """Only requests that started after the initial warm-up enter these statistics."""
    latencies = sorted(row["elapsed_us"] for row in rows)
    # Nearest rank, using a zero-based list.
    p95 = max(1, milliseconds(latencies[(95 * len(rows) - 1) // 100])) if rows else None
    valid = sum(accepted(row) for row in rows)
    return dict(measured=len(rows), valid=valid, errors=len(rows) - valid, p95_ms=p95,
                versions=dict(Counter(row["version"] for row in rows)))


def parse(records):
    rows, phases, times = [], [], []
    for item in records:
        if item["event"] == "phase":
            phases.append(item["phase"])
            times.append(item["us"])
        elif item["event"] == "request":
            rows.append(item)
        else:
            raise ValueError("Unexpected event before end of stream")
    if phases != [*ALLOWED, "stop"] or times[0] != 0:
        raise ValueError("Missing or out-of-order phase markers")
    if any(type(t) is not int for t in times) or any(b <= a for a, b in zip(times, times[1:])):
        raise ValueError("Invalid phase timing")
    bounds = dict(zip(ALLOWED, zip(times, times[1:])))
    for row in rows:
        if any(type(row[k]) is not int or row[k] < 0 for k in ("seq", "us", "http", "elapsed_us")):
            raise ValueError("Invalid request counters")
        start, end = bounds[row["phase"]]
        if not start <= row["us"] < end:
            raise ValueError("Request started outside its recorded phase")
        if row["version"] not in ("v1", "v2", "v3", "unknown"):
            raise ValueError("Unexpected version field")
    # Responses can complete out of order, especially during the cold start.
    rows.sort(key=lambda row: (row["us"], row["seq"]))
    return rows, bounds


def analyze(records, *, target_rps=RPS):
    min_rps = target_rps * 0.95
    failures = []
    report = dict(status="failed", failures=failures, target_rps=target_rps)
    try:
        stream = list(records)
        if not stream or stream[-1]["event"] != "end":
            raise ValueError("Missing end marker")
        rows, bounds = parse(stream[:-1])
        if stream[0].get("target_rps") != target_rps:
            raise ValueError("Generator target differs from the expected rate")
        stop = bounds["restored"][1]
        count = stream[-1]["count"]
        if type(count) is not int or count != len(rows) or {r["seq"] for r in rows} != set(range(len(rows))):
            failures.append("Missing or duplicate requests")
        starts = [0, *(r["us"] for r in rows), stop]
        gap = max(b - a for a, b in zip(starts, starts[1:]))
        if gap > MAX_GAP_US:
            failures.append("A request start gap exceeded 250 ms")
        if len(rows) * 1_000_000 < min_rps * stop:
            failures.append("Request rate below 95% of target")

        # A connection opened during startup may complete long after a newer one.
        # Select the first reply by completion time, then count its request and
        # every subsequent start, including any overlapping timeouts.
        first_reply, cold = min(
            ((r["us"] + r["elapsed_us"], i) for i, r in enumerate(rows)
             if r["phase"] in ("startup", "v1") and accepted(r)),
            default=(None, len(rows)),
        )
        if first_reply is None:
            failures.append("No successful v1 baseline")
        elif first_reply >= bounds["promote"][0]:
            failures.append("No healthy v1 response before promotion")
        cold_valid = sum(accepted(r) for r in rows[:cold])
        cold_unanswered = sum(r["outcome"] in ("transport", "timeout") and r["http"] == 0
                              for r in rows[:cold])
        if cold_valid + cold_unanswered != cold:
            failures.append("Unexpected response before the first healthy v1")
        live = rows[cold:]
        first = live[0]["us"] if live else None
        serving_us = stop - first if live else 0
        if live and len(live) * 1_000_000 < min_rps * serving_us:
            failures.append("Request rate after first v1 below 95% of target")
        report.update(total=len(rows), cold=cold, max_gap_ms=milliseconds(gap),
                      actual_rps=round(len(rows) * 1_000_000 / stop, 2),
                      serving_rps=round(len(live) * 1_000_000 / serving_us, 2) if live else 0,
                      cold_valid=cold_valid, cold_unanswered=cold_unanswered,
                      first_v1_ms=milliseconds(first_reply) if live else None,
                      first_v1_seq=live[0]["seq"] if live else None,
                      duration_ms=milliseconds(serving_us),
                      phases={}, **stats(live))
        for phase, (begin, end) in bounds.items():
            total = sum(r["phase"] == phase for r in rows)
            span_us = end - begin
            summary = stats([r for r in live if r["phase"] == phase])
            report["phases"][phase] = dict(total=total, cold=total - summary["measured"],
                                           duration_ms=milliseconds(span_us),
                                           actual_rps=round(total * 1_000_000 / span_us, 2), **summary)
            if not total:
                failures.append(f"No requests during {phase}")
            # A phase boundary can split a single request interval.
            elif (total + 1) * 1_000_000 < min_rps * span_us:
                failures.append(f"{phase} request rate below 95% of target")
            if summary["errors"]:
                failures.append(f"{phase} had {summary['errors']} failed or unexpected responses")
            if phase == "drain" and "v2" not in summary["versions"]:
                failures.append("No v2 responses during endpoint transition")
    except (ValueError, KeyError, TypeError, OSError) as exc:
        failures.append(f"Invalid load stream ({exc})")
    if not failures:
        report["status"] = "passed"
    return report


def markdown(report):
    lines = [f"### Continuous Service load ({report['status']})", ""]
    if "phases" in report:
        lines += [
            f"Target {RPS} requests/s, observed {report['actual_rps']:.2f} overall "
            f"and {report['serving_rps']:.2f} from the first valid v1. "
            f"Of {report['cold']} earlier starts, {report['cold_unanswered']} had no HTTP response "
            f"and {report['cold_valid']} returned healthy v1 later. "
            f"Longest request start gap: {report['max_gap_ms']} ms.",
            "",
            "| Phase | Requests/s | Cold | Valid / measured | v1 | v2 | Errors | p95 (ms) |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
        for phase, s in [*report["phases"].items(), ("All", report)]:
            lines.append(f"| {phase} | {s['actual_rps']:.2f} | {s['cold']} | {s['valid']}/{s['measured']} "
                         f"| {s['versions'].get('v1', 0)} | {s['versions'].get('v2', 0)} "
                         f"| {s['errors']} | {s['p95_ms'] or '—'} |")
    lines.extend(f"- {reason}" for reason in report["failures"])
    return "\n".join(lines) + "\n"


def main(source, output):
    def records():
        with Path(source).open(encoding="utf-8") as stream:
            for line in stream:
                yield json.loads(line)

    report = analyze(records())
    Path(output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
            summary.write(markdown(report))
    if report["status"] != "passed":
        raise SystemExit("Continuous load failed: " + ", ".join(report["failures"]))
    print(("PASS: continuous load {target_rps} rps, {valid}/{measured} valid, {errors} errors, "
           "{duration_ms} ms, p95 {p95_ms} ms, max gap {max_gap_ms} ms, cold {cold}/{total}, "
           "actual {serving_rps:.2f} rps").format(**report))


if __name__ == "__main__":
    main(*sys.argv[1:])
