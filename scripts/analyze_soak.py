"""Replay a fixed ten-minute window without materializing three million requests."""
from bisect import bisect_right
from collections import Counter
import csv
from functools import partial
import heapq
from itertools import pairwise
import json
import os
from pathlib import Path
import sys

if __package__:
    from .analyze_load import ALLOWED, MAX_GAP_US
    from .continuous_load import CLIENTS, CLIENT_RPS, RPS, MAX_IN_FLIGHT
else:
    from analyze_load import ALLOWED, MAX_GAP_US
    from continuous_load import CLIENTS, CLIENT_RPS, RPS, MAX_IN_FLIGHT

SECOND = 1_000_000
SECONDS = 600
CYCLES = 5
LATENCY_LIMIT_US = 10_000


def phases(cycles=CYCLES):
    allowed = {"startup": ("v1",)}
    for cycle in range(1, cycles + 1):
        if cycle > 1:
            allowed[f"{cycle}-reset"] = ("v1", "v2")
            allowed[f"{cycle}-v1"] = ("v1",)
        for key in ("promote", "drain", "v2", "rejected", "rollback", "restored"):
            allowed[f"{cycle}-{key}"] = ALLOWED[key]
    return allowed


EXPECTED = phases()
# Only the mesh drill exposes a ready v3 /version while /healthz fails.
MESH_EXPECTED = {name: EXPECTED[name] for name in
                 ("startup", "1-promote", "1-v2", "1-rejected", "1-restored")}
MESH_EXPECTED["1-rejected"] = ("v2", "v3")


def valid(row, phase, expected=EXPECTED):
    return (row["http"] == 200 and row["outcome"] == "ok" and
            row["version"] in expected[phase] and 0 <= row["elapsed_us"] < SECOND)


def ordered_requests(lines):
    """Emit contiguous sequence numbers, allowing responses after the stop marker."""
    pending = {}
    seq, previous, ended = 0, -1, False
    for row in lines:
        if ended:
            raise ValueError("Data after end marker")
        if row["event"] == "end":
            if pending or row["count"] != seq:
                raise ValueError("Incomplete request stream")
            ended = True
        elif row["event"] == "request":
            key = row["seq"]
            if type(key) is not int or key < seq or key in pending or key > seq + MAX_IN_FLIGHT:
                raise ValueError("Duplicate or missing request")
            pending[key] = row
            while seq in pending:
                item = pending.pop(seq)
                if type(item["us"]) is not int or item["us"] <= previous:
                    raise ValueError("Invalid request timing")
                previous = item["us"]
                seq += 1
                yield item
        elif row["event"] != "phase":
            raise ValueError("Unexpected event")
    if not ended:
        raise ValueError("Missing end marker")


def markers(path, client, names=EXPECTED):
    # The first pass collects only boundaries. The full parser checks every line later.
    with path.open("rb") as stream:
        rows = [json.loads(line) for line in stream if b'"request"' not in line]
    first = rows[0]
    if (first["client"] != client or first["target_rps"] != CLIENT_RPS or
            first["us"] != 0 or rows[-1]["event"] != "end"):
        raise ValueError(f"{client}: invalid identity, rate or framing")
    times = [first["origin_us"] + r["us"] for r in rows[:-1]]
    if ([r["phase"] for r in rows[:-1]] != [*names, "stop"] or
            any(a >= b for a, b in pairwise(times))):
        raise ValueError(f"{client}: missing or unordered markers")
    return times


def check_rate(count, duration, target, label, failures):
    if not count or (count + 1) * SECOND < duration * target * 0.95:
        failures.append(f"{label} below 95% of {target} requests/s")


def client_rows(path, client, times, start, end, clients, failures, names=tuple(EXPECTED)):
    counts = Counter()
    previous = times[0]
    gap = total = measured = 0
    with path.open(encoding="utf-8") as source:
        for row in ordered_requests(map(json.loads, source)):
            t = times[0] + row["us"]
            index = bisect_right(times, t) - 1
            if not 0 <= index < len(names) or row["phase"] != names[index]:
                raise ValueError(f"{client}: start time outside client phase")
            gap = max(gap, t - previous)
            previous = t
            total += 1
            counts[row["phase"]] += 1
            measured += start <= t < end
            yield t, client, row
    gap = max(gap, times[-1] - previous)
    if gap > MAX_GAP_US:
        failures.append(f"{client}: request start gap exceeded 250 ms")
    rates = {}
    for name, (a, b) in zip(names, pairwise(times)):
        check_rate(counts[name], b-a, CLIENT_RPS, f"{client} {name}", failures)
        rates[name] = round(counts[name] * SECOND / (b-a), 3)
    check_rate(measured, end-start, CLIENT_RPS, client, failures)
    clients[client] = dict(total=total, measured=measured, max_gap_us=gap, rates=rates)


def budget(requests, bad, requests_per_miss):
    """Keep fractional budget usage separate from the count of allowed misses."""
    allowed = requests // requests_per_miss
    burn = bad * requests_per_miss / requests if requests else None
    return dict(requests=requests, good=requests-bad, bad=bad,
                target=1 - 1 / requests_per_miss,
                sli=(requests-bad) / requests if requests else None,
                allowed_bad=allowed, remaining_bad=allowed-bad,
                remaining_ratio=1 - burn if requests else None, burn_rate=burn,
                met=requests > 0 and bad <= allowed)


class Stats:
    def __init__(self):
        self.versions = Counter()
        self.latencies = Counter()
        self.count = self.errors = 0

    def add(self, row, ok):
        self.count += 1
        self.errors += not ok
        self.versions[row["version"]] += 1
        self.latencies[row["elapsed_us"]] += 1

    def slo(self):
        # Latency counts all attempts, independently of status or version.
        slow = sum(n for us, n in self.latencies.items() if not 0 <= us <= LATENCY_LIMIT_US)
        return {"availability": budget(self.count, self.errors, 1000),
                "latency": budget(self.count, slow, 100)}

    def report(self, duration):
        result = dict(requests=self.count, errors=self.errors, versions=dict(self.versions),
                      duration_us=duration, rps=round(self.count * SECOND / duration, 3))
        seen = 0
        for latency, count in sorted(self.latencies.items()):
            seen += count
            for percentile in (50, 95, 99):
                if 100 * seen >= self.count * percentile:
                    result.setdefault(f"p{percentile}_us", latency)
        return result


def replay(folder, names=None, windows=(), *, expected=EXPECTED):
    """Replay the requested phases and any ordered (phase, start_us, end_us) windows."""
    read_rows = client_rows if names is None else partial(client_rows, names=names)
    if names is None:
        names = list(EXPECTED)
    start = int((folder / "window-us.txt").read_text())
    end = start + SECONDS * SECOND
    paths = {c: folder / f"{c}.jsonl" for c in CLIENTS}
    timelines = {c: markers(path, c, names) for c, path in paths.items()}
    columns = list(zip(*timelines.values()))
    if max(columns[0]) > start or min(columns[-1]) < end:
        raise ValueError("Not all clients covered the entire measurement window")
    if any(max(a) >= min(b) for a, b in pairwise(columns)):
        raise ValueError("Client phases did not overlap")
    # Earliest marker defines the transition, before the runner mutates the Deployment.
    edges = [start, *(min(c) for c in columns[1:-1]), end]
    if any(a >= b for a, b in pairwise(edges)):
        raise ValueError("The phases did not fit inside the ten-minute window")
    # Each window must be entirely inside the named phase for every client.
    previous = start
    for phase, a, b in windows:
        i = names.index(phase)
        if not (previous <= a < b <= end and max(columns[i]) <= a and b <= min(columns[i+1])):
            raise ValueError(f"Unordered or out-of-phase measurement window for {phase}")
        previous = b
    measured = [Stats() for _ in windows]
    current = 0
    failures, clients, examples = [], {}, []
    phase_stats = {name: Stats() for name in names}
    cycles = {name.split("-")[0]: Stats() for name in names if name != "startup"}
    overall = Stats()
    seconds = [Counter() for _ in range(SECONDS)]
    streams = [read_rows(paths[c], c, times, start, end, clients, failures)
               for c, times in timelines.items()]
    last, gap, outside, outside_errors = start, 0, 0, 0
    for t, client, row in heapq.merge(*streams):
        index = min(len(names)-1, max(0, bisect_right(edges, t) - 1))
        name = names[index]
        ok = valid(row, name, expected)
        if not ok and len(examples) < 10:
            examples.append(dict(client=client, expected_phase=name, **row))
        if not start <= t < end:
            outside += 1
            outside_errors += not ok
            continue
        gap = max(gap, t - last)
        last = t
        overall.add(row, ok)
        while current < len(windows) and t >= windows[current][2]:
            current += 1
        if current < len(windows) and t >= windows[current][1]:
            measured[current].add(row, ok)
        phase_stats[name].add(row, ok)
        cycles["1" if name == "startup" else name.split("-")[0]].add(row, ok)
        bucket = seconds[(t - start) // SECOND]
        bucket["requests"] += 1
        bucket[row["version"]] += 1
        bucket["errors"] += not ok
    gap = max(gap, end-last)
    slo = overall.slo()
    for objective, result in slo.items():
        if not result["met"]:
            failures.append(f"{objective} SLO not met")
    if overall.errors or outside_errors:
        failures.append("Unexpected Service responses or failed connections")
    if gap > MAX_GAP_US:
        failures.append("Aggregate request gap exceeded 250 ms")
    check_rate(overall.count, end-start, RPS, "Window", failures)
    durations = Counter()
    details = {}
    for name, (a, b) in zip(names, pairwise(edges)):
        stats = phase_stats[name]
        durations["1" if name == "startup" else name.split("-")[0]] += b-a
        details[name] = dict(offset_us=a-start, **stats.report(b-a))
        check_rate(stats.count, b-a, RPS, name, failures)
    if sum(c["measured"] for c in clients.values()) != overall.count:
        raise ValueError("Client and aggregate counts disagree")
    with (folder / "seconds.csv").open("w", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        writer.writerow(["second", "requests", "v1", "v2", "v3", "errors"])
        for i, sec in enumerate(seconds):
            writer.writerow([i, sec["requests"], sec["v1"], sec["v2"], sec["v3"], sec["errors"]])
    rates = [s["requests"] for s in seconds]
    report = dict(failures=failures, examples=examples, start_us=start, target_rps=RPS,
                  max_gap_us=gap, outside_window=outside, outside_errors=outside_errors,
                  min_second=min(rates), max_second=max(rates), overall=overall.report(end-start),
                  slo=slo, phases=details, clients=clients,
                  cycles={i: stats.report(durations[i]) for i, stats in cycles.items()})
    return report, [s.report(b-a) for s, (_, a, b) in zip(measured, windows)]


def analyze(folder):
    report, _ = replay(folder)
    failures = report["failures"]
    automation = folder / "rollback.json"
    actions = None
    if automation.exists():
        audit = json.loads(automation.read_text())
        if audit["status"] != "passed" or len(audit["cycles"]) != CYCLES:
            raise ValueError("Incomplete automatic rollback evidence")
        actions = audit["cycles"]
        epoch_ms = int((folder / "start-ms.txt").read_text())
    for name, stats in report["phases"].items():
        if actions is not None and name.endswith(("-rejected", "-rollback")):
            cycle = int(name.split("-")[0])
            event = actions[cycle-1]
            first, last = (("armed_ms", "received_ms") if name.endswith("-rejected")
                           else ("patch_ms", "restored_ms"))
            a, b = stats["offset_us"], stats["offset_us"] + stats["duration_us"]
            if not (event["cycle"] == cycle and
                    a//1000 <= event[first]-epoch_ms <= event[last]-epoch_ms <= b//1000+1):
                failures.append(f"{name} does not match automatic rollback timing")
        elif name.endswith("-rejected") and stats["duration_us"] < 45 * SECOND:
            # Historical runs used the Kubernetes progress deadline.
            failures.append(f"{name} shorter than the progress deadline")
        if name.endswith("-drain") and not stats["versions"].get("v2"):
            failures.append(f"{name} missing v2 traffic")
    report["status"] = "failed" if failures else "passed"
    return report


def write_report(folder, report, extra_lines=()):
    (folder / "soak.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    lines = [f"### 600 seconds at {RPS} requests/s ({report['status']})", "",
             "| Cycle | Requests | Rate | Errors | p50 ms | p95 ms | p99 ms |",
             "|---|---:|---:|---:|---:|---:|---:|"]
    for name, row in [*report["cycles"].items(), ("Total", report["overall"])]:
        lat = " | ".join(f"{row.get(k, 0)/1000:.3f}" for k in ("p50_us", "p95_us", "p99_us"))
        lines.append(f"| {name} | {row['requests']} | {row['rps']} | {row['errors']} | {lat} |")
    lines.extend(["", "| Objective | SLO | SLI | Misses | Allowed | Remaining | Burn rate |",
                  "|---|---:|---:|---:|---:|---:|---:|"])
    for objective, label in (("availability", "Correct responses"), ("latency", "Within 10 ms")):
        row = report["slo"][objective]
        sli = f"{row['sli']:.6%}" if row["requests"] else "n/a"
        burn = f"{row['burn_rate']:.6f}x" if row["requests"] else "n/a"
        lines.append(f"| {label} | {row['target']:.1%} | {sli} | {row['bad']} | "
                     f"{row['allowed_bad']} | {row['remaining_bad']} | {burn} |")
    lines.extend(extra_lines)
    lines.append("")
    lines.extend("- " + error for error in report["failures"])
    print("\n".join(lines))
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as output:
            print("\n".join(lines), file=output)
    if report["failures"]:
        raise SystemExit("Soak verification failed")


def main(folder):
    write_report(folder, analyze(folder))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
