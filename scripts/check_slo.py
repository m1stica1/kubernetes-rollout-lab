"""Cross-check the measured SLOs and replay both alert windows against delivered webhooks."""
import csv
from datetime import datetime
import json
import math
import os
from pathlib import Path
import sys

if __package__:
    from .check_monitoring import Grafana, require
else:
    from check_monitoring import Grafana, require

PAIRS = {"Fast": (10, 60, 14.4, "critical"), "Slow": (30, 180, 6, "warning")}
# No 180-second window is available during the first outage.
EXPECTED = (("outage", "availability", "Fast"),
            ("errors", "availability", "Fast"), ("errors", "availability", "Slow"),
            ("latency", "latency", "Fast"), ("latency", "latency", "Slow"))


def stamp(iso):
    return round(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000)


def service(api, objectives):
    """The last samples cover the entire run, including completions after second 600."""
    total = api.scalar('rollout:slo_requests{job="rollout"}')
    good = {
        "availability": api.scalar('sum(rollout_requests_total{job="rollout",result="ok"})'),
        "latency": api.scalar('sum(rollout_request_duration_seconds_bucket{job="rollout",le="0.01"})'),
    }
    for key, count in good.items():
        row = objectives[key]
        require(row["met"] and total == row["requests"] and count == row["good"],
                f"{key}: exact count or SLO mismatch")
        for metric, field in (("slo_ratio", "sli"), ("budget_remaining_ratio", "remaining_ratio")):
            value = api.scalar(f'rollout:{metric}{{job="rollout",slo="{key}"}}')
            require(math.isclose(value, row[field], rel_tol=0, abs_tol=1e-9),
                    f"{key}: incorrect {metric} in Prometheus")
    return good


def windows(api, folder, origin):
    rates = {}
    series = api.prom("rollout:burn_rate[600s]", time=origin / 1000 + 600)
    with (folder / "burn.csv").open("w", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(["job", "slo", "window_s", "time_ms", "burn_rate"])
        for entry in series:
            labels = entry["metric"]
            key = labels["job"], labels["slo"], int(labels["window"].removesuffix("s"))
            samples = {round(t * 1000): float(v) for t, v in entry["values"]}
            require(key not in rates and len(samples) >= 290 and
                    all(math.isfinite(v) and v >= 0 for v in samples.values()),
                    f"Insufficient burn rate observations for {key}")
            rates[key] = samples
            writer.writerows((*key, t, v) for t, v in samples.items())
    expected = {(job, slo, w) for job in ("rollout", "rollout-drill")
                for slo in ("availability", "latency") for w in (10, 60, 30, 180)}
    require(set(rates) == expected, "Unexpected burn rate series")
    return rates


def validate(alerts, rates):
    origin = alerts["start_ms"]
    phases = {row["phase"]: row for row in alerts["drill"]}
    events = [e for e in alerts["notifications"] if "slo" in e["labels"]]
    history = [s for s in alerts["prometheus_firing"] if "slo" in s["metric"]]
    require(len(events) == 2 * len(EXPECTED), "Expected five SLO incidents and recoveries")
    fired = {}
    for series in history:
        labels = series["metric"]
        name = labels["alertname"]
        require(labels["job"] == "rollout-drill" and name not in fired, "Unexpected SLO alert")
        fired[name] = {round(t*1000) for t, v in series["values"] if float(v) == 1}
    results = []
    for phase, slo, speed in EXPECTED:
        name = slo.title() + speed + "Burn"
        short, long, limit, severity = PAIRS[speed]
        start, stop = phases[phase]["start_ms"], phases[phase]["end_ms"]
        pair = [e for e in events if e["labels"]["alertname"] == name and
                start < e["received_ms"] < stop + 60000]
        require([e["status"] for e in pair] == ["firing", "resolved"], f"{phase}: incomplete {name}")
        opening, closing = pair
        for event in pair:
            require(event["receiver"] == "lab-webhook" and event["labels"]["job"] == "rollout-drill"
                    and event["labels"]["slo"] == slo and event["labels"]["severity"] == severity,
                    f"{name}: misrouted webhook")
        require(opening["startsAt"] == closing["startsAt"] and opening["fingerprint"] and
                opening["fingerprint"] == closing["fingerprint"], f"{name}: recovery mismatch")
        first, end = stamp(opening["startsAt"]), stamp(closing["endsAt"])
        require(start < first <= opening["received_ms"] < stop <= end <= closing["received_ms"],
                f"{phase}: unexpected {name} timing")
        active = {t for t in fired.get(name, set()) if first <= t < end}
        require(active and min(active) == first, f"{name}: missing firing history")
        a, b = [rates["rollout-drill", slo, w] for w in (short, long)]
        # Rules and recordings share one two-second evaluation group. Check the
        # hold, all firing samples and the first evaluation after recovery.
        require(first - 4000 >= origin + long * 1000 and
                all(a[t] > limit and b[t] > limit for t in active | {first-4000, first-2000})
                and (a[end] <= limit or b[end] <= limit), f"{name}: inconsistent window pair")
        fired[name] -= active
        results.append(dict(phase=phase, alert=name, slo=slo, short_s=short, long_s=long,
                            threshold=limit, short_at_fire=a[first], long_at_fire=b[first],
                            short_at_clear=a[end], long_at_clear=b[end], firing_samples=len(active),
                            firing_ms=opening["received_ms"]-start, recovery_ms=closing["received_ms"]-stop,
                            fingerprint=opening["fingerprint"]))
    require(not any(fired.values()), "Unmatched firing samples")
    return results


def verify(api, folder):
    alerts = json.loads((folder / "alerts.json").read_text())
    objectives = json.loads((folder / "soak.json").read_text())["slo"]
    require(alerts["status"] == "passed" and not alerts["service_firing"], "Baseline alerts failed")
    counts = service(api, objectives)
    origin = alerts["start_ms"]
    rates = windows(api, folder, origin)
    results = validate(alerts, rates)
    summary = [dict(job=job, slo=slo, window_s=w, samples=len(values), peak=max(values.values()))
               for (job, slo, w), values in sorted(rates.items())]
    data = dict(status="passed", start_ms=origin, duration_s=600, objectives=objectives,
                prometheus_good=counts, windows=summary, incidents=results, service_firing=0)
    (folder / "slo.json").write_text(json.dumps(data, indent=2) + "\n")
    lines = ["### Multi-window burn rate verification", "",
             "| Fault | Alert | Short window | Long window | Firing delay | Recovery delay |",
             "|---|---|---:|---:|---:|---:|"]
    for r in results:
        lines.append(f"| {r['phase']} | {r['alert']} | {r['short_at_fire']:.2f}x | "
                     f"{r['long_at_fire']:.2f}x | {r['firing_ms']} ms | {r['recovery_ms']} ms |")
    print("\n".join(lines))
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as out:
            print("\n".join(lines), file=out)
    print("PASS: SLO counts and budgets matched, five burn alerts fired and resolved")


if __name__ == "__main__":
    verify(Grafana(int(sys.argv[1])), Path(sys.argv[2]))
