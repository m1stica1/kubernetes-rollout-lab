"""Cross-check real HTTP fault windows, Prometheus firing history and webhook delivery."""
import json
from pathlib import Path
import sys

if __package__:
    from .check_monitoring import Grafana, require
else:
    from check_monitoring import Grafana, require

PLAN = (
    ("outage", 60, "ApplicationUnavailable", "critical"),
    ("errors", 200, "HighErrorRate", "warning"),
    ("latency", 340, "HighLatency", "warning"),
)


def check_phase(row, origin, phase, offset):
    require(row["phase"] == phase, f"Wrong phase, expected {phase}")
    start, stop = row["start_ms"], row["end_ms"]
    require(abs(start - origin - offset * 1000) < 2000 and 38000 <= stop - start <= 42000,
            f"{phase}: unexpected fault window")
    counts = row["counts"]
    total = sum(counts.values())
    require(total >= 340, f"{phase}: not enough HTTP responses")
    if phase == "outage":
        require(counts == {"503": total}, "Expected an HTTP 503 outage")
    if phase == "errors":
        require(set(counts) == {"200", "500"} and 0.09 <= counts["500"] / total <= 0.11,
                "Expected about 10% HTTP 500 responses")
    if phase == "latency":
        require(counts == {"200": total} and row["p95_ms"] > 50, "Expected slow HTTP 200 replies")


def validate(origin, phases, events, firing):
    require(len(phases) == len(PLAN), "Incomplete HTTP drill")
    require(len(events) == 2 * len(PLAN), f"Expected six delivered notifications, got {len(events)}")
    seen = {}
    for series in firing:
        metric = series["metric"]
        require(metric["job"] == "rollout-drill", "Unexpected firing alert for the measured Service")
        name = metric["alertname"]
        require(name not in seen and metric["alertstate"] == "firing", "Unexpected alert series")
        seen[name] = [round(t * 1000) for t, value in series["values"] if float(value) == 1]
    require(set(seen) == {name for _, _, name, _ in PLAN}, "Missing or unexpected firing alerts")
    result = []
    for i, (phase, offset, name, severity) in enumerate(PLAN):
        row = phases[i]
        check_phase(row, origin, phase, offset)
        start, stop = row["start_ms"], row["end_ms"]
        opened, closed = events[2*i:2*i+2]
        for event, state in ((opened, "firing"), (closed, "resolved")):
            labels = event["labels"]
            require(event["receiver"] == "lab-webhook" and event["status"] == state and
                    labels["job"] == "rollout-drill" and labels["alertname"] == name and
                    labels["severity"] == severity and event["annotations"].get("summary"),
                    f"{name}: wrong receiver, state or labels")
        require(opened["fingerprint"] and opened["fingerprint"] == closed["fingerprint"] and
                opened["startsAt"] == closed["startsAt"], f"{name}: mismatched recovery")
        first, last = opened["received_ms"], closed["received_ms"]
        require(start < first < stop < last < stop + 60000, f"{name}: late or mistimed delivery")
        points = seen[name]
        require(points and start <= min(points) <= first + 1000 and max(points) <= last + 1000,
                f"{name}: webhook does not match Prometheus history")
        result.append(dict(alert=name, severity=severity, phase=phase, firing_ms=first-start,
                           recovery_ms=last-stop, fingerprint=opened["fingerprint"],
                           firing_samples=len(points)))
    return result


def verify(api, folder):
    origin = int((folder / "start-ms.txt").read_text())
    end = origin / 1000 + 600

    def rows(name):
        return [json.loads(s) for s in (folder / name).read_text().splitlines()]

    phases = rows("drill.jsonl")
    events = rows("notifications.jsonl")
    history = api.prom('ALERTS{alertstate="firing"}[600s]', time=end)
    # CandidateFastBurn is independently matched to its probes, Deployment and patch.
    def candidate(labels):
        return (labels.get("alertname") == "CandidateFastBurn" and
                labels.get("scope") == "candidate" and labels.get("job") == "rollout")

    events = [e for e in events if not candidate(e["labels"])]
    history = [s for s in history if not candidate(s["metric"])]
    data = {"start_ms": origin, "duration_s": 600, "drill": phases, "notifications": events,
            "prometheus_firing": history}
    path = folder / "alerts.json"
    path.write_text(json.dumps(data, indent=2) + "\n")
    # The per-SLO verifier handles repeated alert names and overlapping incidents.
    require(all(v["metric"]["job"] == "rollout-drill" for v in history) and
            all(e["labels"]["job"] == "rollout-drill" for e in events),
            "Unexpected firing alert for the measured Service")
    results = validate(origin, phases,
                       [e for e in events if "slo" not in e["labels"]],
                       [v for v in history if "slo" not in v["metric"]])
    health = api.prom('up{job="rollout-drill"}[600s]', time=end)
    require(len(health) == 1 and len(health[0]["values"]) >= 295 and
            all(float(v) == 1 for _, v in health[0]["values"]), "Incomplete drill scrapes")
    coverage = {}
    for metric in ("rollout:requests:rate10s", "rollout:successes:rate10s",
                   "rollout:errors:rate10s", "rollout:latency_seconds:p95"):
        series = api.prom(metric + "[600s]", time=end)
        counts = {s["metric"]["job"]: len(s["values"]) for s in series}
        require(set(counts) == {"rollout", "rollout-drill"} and min(counts.values()) >= 290,
                f"Missing rule evaluations for {metric}")
        coverage[metric] = counts
    data.update(status="passed", results=results, rule_samples=coverage,
                drill_scrapes=len(health[0]["values"]), service_firing=0)
    path.write_text(json.dumps(data, indent=2) + "\n")
    for item in results:
        print(f"{item['alert']}: firing after {item['firing_ms']} ms, "
              f"resolved after {item['recovery_ms']} ms")
    print("PASS: Alertmanager verified three baseline incidents and recoveries, "
          "no firing alerts for the measured Service")


if __name__ == "__main__":
    verify(Grafana(int(sys.argv[1])), Path(sys.argv[2]))
