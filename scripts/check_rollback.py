"""Audit automatic v3 rollbacks against probes, rule evaluations and received webhooks."""
import json
import math
import os
from pathlib import Path
import sys

if __package__:
    from .check_monitoring import Grafana, require
    from .check_slo import stamp
else:
    from check_monitoring import Grafana, require
    from check_slo import stamp

ALERT = "CandidateFastBurn"
LIMIT = 14.4
CYCLES = 5


def windows(history):
    rates = {}
    for series in history:
        labels = series["metric"]
        window = labels["window"]
        values = {round(t * 1000): float(v) for t, v in series["values"]}
        require(labels["job"] == "rollout" and window not in rates and
                len(values) >= 290 and all(math.isfinite(v) and v >= 0 for v in values.values()),
                "Incomplete or invalid candidate burn history")
        rates[window] = values
    require(set(rates) == {"10s", "60s"}, "Expected both candidate burn windows")
    return rates


def validate(origin, actions, probes, notifications, burn, history):
    rates = windows(burn)
    events = [e for e in notifications if e["labels"]["alertname"] == ALERT]
    require(len(events) == CYCLES * 2 and len(history) == CYCLES,
            "Expected five candidate incidents and recoveries")
    require([a["cycle"] for a in actions] == list(range(1, CYCLES + 1)),
            "Expected exactly one rollback per cycle in order")
    require(actions[0]["uid"] and len({a["uid"] for a in actions}) == 1 and
            len({a["fingerprint"] for a in actions}) == CYCLES,
            "Deployment identity changed or alert replayed")
    rows = []
    previous_generation = previous_revision = 0
    for i, action in enumerate(actions):
        cycle = i + 1
        limit = actions[cycle]["armed_ms"] if cycle < CYCLES else origin + 600000
        armed, patched, restored = (action[k] for k in ("armed_ms", "patch_ms", "restored_ms"))
        require(action["generation"] > previous_generation and
                action["restored_generation"] == action["generation"] + 1 and
                int(action["revision"]) > previous_revision, f"Cycle {cycle}: invalid revision or generation")
        previous_generation, previous_revision = action["restored_generation"], int(action["revision"])
        labels = dict(alertname=ALERT, cycle=str(cycle), job="rollout", scope="candidate", severity="critical")
        pair = [e for e in events if e["labels"] == labels]
        require([e["status"] for e in pair] == ["firing", "resolved"] and
                all(e["receiver"] == "lab-webhook" for e in pair), f"Cycle {cycle}: misrouted webhook")
        opened, closed = pair
        require(action["trigger"] == ALERT and action["fingerprint"] and
                action["fingerprint"] == opened["fingerprint"] == closed["fingerprint"] and
                action["received_ms"] == opened["received_ms"] and opened["startsAt"] == closed["startsAt"],
                f"Cycle {cycle}: webhook identity mismatch")
        start, end = stamp(opened["startsAt"]), stamp(closed["endsAt"])
        received = opened["received_ms"]
        require(origin <= armed <= start - 4000 and start - 4000 >= origin + 60000 and
                start <= received <= patched < restored < limit and
                patched <= end <= closed["received_ms"] < limit,
                f"Cycle {cycle}: stale alert or invalid rollback order")

        matches = [s for s in history if all(s["metric"].get(k) == v for k, v in labels.items())]
        require(len(matches) == 1 and matches[0]["metric"]["alertstate"] == "firing",
                f"Cycle {cycle}: missing Prometheus alert")
        timestamps = [round(t * 1000) for t, v in matches[0]["values"] if float(v) == 1]
        require(timestamps and timestamps == list(range(start, end, 2000)) and end - timestamps[-1] == 2000,
                f"Cycle {cycle}: incomplete firing history")
        require(all(math.isfinite(action[f"burn_{w}"]) and action[f"burn_{w}"] > LIMIT and
                    all(series.get(t, 0) > LIMIT for t in (start-4000, start-2000, *timestamps))
                    for w, series in rates.items()), f"Cycle {cycle}: both windows must exceed 14.4x")
        # Switching probes back to the Service can resolve the alert before the
        # short rate clears. Require both the recovery and a subsequent clean rate.
        clear = [t for t, v in rates["10s"].items() if patched < t < limit and v <= LIMIT]
        require(clear, f"Cycle {cycle}: short burn window did not recover")

        failures = {p["time_ms"] for p in probes if p["cycle"] == cycle and p["status"] == 503
                    and p["version"] == "v3" and p["ok"] is False and p["v3_failure"] is True
                    and armed <= p["time_ms"] <= patched}
        require(sum(t <= start - 4000 for t in failures) >= 5,
                f"Cycle {cycle}: insufficient genuine v3 failures before hold")
        recovered = [p["time_ms"] for p in probes if p["cycle"] == 0 and p["status"] == 200
                     and p["version"] == "v2" and p["ok"] is True and restored <= p["time_ms"] < limit]
        require(recovered, f"Cycle {cycle}: no healthy v2 probe after rollback")
        rows.append(dict(action, fired_ms=start, resolved_ms=end, recovered_probe_ms=min(recovered),
                         v3_503_before_patch=len(failures), short_at_fire=rates["10s"][start],
                         long_at_fire=rates["60s"][start], short_cleared_ms=min(clear),
                         arm_to_fire_ms=start-armed, fire_to_webhook_ms=received-start,
                         webhook_to_patch_ms=patched-received, patch_to_restored_ms=restored-patched,
                         webhook_to_restored_ms=restored-received, firing_samples=len(timestamps)))
    return rows


def verify(api, folder):
    origin = int((folder / "start-ms.txt").read_text())
    end = origin / 1000 + 600

    def rows(name):
        return [json.loads(line) for line in (folder / name).read_text().splitlines()]

    burn = api.prom('rollout:release_burn_rate{job="rollout"}[600s]', time=end)
    history = api.prom('ALERTS{alertname="CandidateFastBurn",alertstate="firing"}[600s]', time=end)
    notifications = rows("notifications.jsonl")
    cycles = validate(origin, rows("rollbacks.jsonl"), rows("probes.jsonl"), notifications, burn, history)
    report = dict(status="passed", start_ms=origin, cycles=cycles, threshold=LIMIT, hold_s=4,
                  burn_history=burn, firing_history=history,
                  notifications=[e for e in notifications if e["labels"]["alertname"] == ALERT])
    (folder / "rollback.json").write_text(json.dumps(report, indent=2) + "\n")
    lines = ["### Automatic rollback on candidate burn", "",
             "| Cycle | v3 503s before patch | 10 s at firing | 60 s at firing | Webhook to patch | Patch to v2 |",
             "|---|---:|---:|---:|---:|---:|"]
    for row in cycles:
        lines.append(f"| {row['cycle']} | {row['v3_503_before_patch']} | {row['short_at_fire']:.2f}x | "
                     f"{row['long_at_fire']:.2f}x | {row['webhook_to_patch_ms']} ms | "
                     f"{row['patch_to_restored_ms']} ms |")
    print("\n".join(lines))
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as out:
            print("\n".join(lines), file=out)
    print("PASS: automatic rollback verified for all five candidate alerts")


if __name__ == "__main__":
    verify(Grafana(int(sys.argv[1])), Path(sys.argv[2]))
