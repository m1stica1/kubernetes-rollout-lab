"""Run a guarded v3 -> v2 rollback only on a fresh and confirmed burn notification."""
from copy import deepcopy
from datetime import datetime
import json
from pathlib import Path
import re
import subprocess
import sys
import time

if __package__:
    from .check_monitoring import Grafana, require
else:
    from check_monitoring import Grafana, require


def now_ms():
    return time.time_ns() // 1_000_000


def expected_labels(cycle):
    return {"alertname": "CandidateFastBurn", "scope": "candidate", "job": "rollout",
            "severity": "critical", "cycle": str(cycle)}


def firing(events, state, now):
    """The isolated alert drill and old cycles have no authority over this Deployment."""
    live = {}
    for e in events:
        if e["receiver"] != "lab-webhook" or e["labels"] != expected_labels(state["cycle"]):
            continue
        key = e["fingerprint"], e["startsAt"]
        if e["status"] == "resolved":
            live.pop(key, None)
        elif e["status"] == "firing":
            start = round(datetime.fromisoformat(e["startsAt"]).timestamp() * 1000)
            if (e["fingerprint"] and state["armed_ms"] <= start <= e["received_ms"] <= now
                    and now - e["received_ms"] < 10000 and now - start < 15000):
                live.setdefault(key, e)
    require(len(live) <= 1, "Ambiguous candidate notifications")
    return next(iter(live.values()), None)


def confirm(api, cycle):
    labels = ",".join(f'{key}="{value}"' for key, value in expected_labels(cycle).items())
    alert = 'ALERTS{alertstate="firing",' + labels + '}'
    require(api.scalar(alert) == 1 and 0 <= api.scalar(f"time() - timestamp({alert})") < 5,
            "No fresh firing alert")
    require(api.scalar('up{job="rollout"}') == 1 and
            0 <= api.scalar('time() - rollout_release_last_timestamp_seconds{job="rollout"}') < 5 and
            api.scalar(f'rollout_release_active{{job="rollout",cycle="{cycle}"}}') == 1,
            "No live release measurements")
    rates = {w: api.scalar(f'rollout:release_burn_rate{{job="rollout",window="{w}s"}}')
             for w in (10, 60)}
    failed = api.scalar('rollout_release_v3_failures{job="rollout"}')
    require(min(rates.values()) > 14.4 and failed >= 5, "Burn condition cleared")
    return dict(burn_10s=rates[10], burn_60s=rates[60], failures_at_patch=int(failed))


def deployment(doc, image):
    meta, spec = doc["metadata"], doc["spec"]
    containers = spec["template"]["spec"]["containers"]
    require(meta["name"] == "demo" and meta["namespace"] == "rollout-lab" and
            not meta.get("deletionTimestamp") and not spec.get("paused") and
            spec["replicas"] == 2 and len(containers) == 1 and containers[0]["name"] == "web"
            and containers[0]["image"] == image, "Unexpected Deployment target")
    require(doc["status"]["observedGeneration"] == meta["generation"] and
            doc["status"].get("availableReplicas", 0) >= 2, "Old replicas unavailable")
    return meta


def arm(stable, current, tag, cycle):
    good = deployment(stable, tag + ":v2")
    bad = deployment(current, tag + ":v3")
    require(good["uid"] == bad["uid"] and bad["generation"] == good["generation"] + 1 and
            stable["status"]["updatedReplicas"] == 2, "Unexpected rollout generation")
    template = deepcopy(current["spec"]["template"])
    template["spec"]["containers"][0]["image"] = tag + ":v2"
    require(template == stable["spec"]["template"], "Unexpected change beyond the web image")
    require(not any(c.get("reason") == "ProgressDeadlineExceeded"
                    for c in current["status"].get("conditions", [])), "Already stalled")
    return dict(cycle=cycle, uid=good["uid"], revision=good["annotations"]["deployment.kubernetes.io/revision"],
                generation=bad["generation"], armed_ms=now_ms(), target=tag+":v2", source=tag+":v3")


def patch_for(state, tag):
    """One atomic compare-and-swap. No revision or command comes from the webhook."""
    require(state["target"] == tag+":v2" and state["source"] == tag+":v3", "Invalid images")
    web = "/spec/template/spec/containers/0"
    return [{"op": "test", "path": "/metadata/uid", "value": state["uid"]},
            {"op": "test", "path": "/metadata/generation", "value": state["generation"]},
            {"op": "test", "path": web+"/name", "value": "web"},
            {"op": "test", "path": web+"/image", "value": tag+":v3"},
            {"op": "replace", "path": web+"/image", "value": tag+":v2"}]


def main(mode, tag, config, work, folder, cycle, port):
    require(re.fullmatch("rollout-lab-[0-9a-f]{8}", tag) and 1 <= cycle <= 5, "Only lab cycles")
    tmp = Path(work)
    state_file = tmp / f"guard-{cycle}.json"
    api = Grafana(port)

    def kubectl(*args):
        return subprocess.check_output(["kubectl", "--kubeconfig", config, "--context", "kind-"+tag,
                                        "-n", "rollout-lab", "--request-timeout=6s", *args],
                                       timeout=9, text=True)

    def current():
        return json.loads(kubectl("get", "deployment/demo", "-o", "json"))

    def notification():
        raw = kubectl("exec", "deployment/alert-receiver", "--", "cat", "/events/notifications.jsonl")
        return firing([json.loads(s) for s in raw.splitlines() if s], state, now_ms())

    if mode == "arm":
        state = arm(json.loads((tmp/"stable.json").read_text()), current(), tag, cycle)
        with state_file.open("x") as out:
            json.dump(state, out)
        return
    state = json.loads(state_file.read_text())
    require(state["cycle"] == cycle, "Wrong release cycle")
    if mode == "wait":
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            event = notification()
            if event:
                confirm(api, cycle)
                state.update(trigger=event["labels"]["alertname"], fingerprint=event["fingerprint"],
                             received_ms=event["received_ms"], starts_at=event["startsAt"])
                state_file.write_text(json.dumps(state))
                print(f"Cycle {cycle}: {state['trigger']} confirmed at webhook and Prometheus")
                return
            time.sleep(0.5)
        raise TimeoutError("Candidate burn never confirmed, refusing rollback")
    if mode == "apply":
        event = notification()
        require(event and (event["fingerprint"], event["startsAt"]) ==
                (state["fingerprint"], state["starts_at"]), "Incident resolved or changed")
        meta = deployment(current(), tag + ":v3")
        require(meta["generation"] == state["generation"] and meta["uid"] == state["uid"],
                "Deployment changed since arming")
        state.update(confirm(api, cycle))
        state["patch_ms"] = now_ms()
        require(0 <= state["patch_ms"] - state["received_ms"] < 10000, "Decision expired")
        patch = patch_for(state, tag)
        patched = json.loads(kubectl("patch", "deployment/demo", "--type=json",
                                     "-p", json.dumps(patch), "-o", "json"))
        state["restored_generation"] = patched["metadata"]["generation"]
        require(state["restored_generation"] == state["generation"]+1, "Unexpected patch generation")
        state_file.write_text(json.dumps(state))
        print(f"Cycle {cycle}: automatic patch v3 -> v2, "
              f"10s {state['burn_10s']:.2f}x, 60s {state['burn_60s']:.2f}x")
        return
    require(mode == "finish", "Invalid controller mode")
    restored = deployment(current(), tag + ":v2")
    require(restored["uid"] == state["uid"] and
            restored["generation"] == state["restored_generation"], "Unexpected restoration")
    state["restored_ms"] = now_ms()
    state["final_revision"] = restored["annotations"]["deployment.kubernetes.io/revision"]
    with (Path(folder)/"rollbacks.jsonl").open("a") as out:
        print(json.dumps(state), file=out)
    state_file.rename(state_file.with_suffix(".done"))


if __name__ == "__main__":
    main(*sys.argv[1:6], int(sys.argv[6]), int(sys.argv[7]))
