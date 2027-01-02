"""Observe Argo steps, EndpointSlices, Prometheus and AnalysisRuns in the private lab."""
from collections import Counter
import json
import math
from pathlib import Path
import re
import subprocess
import sys
import time

if __package__:
    from . import check_candidate as pods
    from .check_monitoring import Grafana, require
else:
    import check_candidate as pods
    from check_monitoring import Grafana, require

WEIGHTS = (5, 25, 50, 100)
HASH = "rollouts-pod-template-hash"
ADDRESS = "http://prometheus.rollout-lab.svc.cluster.local:9090"


def split_counts(snapshot, slices, image):
    live = [p for p in snapshot["items"] if not p["metadata"].get("deletionTimestamp")]
    by_id = {p["metadata"]["uid"]: p for p in live if pods.running(p, True)}
    ready = {}
    for item in slices["items"]:
        require(item["metadata"]["labels"]["kubernetes.io/service-name"] == "demo", "Wrong Service")
        for ep in item["endpoints"]:
            if ep.get("conditions", {}).get("ready") is False:
                continue
            uid = ep["targetRef"]["uid"]
            require(ep["conditions"].get("ready") is True and uid in by_id and
                    by_id[uid]["status"]["podIP"] in ep["addresses"], "Unverified ready endpoint")
            ready[uid] = pods.web_image(by_id[uid])
    require(len(live) == len(ready) == 20, "Waiting for twenty ready endpoints")
    counts = Counter(ready.values())
    require(set(counts) <= {image + ":v1", image + ":v2"}, "Unexpected web image")
    return counts[image + ":v2"]


def values(metric, success):
    samples = metric.get("measurements", [])
    require(samples and samples[-1]["phase"] == metric["phase"] ==
            ("Successful" if success else "Failed"), "Missing final analysis result")
    results = []
    for sample in samples:
        v = json.loads(sample["value"])
        require(len(v) == 1 and math.isfinite(v[0]), "Invalid Prometheus vector")
        results.append(v[0])
    return results


def audit_runs(items, promoted, aborted, *, mesh=False):
    """Match the actual executed analyses to this Rollout, revision and step."""
    uid = promoted["metadata"]["uid"]
    good, bad = promoted["status"]["stableRS"], aborted["status"]["currentPodHash"]
    require(uid == aborted["metadata"]["uid"] and good == aborted["status"]["stableRS"]
            and good != bad and aborted["status"].get("abort"), "Wrong stable revision")
    runs = {}
    for item in items:
        m = item["metadata"]
        require(any(ref["uid"] == uid and ref.get("controller")
                    for ref in m["ownerReferences"]), "Unrelated AnalysisRun")
        labels = m["labels"]
        key = (labels[HASH], labels["rollout-type"], labels.get("step-index"))
        require(key not in runs and all(m["provider"]["prometheus"]["address"] == ADDRESS
                for m in item["spec"]["metrics"]), "Unexpected analysis or provider")
        runs[key] = item
    require(len(runs) == 6, "Expected four inline and two background runs")
    steps = []
    for i, weight in enumerate(WEIGHTS):
        run = runs[good, "Step", str(i * 3 + (3 if mesh else 2))]
        status = run["status"]
        require(status["phase"] == "Successful" and
                {a["name"]: a["value"] for a in run["spec"]["args"]}["weight"] == str(weight),
                f"{weight}% gate did not pass")
        metrics = {m["name"]: values(m, True) for m in status["metricResults"]}
        bounds = {"request-rate": (4750, 5250), "service-success": (.999, 1),
                  "latency-sli": (.99, 1), "canary-success": (.999, 1),
                  "canary-share": (100 if weight == 100 else weight - 2, min(100, weight + 2))}
        require(metrics.keys() == bounds.keys(), "Missing or unexpected metric")
        for name, (low, high) in bounds.items():
            samples = metrics[name]
            require(len(samples) == 3 and all(low - 1e-8 <= v <= high + 1e-8 for v in samples),
                    f"Invalid {weight}% {name} samples: {samples}")
        steps.append(dict(weight=weight, run=run["metadata"]["name"], metrics=metrics))
    health = {}
    for version, revision, phase in (("v2", good, "Successful"), ("v3", bad, "Failed")):
        run = runs[revision, "Background", None]
        metric, = run["status"]["metricResults"]
        require(run["status"]["phase"] == phase and metric["name"] == "v3-failures",
                f"Unexpected {version} background result")
        samples = values(metric, version == "v2")
        require(all(v == 0 for v in samples) if version == "v2" else samples[-1] >= (175 if mesh else 5),
                f"Missing {version} health evidence")
        health[version] = dict(run=run["metadata"]["name"], phase=phase,
                               measurements=len(samples), final_failures=samples[-1])
    return dict(steps=steps, background=health, stable=good, rejected=bad)


def wait_for(check, seconds):
    deadline = time.monotonic() + seconds
    while True:
        try:
            return check()
        except ValueError as exc:
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{check.__name__}: {exc}") from exc
            time.sleep(1)


class Observer:
    def __init__(self, image, config, folder, port):
        require(re.fullmatch(r"rollout-lab-[0-9a-f]{8}", image), "Expected lab cluster")
        self.image = image
        self.command = ["kubectl", "--kubeconfig", config, "--context", "kind-" + image,
                        "-n", "rollout-lab", "--request-timeout=8s", "get", "-o", "json"]
        self.folder = Path(folder)
        self.api = Grafana(int(port))

    def get(self, *args):
        return json.loads(subprocess.check_output([*self.command, *args], timeout=12))

    def save(self, name, data):
        (self.folder / name).write_text(json.dumps(data, indent=2) + "\n")

    def snapshot(self):
        return (self.get("pods", "-l", "app=rollout-demo"),
                self.get("endpointslices", "-l", "kubernetes.io/service-name=demo"))

    def rollout(self, version):
        doc = self.get("rollouts.argoproj.io", "demo")
        status = doc.get("status", {})
        require(pods.web_image(doc["spec"]["template"]) == self.image + ":" + version and
                str(status.get("observedGeneration")) == str(doc["metadata"]["generation"]),
                f"Waiting for observed {version} generation")
        if version != "v3" and status.get("abort"):
            raise RuntimeError(f"Argo aborted {version}: {status}")
        return doc

    def healthy(self, version):
        doc = self.rollout(version)
        status = doc["status"]
        require(status.get("phase") == "Healthy" and
                status.get("stableRS") == status.get("currentPodHash") and status.get("stableRS"),
                f"Waiting for healthy {version}: {status}")
        pods.validate_promotion(*self.snapshot(), self.image + ":" + version, 20)
        self.save(f"argo-{version}.json", doc)
        print(f"Verified {version} stable with twenty ready endpoints")

    def paused(self, index, weight):
        status = self.rollout("v2")["status"]
        require(status.get("currentStepIndex") == 3 * index + 1 and
                any(p["reason"] == "CanaryPauseStep" for p in status.get("pauseConditions", [])),
                f"Not paused at {weight}%: {status}")
        count = split_counts(*self.snapshot(), self.image)
        require(count * 5 == weight, f"{weight}% has {count} v2 endpoints")
        return count

    def promote(self):
        stages = []
        for i, weight in enumerate(WEIGHTS):
            count = wait_for(lambda: self.paused(i, weight), 110)
            print(f"Argo paused at {weight}% with {count}/20 v2 endpoints")
            # Leave kube-proxy time to converge before opening an independent client sample.
            time.sleep(6)
            start = time.monotonic_ns() // 1000
            time.sleep(36)
            end = time.monotonic_ns() // 1000
            self.paused(i, weight)
            total = 'sum(rate(rollout_requests_total{job="rollout"}[20s]))'
            ratio = '100 * sum(rate(rollout_requests_total{job="rollout",version="v2"}[20s])) / ' + total
            rps, percent = self.api.scalar(total), self.api.scalar(ratio)
            require(4750 <= rps <= 5250 and abs(weight - percent) <= 2, "Live traffic mismatch")
            row = dict(weight=weight, v2_endpoints=count, rps=rps, v2_percent=percent)
            with (self.folder / "live.jsonl").open("a") as out:
                print(json.dumps(row), file=out)
            stages.append(dict(weight=weight, v2_endpoints=count, start_us=start, end_us=end))
            self.save("stages.json", stages)
            print(f"Live Prometheus: {percent:.3f}% v2 at {rps:.1f} rps")
        wait_for(lambda: self.healthy("v2"), 100)

    def candidate(self):
        doc = self.rollout("v3")
        ip = pods.validate(*self.snapshot(), self.image + ":v3", self.image + ":v2", 20)
        self.save("argo-candidate.json", doc)
        print(ip)

    def aborted(self):
        doc = self.rollout("v3")
        s = doc["status"]
        require(s.get("abort") and s.get("phase") == "Degraded" and
                any(c["type"] == "Progressing" and c["status"] == "False" and
                    c.get("reason") == "RolloutAborted" for c in s["conditions"]),
                f"Waiting for Argo abort: {s}")
        pods.validate_promotion(*self.snapshot(), self.image + ":v2", 20)
        return doc

    def audit(self, doc):
        items = self.get("analysisruns.argoproj.io")["items"]
        self.save("argo-aborted.json", doc)
        self.save("argo-runs.json", items)
        promoted = json.loads((self.folder / "argo-v2.json").read_text())
        result = audit_runs(items, promoted, doc)
        self.save("argo-analysis.json", result)
        print("PASS: Argo verified four Prometheus gates and aborted v3 with v2 stable")


if __name__ == "__main__":
    action = sys.argv[1]
    obs = Observer(*sys.argv[2:])
    if action == "initial":
        wait_for(lambda: obs.healthy("v1"), 120)
    elif action == "promote":
        obs.promote()
    elif action == "candidate":
        wait_for(obs.candidate, 40)
    elif action == "abort":
        obs.audit(wait_for(obs.aborted, 65))
    elif action == "final":
        obs.aborted()
    else:
        raise SystemExit("Unknown observation")
