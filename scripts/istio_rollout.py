"""Audit host-level Istio routes, mTLS and Argo's autonomous traffic rollback."""
import json
from pathlib import Path
import subprocess
import sys
import time

if __package__:
    from . import argo_canary as argo, check_candidate as pods, mesh_tls
    from .check_monitoring import require
else:
    import argo_canary as argo
    import check_candidate as pods
    import mesh_tls
    from check_monitoring import require


def weights(service):
    spec = service["spec"]
    route, = spec["http"]
    require(spec["hosts"] == ["demo.rollout-lab.svc.cluster.local"] and spec["gateways"] == ["mesh"]
            and route["name"] == "primary" and route["retries"].get("attempts", 0) == 0,
            "Unexpected VirtualService")
    result = {d["destination"]["host"]: d.get("weight", 0) for d in route["route"]
              if d["destination"]["port"]["number"] == 8080}
    require(len(route["route"]) == 2 and set(result) == {"demo-canary", "demo-stable"}
            and sum(result.values()) == 100 and min(result.values()) >= 0, "Invalid destinations")
    return result


def rollback_patch(doc, stable, image):
    """The controller must already have restored routing to the previously promoted hash."""
    s = doc["status"]
    require(doc["metadata"]["uid"] == stable["metadata"]["uid"] and
            s.get("abort") and s["phase"] == "Degraded" and
            s["stableRS"] == stable["status"]["stableRS"] != s["currentPodHash"] and
            any(c["type"] == "Progressing" and c["status"] == "False" and
                c.get("reason") == "RolloutAborted" for c in s["conditions"]), "Waiting for Argo abort")
    source = doc["spec"]["template"]
    target = stable["spec"]["template"]
    require(pods.web_image(source) == image + ":v3" and pods.web_image(target) == image + ":v2"
            and target["metadata"]["labels"]["version"] == "v2", "Unexpected revision")
    tests = [("/metadata/uid", doc["metadata"]["uid"]), ("/metadata/generation", doc["metadata"]["generation"]),
             ("/status/abort", True), ("/status/stableRS", s["stableRS"]),
             ("/status/currentPodHash", s["currentPodHash"]), ("/spec/template", source)]
    return [dict(op="test", path=k, value=v) for k, v in tests] + [
        dict(op="replace", path="/spec/template", value=target)]


class Mesh(argo.Observer):
    def __init__(self, image, config, folder, port):
        super().__init__(image, config, folder, port)
        self.config = config

    def read(self, file):
        return json.loads((self.folder / file).read_text())

    def route(self, weight, stable, candidate=None):
        vs = self.get("virtualservices.networking.istio.io", "demo")
        split = weights(vs)
        require(split["demo-canary"] == weight, f"Waiting for {weight}% canary, found {split}")
        services = [("demo-stable", stable)]
        if candidate:
            services.append(("demo-canary", candidate))
        endpoints = {}
        for name, revision in services:
            selector = self.get("service", name)["spec"]["selector"]
            require(selector.get(argo.HASH) == revision and revision, f"{name} selector mismatch")
            endpoints[name] = revision
        return dict(weights=split, selectors=endpoints, observed_ms=time.time_ns() // 1_000_000)

    def stable(self, version, name):
        doc = self.rollout(version)
        status = doc["status"]
        require(status.get("phase") == "Healthy" and
                status.get("stableRS") == status.get("currentPodHash"), f"Waiting for stable {version}")
        self.route(0, status["stableRS"])
        pods.validate_promotion(*self.snapshot(), self.image + ":" + version, 2)
        self.save(name, doc)
        return doc

    def initial(self):
        wait(lambda: self.stable("v1", "argo-v1.json"), 145)
        policy = self.get("peerauthentications.security.istio.io", "demo-strict")["spec"]
        require(policy["mtls"]["mode"] == "STRICT" and policy["selector"]["matchLabels"] ==
                {"app": "rollout-demo"}, "Expected STRICT web policy")
        for host in ("demo-stable", "demo-canary"):
            rule = self.get("destinationrules.networking.istio.io", host)["spec"]
            require(rule["host"] == host + ".rollout-lab.svc.cluster.local" and
                    rule["trafficPolicy"]["tls"]["mode"] == "ISTIO_MUTUAL", "Wrong outbound policy")
        clients = self.get("pods", "-l", "app=rollout-lab-client")["items"]
        injected = []
        for pod in clients:
            if pod["metadata"]["name"] == "plaintext":
                continue
            states = pod["status"]
            proxies = states.get("containerStatuses", []) + states.get("initContainerStatuses", [])
            require(pod["spec"]["serviceAccountName"] == "demo-load" and
                    any(c["name"] == "istio-proxy" and c["ready"] for c in proxies), "Client outside mesh")
            injected.append(pod["metadata"]["name"])
        require(len(injected) == 10, "Expected ten mesh clients")
        self.save("mesh-policy.json", dict(peer=policy, clients=sorted(injected), tls="ISTIO_MUTUAL"))
        print("Verified initial v1, STRICT policy and ten injected clients")

    def paused_route(self, candidate, weight):
        doc = self.rollout(candidate)
        status = doc["status"]
        require(status.get("currentStepIndex") == 3 * argo.WEIGHTS.index(weight) + 2 and
                any(p["reason"] == "CanaryPauseStep" for p in status.get("pauseConditions", [])),
                f"Waiting for {candidate} at {weight}%: {status}")
        stable = self.read("argo-v1.json" if candidate == "v2" else "argo-v2.json")["status"]["stableRS"]
        require(status["stableRS"] == stable != status["currentPodHash"], "Stable revision changed")
        if candidate == "v3":
            self.save("argo-candidate.json", doc)
        return self.route(weight, stable, status["currentPodHash"])

    def sample_stage(self, candidate, weight, seconds):
        stable = "v1" if candidate == "v2" else "v2"
        versions = {stable, candidate} if weight else {stable}
        active = {candidate} if weight == 100 else versions

        def route():
            if weight:
                return self.paused_route(candidate, weight)
            return self.route(0, self.read("argo-v2.json")["status"]["stableRS"])

        first = wait(route, 110)
        print(f"Istio {candidate} at {weight}%: {first}")
        time.sleep(5)
        before = mesh_tls.sample(self.config, self.image, versions)
        require(all(sum(p["version"] == v for p in before["pods"]) == 2 for v in versions),
                "Expected two replicas per revision")
        start = time.monotonic_ns() // 1000
        time.sleep(seconds)
        end = time.monotonic_ns() // 1000
        after = mesh_tls.sample(self.config, self.image, versions)
        last = route()
        require(first["selectors"] == last["selectors"], "Route changed while measuring")
        def routed(snapshot):
            return dict(snapshot, pods=[p for p in snapshot["pods"] if p["version"] in active])
        delta = mesh_tls.compare(routed(before), routed(after), active)
        total = 'sum(rate(rollout_requests_total{job="rollout"}[20s]))'
        ratio = ('100 * sum(rate(rollout_requests_total{job="rollout",version="' +
                 candidate + '"}[20s])) / ' + total)
        rps, percent = self.api.scalar(total), self.api.scalar(ratio)
        require(4750 <= rps <= 5250 and abs(weight - percent) <= 2,
                f"Prometheus observed {rps} rps, {percent}% {candidate}")
        with (self.folder / "live.jsonl").open("a") as out:
            print(json.dumps(dict(candidate=candidate, weight=weight, rps=rps, percent=percent)), file=out)
        stages = self.read("stages.json") if (self.folder / "stages.json").exists() else []
        stages.append(dict(candidate=candidate, weight=weight, start_us=start, end_us=end,
                           first=first, last=last, mtls=delta))
        self.save(f"mesh-tls-{len(stages)}.json", dict(before=before, after=after))
        self.save("stages.json", stages)
        print(f"Observed {percent:.3f}% {candidate}, {rps:.1f} rps, {delta}")

    def promote(self):
        for weight in argo.WEIGHTS:
            self.sample_stage("v2", weight, 36)
        wait(lambda: self.stable("v2", "argo-v2.json"), 100)

    def aborted(self):
        doc = self.rollout("v3")
        patch = rollback_patch(doc, self.read("argo-v2.json"), self.image)
        route = self.route(0, doc["status"]["stableRS"])
        if not (self.folder / "mesh-rollback.json").exists():
            self.save("mesh-rollback.json", route)
            print("Argo restored 100% v2 before desired-state reconciliation")
        pods.validate_promotion(*self.snapshot(), self.image + ":v2", 2)
        return doc, patch

    def reject(self):
        self.sample_stage("v3", 5, 23)
        doc, _ = wait(self.aborted, 85)
        self.save("argo-aborted.json", doc)
        items = self.get("analysisruns.argoproj.io")["items"]
        self.save("argo-runs.json", items)
        audit = argo.audit_runs(items, self.read("argo-v2.json"), doc, mesh=True)
        self.save("argo-analysis.json", audit)
        print("Argo health decision", audit["background"])

    def reconcile(self):
        doc, patch = self.aborted()
        require(doc["metadata"]["generation"] == self.read("argo-aborted.json")["metadata"]["generation"],
                "Generation changed after abort")
        # No VirtualService writes. The lab owns the Rollout's desired image.
        subprocess.run(["kubectl", "--kubeconfig", self.config, "--context", "kind-" + self.image,
                        "-n", "rollout-lab", "patch", "rollouts.argoproj.io", "demo",
                        "--type=json", "-p", json.dumps(patch)], check=True, timeout=15)

    def recovered(self):
        doc = wait(lambda: self.stable("v2", "argo-restored.json"), 60)
        require(doc["status"]["stableRS"] == self.read("argo-v2.json")["status"]["stableRS"],
                "Recovered the wrong revision")

    def verify(self):
        stages, traffic = self.read("stages.json"), self.read("traffic.json")
        require(traffic["status"] == "passed" and len(stages) == len(traffic["stages"]) == 6,
                "Incomplete traffic evidence")
        probes = [json.loads(s) for s in (self.folder / "probes.jsonl").read_text().splitlines()]
        failures = [p for p in probes if p["cycle"] == 1 and p["v3_failure"] and p["status"] == 503]
        route = self.read("mesh-rollback.json")
        count = self.read("argo-analysis.json")["background"]["v3"]["final_failures"]
        require(len(failures) >= count >= 175 and failures[174]["time_ms"] <= route["observed_ms"]
                and probes[-1]["version"] == "v2" and probes[-1]["ok"], "Missing health probe history")
        for s, t in zip(stages, traffic["stages"]):
            observed = s["mtls"]["by_version"].get(t["candidate"], 0) / s["mtls"]["requests"]
            require(abs(observed * 100 - t[t["candidate"] + "_percent"]) < 1 and
                    s["mtls"]["requests"] >= .9 * t["requests"], "Proxy and client traffic disagree")
        result = dict(status="passed", probes_503=len(failures), failure_measurement=count,
                      route_restored_ms=route["observed_ms"], stable=self.read("argo-restored.json")["status"]["stableRS"],
                      mtls_requests=sum(s["mtls"]["requests"] for s in stages),
                      plaintext_rejections=sum(s["mtls"]["plaintext_rejections"] for s in stages))
        self.save("mesh-report.json", result)
        print("PASS: Istio verified weighted routing, automatic rollback and strict mTLS", result)


wait = argo.wait_for

if __name__ == "__main__":
    action = sys.argv[1]
    obs = Mesh(*sys.argv[2:])
    if action == "canary":
        wait(lambda: obs.paused_route("v3", 5), 70)
    elif action == "recovery":
        obs.recovered()
        obs.sample_stage("v3", 0, 25)
    elif action == "final":
        obs.recovered()
    elif action in ("initial", "promote", "reject", "reconcile", "verify"):
        getattr(obs, action)()
    else:
        raise SystemExit("Unknown mesh action")
