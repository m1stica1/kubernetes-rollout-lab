"""Correlate destination Envoy counters with plaintext controls on the same Pods."""
from collections import Counter
from http.client import HTTPConnection
from ipaddress import ip_address, ip_network
import json
from pathlib import Path
import re
import socket
import subprocess
import sys
import time

PRINCIPAL = "spiffe://cluster.local/ns/rollout-lab/sa/"
LOAD = PRINCIPAL + "demo-load"
WEB = PRINCIPAL + "demo-web"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def targets(items, image, versions):
    """Use only the web Pods in this private, IPv4 kind lab."""
    require(versions and set(versions) <= {"v1", "v2", "v3"}, "Invalid versions")
    result = []
    for pod in items:
        meta, spec, status = pod["metadata"], pod["spec"], pod["status"]
        labels = meta["labels"]
        version = labels.get("version")
        if version not in versions or meta.get("deletionTimestamp"):
            continue
        ip = ip_address(status["podIP"])
        containers = spec["containers"] + spec.get("initContainers", [])
        images = {c["name"]: c["image"] for c in containers}
        states = status.get("containerStatuses", []) + status.get("initContainerStatuses", [])
        ready = {c["name"] for c in states if c.get("ready") and "running" in c["state"]}
        require(meta["namespace"] == "rollout-lab" and labels["app"] == "rollout-demo"
                and not spec.get("hostNetwork") and ip in ip_network("10.0.0.0/8")
                and spec["serviceAccountName"] == "demo-web"
                and images.get("web") == f"{image}:{version}" and {"web", "istio-proxy"} <= ready
                and any(c["type"] == "Ready" and c["status"] == "True" for c in status["conditions"]),
                f"Unverified mesh target {meta['name']}")
        result.append(dict(name=meta["name"], uid=meta["uid"], ip=str(ip), version=version))
    require({p["version"] for p in result} == set(versions), "Missing active version")
    return result


def plaintext(ip):
    # A refused connection, timeout or DNS problem does not prove enforcement.
    with socket.create_connection((ip, 8080), timeout=2) as conn:
        try:
            conn.sendall(b"GET /version HTTP/1.1\r\nHost: demo:8080\r\nConnection: close\r\n\r\n")
            require(conn.recv(1) == b"", "Plaintext received a response")
            return "eof"
        except (ConnectionResetError, BrokenPipeError):
            return "reset"


def counters(lines, version):
    """Destination reports carry the actual transport policy and peer identities."""
    counts = Counter()
    for line in lines:
        if not line.startswith("istio_requests_total{"):
            continue
        fields, value = line.split("}", 1)
        labels = dict(re.findall(r'(\w+)="([^"]*)"', fields))
        if labels.get("reporter") != "destination":
            continue
        n = float(value.split()[0])
        require(n.is_integer() and n >= 0, "Invalid request count")
        if not n:
            continue
        require(labels.get("connection_security_policy") == "mutual_tls" and
                labels.get("destination_principal") == WEB and labels.get("destination_version") == version,
                f"Unexpected destination security or identity: {fields}")
        source = labels.get("source_principal")
        require(source in (LOAD, PRINCIPAL + "demo-probe"), f"Unexpected source identity: {source}")
        counts[source, labels["response_code"]] += int(n)
    return [dict(source=src, destination=WEB, code=code, policy="mutual_tls", count=n)
            for (src, code), n in sorted(counts.items())]


def observe(pod):
    ip = pod["ip"]
    rejected = plaintext(ip)
    # Envoy exposes the Prometheus endpoint separately from the protected HTTP port.
    conn = HTTPConnection(ip, 15090, timeout=3)
    try:
        conn.request("GET", "/stats/prometheus")
        reply = conn.getresponse()
        require(reply.status == 200, "Envoy scrape failed")
        metrics = counters((line.decode() for line in reply), pod["version"])
    finally:
        conn.close()
    return dict(**pod, plaintext=rejected, destination_metrics=metrics)


def sample(config, image, versions):
    require(re.fullmatch(r"rollout-lab-[0-9a-f]{8}", image), "Expected lab cluster")
    cmd = ["kubectl", "--kubeconfig", str(config), "--context", "kind-" + image, "-n", "rollout-lab"]
    control = json.loads(subprocess.check_output([*cmd, "get", "pod/plaintext", "-o", "json"], timeout=8))
    spec = control["spec"]
    require(len(spec["containers"]) == 1 and not spec.get("initContainers") and
            spec["containers"][0]["name"] != "istio-proxy" and control["status"]["phase"] == "Running",
            "Expected a running control Pod without injection")
    items = json.loads(subprocess.check_output(
        [*cmd, "get", "pods", "-l", "app=rollout-demo", "-o", "json"], timeout=8))["items"]
    selected = targets(items, image, versions)
    # Send this module to the control Pod. It has no Kubernetes API client or credentials.
    raw = subprocess.check_output([*cmd, "exec", "-i", "pod/plaintext", "--", "python", "-",
                                   json.dumps(selected)], input=Path(__file__).read_bytes(), timeout=20)
    return dict(time_ms=time.time_ns() // 1_000_000, control_uid=control["metadata"]["uid"],
                pods=json.loads(raw))


def compare(before, after, versions):
    """Require live mTLS traffic on every selected Pod across both boundaries."""
    require(before["time_ms"] < after["time_ms"] and before["control_uid"] == after["control_uid"],
            "Mismatched control samples")

    def snapshot(rows):
        totals = {}
        for pod in rows:
            require(pod["plaintext"] in ("eof", "reset"), "Missing plaintext rejection")
            key = pod["uid"], pod["ip"], pod["version"]
            require(key not in totals, "Duplicate target")
            totals[key] = 0
            for metric in pod["destination_metrics"]:
                require(metric["policy"] == "mutual_tls" and metric["destination"] == WEB and
                        metric["source"] in (LOAD, PRINCIPAL + "demo-probe"), "Invalid peer or policy")
                if metric["source"] == LOAD and metric["code"] == "200":
                    totals[key] += metric["count"]
        return totals

    a, b = snapshot(before["pods"]), snapshot(after["pods"])
    require(a.keys() == b.keys() and {k[2] for k in a} == set(versions) and a, "Web targets changed")
    by_version = Counter()
    for key in a:
        require(b[key] > a[key], f"No new mTLS client responses from {key}")
        by_version[key[2]] += b[key] - a[key]
    return dict(by_version=dict(by_version), requests=sum(by_version.values()),
                plaintext_rejections=2 * len(a))


if __name__ == "__main__":
    # This entry point runs inside the control Pod via kubectl exec -i.
    print(json.dumps([observe(p) for p in json.loads(sys.argv[1])]))
