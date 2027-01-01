"""Sample kind node and optional kubelet Pod counters every ten seconds.

The node includes the control plane, web Pods and clients. Memory includes
charged file cache. CPU is the mean number of cores used since the prior row.
Pod memory is the working set, and Pod CPU uses kubelet nanocores or the
change in cumulative CPU time between samples of the same Pod UID.
"""
import csv
from datetime import datetime
import json
from pathlib import Path
import signal
import subprocess
import sys
from threading import Event, Thread
import time


READ_COUNTERS = """
cd /sys/fs/cgroup
cat memory.current
cat cpu.stat
if [ -r /proc/sys/net/netfilter/nf_conntrack_count ]; then
    echo "conntrack $(cat /proc/sys/net/netfilter/nf_conntrack_count)"
fi
"""

ROLES = {"web": "demo", "clients": "client", "prometheus": "prometheus",
         "grafana": "grafana", "exporter": "exporter"}
POD_FIELDS = ["monotonic_us", *(f"{role}_{metric}" for role in ROLES
                              for metric in ("cpu_cores", "memory_bytes"))]


def pod_totals(summary, previous, now):
    """Keep unknown measurements blank, including partial role totals."""
    groups = {role: [] for role in ROLES}
    current = {}
    for pod in summary["pods"]:
        ref = pod["podRef"]
        if ref["namespace"] != "rollout-lab":
            continue
        name = ref["name"]
        role = next((role for role, base in ROLES.items()
                     if name == base or name.startswith(base + "-")), None)
        if role is None:
            continue
        cpu = pod.get("cpu") or {}
        nanos = cpu.get("usageNanoCores")
        cores = nanos / 1e9 if nanos is not None else None
        spent = cpu.get("usageCoreNanoSeconds")
        if spent is not None:
            # Never mix kubelet wall time with the sampler's monotonic clock.
            identity = (ref["uid"], bool(cpu.get("time")))
            stamp = (datetime.fromisoformat(cpu["time"]).timestamp()
                     if cpu.get("time") else now / 1e6)
            current[identity] = (stamp, spent)
            if cores is None and identity in previous:
                before, old = previous[identity]
                if stamp > before and spent >= old:
                    cores = (spent - old) / ((stamp - before) * 1e9)
        memory = (pod.get("memory") or {}).get("workingSetBytes")
        groups[role].append((cores, memory))
    row = {"monotonic_us": now}
    for role, values in groups.items():
        if values and all(c is not None for c, _ in values):
            row[f"{role}_cpu_cores"] = round(sum(c for c, _ in values), 9)
        if values and all(m is not None for _, m in values):
            row[f"{role}_memory_bytes"] = sum(m for _, m in values)
    return row, current


def record_pods(node, folder, stop, config):
    if not node.endswith("-control-plane"):
        raise ValueError("expected a kind control-plane node")
    context = "kind-" + node.removesuffix("-control-plane")
    command = ["kubectl", "--kubeconfig", config, "--context", context, "--request-timeout=3s",
               "get", "--raw", f"/api/v1/nodes/{node}/proxy/stats/summary"]
    with (folder / "pods.csv").open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=POD_FIELDS)
        writer.writeheader()
        output.flush()
        previous = {}
        deadline = time.monotonic()
        while not stop.is_set():
            try:
                summary = json.loads(subprocess.check_output(command, timeout=4))
                row, previous = pod_totals(summary, previous, time.monotonic_ns() // 1000)
                writer.writerow(row)
                output.flush()
            except (OSError, subprocess.SubprocessError, KeyError, TypeError, ValueError) as exc:
                print(f"Pod counters unavailable ({type(exc).__name__}), retrying", file=sys.stderr)
            deadline += 10
            stop.wait(max(0, deadline - time.monotonic()))


def sample(node, previous):
    output = subprocess.check_output(
        ["docker", "exec", node, "sh", "-ec", READ_COUNTERS], text=True, timeout=4
    )
    now = time.monotonic_ns() // 1000
    memory, *lines = output.splitlines()
    counters = dict(line.split() for line in lines)
    usage = int(counters["usage_usec"])
    cores = None
    if previous:
        elapsed = now - previous[0]
        consumed = usage - previous[1]
        if elapsed > 0 and consumed >= 0:
            cores = round(consumed / elapsed, 4)
    flows = int(counters["conntrack"]) if "conntrack" in counters else None
    return now, usage, cores, int(memory), flows


def record(node, folder, stop):
    # A host cgroup namespace would give the wrong scope for these counters.
    mode = subprocess.check_output(
        ["docker", "inspect", "-f", "{{.HostConfig.CgroupnsMode}}", node], text=True, timeout=4
    ).strip()
    if mode != "private":
        raise ValueError("the node needs a private cgroup namespace for sampling")
    with (folder / "resources.csv").open("w", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        writer.writerow(["monotonic_us", "node_cpu_usage_us", "node_cpu_cores",
                         "node_memory_bytes", "conntrack_entries"])
        previous = None
        deadline = time.monotonic()
        while not stop.is_set():
            previous = sample(node, previous)
            writer.writerow(previous)
            output.flush()
            deadline += 10
            stop.wait(max(0, deadline - time.monotonic()))


if __name__ == "__main__":
    stopped = Event()
    signal.signal(signal.SIGTERM, lambda *_: stopped.set())
    node, folder = sys.argv[1], Path(sys.argv[2])
    if len(sys.argv) > 3:
        # A slow kubelet must not block node sampling. Each command is bounded
        # to four seconds, including the last one during shutdown.
        Thread(target=record_pods, args=(node, folder, stopped, sys.argv[3])).start()
    try:
        record(node, folder, stopped)
    except (OSError, subprocess.SubprocessError, KeyError, ValueError) as exc:
        print(f"Optional node sampling stopped ({exc})", file=sys.stderr)
