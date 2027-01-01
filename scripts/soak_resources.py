"""Sample the dedicated kind node's cgroup v2 counters every ten seconds.

The node includes the control plane, web Pods and clients. Memory includes
charged file cache. CPU is the mean number of cores used since the prior row.
"""
import csv
from pathlib import Path
import signal
import subprocess
import sys
from threading import Event
import time


READ_COUNTERS = """
cd /sys/fs/cgroup
cat memory.current
cat cpu.stat
if [ -r /proc/sys/net/netfilter/nf_conntrack_count ]; then
    echo "conntrack $(cat /proc/sys/net/netfilter/nf_conntrack_count)"
fi
"""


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
    try:
        record(sys.argv[1], Path(sys.argv[2]), stopped)
    except (OSError, subprocess.SubprocessError, KeyError, ValueError) as exc:
        print(f"Optional node sampling stopped ({exc})", file=sys.stderr)
