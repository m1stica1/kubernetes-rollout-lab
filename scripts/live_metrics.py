"""Translate the live client streams and sampler CSVs into Prometheus snapshots."""
from bisect import bisect_left
from collections import Counter
import csv
import json
from pathlib import Path
import sys
import time

if __package__:
    from .analyze_soak import CLIENTS, EXPECTED, MESH_EXPECTED, SECOND, SECONDS, valid
else:
    from analyze_soak import CLIENTS, EXPECTED, MESH_EXPECTED, SECOND, SECONDS, valid

BUCKETS_US = (50, 100, 150, 200, 250, 300, 350, 400, 450, 500, 600, 700, 800,
              900, 1000, 1200, 1500, 2000, 3000, 5000, 10000, 25000, 50000,
              100000, 250000, 500000, 1000000)
ROLES = ("web", "clients", "prometheus", "grafana", "exporter")
PHASES = ("v1", "promote", "drain", "v2", "rejected", "rollback", "restored", "reset")
ORDER = {phase: i for i, phase in enumerate(EXPECTED)}


def complete_lines(source):
    """Preserve a partial final line across reads while kubectl is still writing."""
    while True:
        chunk = source.read(256 * 1024)
        boundary = chunk.rfind(b"\n") + 1
        if boundary != len(chunk):
            source.seek(boundary - len(chunk), 1)
        if not boundary:
            return
        yield from chunk[:boundary].splitlines()


def latest(path):
    if not path.exists():
        return {}
    with path.open(encoding="utf-8") as source:
        rows = [r for r in csv.DictReader(source) if None not in r.values()]
    # A replacement Pod may lack its first CPU delta. Hold the most recent
    # measurement for up to two sampling intervals, never fill gaps with zero.
    recent = {}
    for row in rows[-3:]:
        if time.monotonic_ns() // 1000 - int(row["monotonic_us"]) <= 25 * SECOND:
            recent.update((k, v) for k, v in row.items() if v)
    return recent


class Metrics:
    def __init__(self, *, mesh=False):
        self.expected = MESH_EXPECTED if mesh else EXPECTED
        self.origins = {}
        self.finished = set()
        self.started = set()
        self.hist = Counter()
        self.counts = Counter()
        self.duration_us = 0
        self.phase = "startup"

    def update(self, client, row, start):
        if row["event"] == "phase":
            name = row["phase"]
            if name == "startup":
                self.origins[client] = row["origin_us"]
            elif name != "stop" and ORDER[name] > ORDER[self.phase]:
                self.phase = name
        elif row["event"] == "end":
            self.finished.add(client)
        elif row["event"] == "request":
            t = self.origins[client] + row["us"]
            if start <= t < start + SECONDS * SECOND:
                self.started.add(client)
                result = "ok" if valid(row, row["phase"], self.expected) else "error"
                self.counts[row["version"], result] += 1
                self.hist[bisect_left(BUCKETS_US, row["elapsed_us"])] += 1
                self.duration_us += row["elapsed_us"]

    def render(self, node, pods, capacity):
        lines = ["# TYPE rollout_requests_total counter"]
        for version in ("v1", "v2", "v3", "unknown"):
            for result in ("ok", "error"):
                value = self.counts[version, result]
                lines.append(f'rollout_requests_total{{version="{version}",result="{result}"}} {value}')
        name = "rollout_request_duration_seconds"
        lines.append(f"# TYPE {name} histogram")
        cumulative = 0
        for i, limit in enumerate([*(str(b / SECOND) for b in BUCKETS_US), "+Inf"]):
            cumulative += self.hist[i]
            lines.append(f'{name}_bucket{{le="{limit}"}} {cumulative}')
        lines.extend([f"{name}_sum {self.duration_us / SECOND}", f"{name}_count {cumulative}"])
        cycle, phase = ("1", "v1") if self.phase == "startup" else self.phase.split("-", 1)
        lines.extend([f"rollout_cycle {cycle}", f"rollout_clients {len(self.started)}",
                      f"rollout_snapshot_timestamp_seconds {time.time():.3f}"])
        for p in PHASES:
            lines.append(f'rollout_phase{{phase="{p}"}} {int(p == phase)}')
        lines.append(f"rollout_node_conntrack_limit {capacity}")
        for key in ("node_cpu_cores", "node_memory_bytes", "conntrack_entries"):
            if node.get(key):
                metric = key if key.startswith("node_") else "node_" + key
                lines.append(f"rollout_{metric} {node[key]}")
        for role in ROLES:
            for field in ("cpu_cores", "memory_bytes"):
                value = pods.get(f"{role}_{field}")
                if value:
                    lines.append(f'rollout_pod_{field}{{role="{role}"}} {value}')
        return "\n".join(lines) + "\n"


def stream(folder, capacity, stop, *, mesh=False):
    metrics = Metrics(mesh=mesh)
    clients = {}
    window = folder / "window-us.txt"
    start = None
    wall_start = None
    try:
        while True:
            if start is None and window.exists():
                raw = window.read_text().strip()
                if raw:
                    start = int(raw)
            if start is not None:
                for client in CLIENTS:
                    if client not in clients:
                        clients[client] = (folder / f"{client}.jsonl").open("rb")
                    for line in complete_lines(clients[client]):
                        metrics.update(client, json.loads(line), start)
            payload = metrics.render(latest(folder / "resources.csv"), latest(folder / "pods.csv"), capacity)
            active = start is not None and time.monotonic_ns() // 1000 < start + SECONDS * SECOND
            payload += f"rollout_window_active {int(active)}\n"
            # The runner writes both clocks once. Never expose a moving start timestamp.
            if wall_start is None and (folder / "start-ms.txt").is_file():
                stamp = (folder / "start-ms.txt").read_text().strip()
                if stamp:
                    wall_start = int(stamp) / 1000
            if wall_start is not None:
                payload += f"rollout_slo_start_seconds {wall_start:.3f}\n"
            print(json.dumps(payload), flush=True)
            if stop.exists() or len(metrics.finished) == len(CLIENTS):
                return
            time.sleep(0.2)
    finally:
        for reader in clients.values():
            reader.close()


if __name__ == "__main__":
    if len(sys.argv) < 4 or sys.argv[4:] not in ([], ["--mesh"]):
        raise SystemExit("Usage: live_metrics.py FOLDER CAPACITY STOP_FILE [--mesh]")
    stream(Path(sys.argv[1]), int(sys.argv[2]), Path(sys.argv[3]), mesh=bool(sys.argv[4:]))
