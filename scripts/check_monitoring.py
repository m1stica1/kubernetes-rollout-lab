"""Verify provisioned Grafana dashboards and replay their queries through Grafana."""
import csv
import json
import math
from pathlib import Path
import statistics
import sys
import time
from urllib.parse import urlencode
from urllib.request import urlopen

SOURCE = "rollout-prom"
DASHBOARDS = Path(__file__).resolve().parents[1] / "monitoring" / "dashboards"
WINDOW = 600


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


class Grafana:
    def __init__(self, port):
        self.base = f"http://127.0.0.1:{port}/api"

    def get(self, path):
        with urlopen(self.base + path, timeout=6) as response:
            return json.load(response)

    def prom(self, expr, **params):
        method = "query_range" if "start" in params else "query"
        query = urlencode({"query": expr, **params})
        reply = self.get(f"/datasources/proxy/uid/{SOURCE}/api/v1/{method}?{query}")
        require(reply["status"] == "success", f"Prometheus rejected {expr}")
        return reply["data"]["result"]

    def scalar(self, expr):
        result = self.prom(expr)
        require(len(result) == 1, f"Expected a single series for {expr}")
        value = float(result[0]["value"][1])
        require(math.isfinite(value), f"Invalid value for {expr}")
        return value

    def dashboards(self):
        queries = []
        for name in ("service", "resources", "slo"):
            config = json.loads((DASHBOARDS / f"{name}.json").read_text(encoding="utf-8"))
            uid = config["uid"]
            live = self.get(f"/dashboards/uid/{uid}")["dashboard"]
            panels = {p["id"]: p for p in live["panels"]}
            require(len(panels) == len(config["panels"]), f"{uid}: missing dashboard panels")
            for panel in config["panels"]:
                actual = panels[panel["id"]]
                require(actual["datasource"]["uid"] == SOURCE, "Unexpected Grafana data source")
                exprs = [t["expr"] for t in actual["targets"]]
                require(exprs == [t["expr"] for t in panel["targets"]], "Dashboard query drift")
                for target in actual["targets"]:
                    queries.append((uid, panel["title"], target["refId"], target["expr"]))
        return queries


def ready(api):
    deadline = time.monotonic() + 75
    while True:
        try:
            queries = api.dashboards()
            require(api.scalar('up{job="rollout"}') == 1, "Scrape target not up")
            require(api.scalar("time() - rollout_snapshot_timestamp_seconds") < 6, "Stale exporter")
            print(f"PASS: three Grafana dashboards provisioned, {len(queries)} queries, Prometheus scraping")
            return
        except (OSError, ValueError, KeyError) as error:
            if time.monotonic() >= deadline:
                raise RuntimeError("Monitoring startup failed") from error
            time.sleep(2)


def live(api, folder, cycle):
    # Check telemetry while v3 is still rejected, before executing the rollback.
    values = {name: api.scalar(expr) for name, expr in {
        "cycle": "max(rollout_cycle)", "rejected": 'max(rollout_phase{phase="rejected"})',
        "up": 'min(up{job="rollout"})', "clients": "max(rollout_clients)",
        "rps": 'sum(rate(rollout_requests_total{job="rollout"}[20s]))',
        "errors": 'sum(rollout_requests_total{job="rollout",result="error"})',
        "v3": 'sum(rollout_requests_total{job="rollout",version="v3"})',
        "p95_ms": '1000 * histogram_quantile(0.95, sum by (le) (rate(rollout_request_duration_seconds_bucket{job="rollout"}[20s])))',
        "cores": "max(rollout_node_cpu_cores)", "bytes": "max(rollout_node_memory_bytes)",
        "age": "time() - max(rollout_snapshot_timestamp_seconds)",
    }.items()}
    with (folder / "live.jsonl").open("a", encoding="utf-8") as output:
        print(json.dumps(values), file=output)
    require(values["up"] == values["rejected"] == 1 and values["clients"] == 10 and
            values["cycle"] == cycle and values["age"] < 6, "Monitoring coverage lost")
    require(values["rps"] >= 4750 and min(values[k] for k in ("p95_ms", "cores", "bytes")) > 0,
            "Missing rate, latency or resource measurements")
    # Keep collecting if the app failed. The full analysis enforces zero errors.
    print(f"Live Grafana check during v3 rejection {cycle}: {values['rps']:.2f} rps, "
          f"{values['p95_ms']:.3f} ms p95, {values['errors']:.0f} errors")


def compare(api, report):
    expected = report["overall"]
    counters = {v: api.scalar(f'sum(rollout_requests_total{{job="rollout",version="{v}"}})')
                for v in ("v1", "v2", "v3", "unknown")}
    errors = api.scalar('sum(rollout_requests_total{job="rollout",result="error"})')
    count = api.scalar('sum(rollout_request_duration_seconds_count{job="rollout"})')
    require(sum(counters.values()) == count == expected["requests"], "Request count mismatch")
    require(errors == expected["errors"] == 0, "Prometheus detected Service errors")
    for v, value in counters.items():
        require(value == expected["versions"].get(v, 0), f"Version count mismatch for {v}")
    # Exact nearest ranks must lie in the same buckets as the observed histogram.
    buckets = sorted((float(s["metric"]["le"]), int(s["value"][1]))
                     for s in api.prom('rollout_request_duration_seconds_bucket{job="rollout"}'))
    require(buckets and buckets[-1] == (math.inf, count), "Missing histogram observations")
    estimates = {}
    for p in (50, 95, 99):
        rank = math.ceil(count * p / 100)
        exact = expected[f"p{p}_us"] / 1e6
        lower = 0
        for upper, n in buckets:
            if n >= rank:
                require(lower < exact <= upper, f"p{p} outside observed histogram bucket")
                break
            lower = upper
        estimates[f"p{p}_ms"] = api.scalar(
            f'1000 * histogram_quantile({p / 100}, sum by (le) (rollout_request_duration_seconds_bucket{{job="rollout"}}))')
    return dict(versions=counters, requests=count, errors=errors, histogram_ms=estimates)


def verify(api, folder, *, canary=False, mesh=False):
    report = json.loads((folder / "soak.json").read_text())
    require(report["status"] == "passed", "Soak did not pass")
    live_checks = [json.loads(s) for s in (folder / "live.jsonl").read_text().splitlines()]
    if mesh:
        require([r["weight"] for r in live_checks] == [5, 25, 50, 100, 5, 0], "Incomplete Istio checks")
    elif canary:
        require([r["weight"] for r in live_checks] == [5, 25, 50, 100], "Incomplete canary checks")
    else:
        require([s["cycle"] for s in live_checks] == [1, 2, 3, 4, 5], "Incomplete live checks")
    start = int((folder / "start-ms.txt").read_text()) / 1000
    data = compare(api, report)
    queries = api.dashboards()
    stats = []
    # Leave 20 seconds for the rate windows. Also check the raw 2 s scrape
    # coverage across the full 600 seconds, including the first 20 seconds.
    health = api.prom('up{job="rollout"}[600s]', time=start + WINDOW)
    require(len(health) == 1, "Expected one exporter target")
    samples = health[0]["values"]
    stamps = [start, *(s[0] for s in samples), start + WINDOW]
    gap = max(b-a for a, b in zip(stamps, stamps[1:]))
    require(len(samples) >= 295 and gap <= 5 and all(float(v) == 1 for _, v in samples),
            "Prometheus scrape coverage incomplete")
    with (folder / "panels.csv").open("w", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        writer.writerow(["dashboard", "panel", "ref", "epoch_s", "value"])
        for uid, panel, ref, expr in queries:
            series = api.prom(expr, start=start+20, end=start+WINDOW, step=5)
            require(len(series) == 1, f"{panel} {ref}: expected one data series")
            values = []
            for t, value in series[0]["values"]:
                require(math.isfinite(float(value)), f"{panel} {ref}: non-finite value")
                values.append(float(value))
                writer.writerow([uid, panel, ref, t, value])
            require(len(values) >= 105, f"{panel} {ref}: insufficient observations")
            stats.append(dict(uid=uid, panel=panel, ref=ref, samples=len(values),
                              minimum=min(values), maximum=max(values), mean=statistics.mean(values)))
    panels = len(set((x[0], x[1]) for x in queries))
    data.update(start_ms=round(start*1000), panels=panels, targets=len(queries), samples=len(samples),
                max_scrape_gap_s=gap, live=live_checks, stats=stats)
    (folder / "monitoring.json").write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    print(f"PASS: Grafana verified {panels} panels, {len(queries)} queries and {len(samples)} scrapes")
    print(f"PASS: Prometheus matched {data['requests']:.0f} requests and all three latency buckets")


if __name__ == "__main__":
    mode, port, path = sys.argv[1:4]
    api = Grafana(int(port))
    if mode == "ready":
        ready(api)
    elif mode == "live":
        live(api, Path(path), int(sys.argv[4]))
    elif mode in ("verify", "canary", "istio"):
        verify(api, Path(path), canary=mode == "canary", mesh=mode == "istio")
    else:
        raise SystemExit("Expected ready, live, canary, istio or verify")
