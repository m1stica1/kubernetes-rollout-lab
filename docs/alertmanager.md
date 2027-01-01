# Alertmanager during a rollout

The [soak workflow](../.github/workflows/soak.yml) deploys [Alertmanager](../monitoring/alertmanager.yaml) alongside Prometheus and Grafana. The same three baseline [Prometheus rules](../monitoring/manifests.yaml) evaluate two independent streams every two seconds. A failed readiness probe on a new Pod is expected here. Application health is measured at the Service, using the responses received by the ten clients.

```mermaid
flowchart LR
    S["Service · 5,000 requests/s"] -->|"client outcomes"| E["Exporter · rollout"]
    F["Isolated HTTP fixture · 10 probes/s"] -->|"loopback replies"| D["Drill exporter · rollout-drill"]
    E --> P["Prometheus · rules by job"]
    D --> P
    P -->|"firing and resolved"| A["Alertmanager · 9093"]
    A -->|"POST /alerts"| W["Internal webhook · 9094"]
    W --> V["Soak verification"]
    P -->|"firing history via Grafana"| V
```

The [SLO guide](slo.md) covers four additional multi-window rules evaluated on both streams. These share the webhook and the same three fault windows.

During a soak, [candidate burn alerts](automatic-rollback.md) also reach the webhook. They are the only notifications that can authorize a Deployment change. Their ten deliveries are checked independently of the 16 drill deliveries.

## Rules and response

Each rule uses a rolling ten-second window. The hold time specifies how long the condition must stay true before Prometheus marks the alert as firing. These are short thresholds for a single-node kind experiment.

| Alert | Condition | Hold | Severity | First checks |
| --- | --- | ---: | --- | --- |
| `ApplicationUnavailable` | Zero successful requests per second, including zero traffic during the measured window | 6 s | Critical | Check client activity, ready endpoints, Pod readiness and the previous release |
| `HighErrorRate` | Failed requests exceed 1% with some successes remaining | 12 s | Warning | Review status codes, timeouts, JSON validation and returned versions |
| `HighLatency` | Estimated p95 exceeds 50 ms | 10 s | Warning | Compare client latency with CPU, working sets and connection tracking |

A total outage leaves the partial-error condition once its last successful response exits the window. The longer hold on partial errors avoids a second alarm on a sudden outage. A complete lack of traffic can also indicate a stopped load generator. Missing metrics require a separate check. The soak verifies scrape and rule coverage and fails if monitoring is incomplete.

Prometheus aggregates by `job`, keeping the client counters and histograms separate from the drill. The dashboards and exact Service count checks select `job="rollout"`. The [drill](../monitoring/drill.py) probes a loopback HTTP server in its own Pod. Its `job="rollout-drill"` series cannot change which web Pods receive Service traffic. Its resource usage is included in the node totals.

Alertmanager groups by alert name and job. It waits one second for a new group, checks changes every three seconds and repeats unchanged firing notifications after 30 minutes. The [in-cluster webhook](../monitoring/receiver.py) persists each event before acknowledging it. Both firing and resolved notifications go to `lab-webhook`. The ClusterIP Services are private to the disposable lab. There is no external recipient.

## Verified baseline run

[Soak #3](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53121396860) ran on a single kind node at [the tested revision](https://github.com/m1stica1/kubernetes-rollout-lab/commit/4310a9b0750f8be79900e8e1342a54392b8cc79f). In 600 seconds the Service returned the correct version and HTTP 200 on all 3,000,001 measured requests. Exact client latency was 0.168 ms at p50, 0.357 ms at p95 and 0.841 ms at p99. All 1,406,386 requests during v3 rejection and rollback returned v2. Each direct health probe of the five v3 Pods returned the expected HTTP 503.

There were no firing alerts for the measured Service. Prometheus completed 300 successful Service scrapes and 300 drill scrapes. All 38 queries across 17 Grafana panels returned data. The following results cover only the separate drill.

| Fault window | HTTP observations | Notification after onset | Notification after recovery | Webhook delay after Prometheus fired |
| --- | --- | ---: | ---: | ---: |
| 60–100 s | 400 × 503 | 16.780 s | 3.785 s | 1.011 s |
| 200–240 s | 40 × 500, 360 × 200 | 14.774 s | 7.781 s | 1.005 s |
| 340–380 s | 400 × 200, p95 81.192 ms | 12.773 s | 11.782 s | 1.004 s |

The first delay starts at the first faulty probe and includes rule evaluation, the hold and delivery. The recovery delay starts when the fixture resumes normal responses. The last column isolates the time from the Prometheus firing timestamp to the receiver. [Recorded events, timestamps and checksums](../evidence/alertmanager-53121396860.json).

## Reproduce the drill

Run [Kubernetes soak test](https://github.com/m1stica1/kubernetes-rollout-lab/actions/workflows/soak.yml) manually or follow the [local instructions](monitoring.md#inspect-locally). No external credentials are needed. The ordinary push and PR checks keep the shorter cold-start test.

The [runner](../scripts/rollout.sh) copies the common start timestamp to the drill Pod. At 60, 200 and 340 seconds the fixture starts a 40-second fault. It serves only HTTP 503, then one HTTP 500 per ten requests in the next window, then HTTP 200 after an 80 ms delay in the last window. Between windows it serves healthy replies. The test never sends synthetic alerts directly to the Alertmanager API.

The [verifier](../scripts/check_alerts.py) checks HTTP outcomes, the Prometheus `ALERTS` history and six baseline deliveries. The [SLO verifier](../scripts/check_slo.py) checks ten additional deliveries for five burn incidents. Each recovery must match the incident's fingerprint and start time. A late, missing, duplicate or misrouted webhook, a firing Service alert or insufficient rule samples fails CI. The `soak-results` artifact retains `drill.jsonl`, `notifications.jsonl` and `alerts.json` for 14 days.

For a retained cluster, set `LAB_KUBECONFIG` to its temporary kubeconfig path and run these commands from separate terminals. The UI shows current alerts. The notification log preserves resolved events as well.

```bash
kubectl --kubeconfig "$LAB_KUBECONFIG" -n rollout-lab port-forward --address 127.0.0.1 service/alertmanager 9093:9093
kubectl --kubeconfig "$LAB_KUBECONFIG" -n rollout-lab logs deployment/alert-receiver
```

Open [Alertmanager](http://127.0.0.1:9093/) on the same host. Follow the [cleanup instructions](monitoring.md#inspect-locally) when done.

## Offline rule checks

With PyYAML and `promtool` 3.17.0 on the path, run this from the repository root. The [five fixtures](../tests/alert-rules.test.yml) cover the measured job as well as the drill, including zero traffic, threshold equality and isolation. The test extracts the exact rules mounted in the cluster.

```bash
python3 - <<'PY'
from pathlib import Path
import shutil
import subprocess
import tempfile
import yaml

docs = yaml.safe_load_all(Path("monitoring/manifests.yaml").read_text())
rules = next(d["data"]["alerts.yml"] for d in docs if d["metadata"]["name"] == "prometheus-config")
with tempfile.TemporaryDirectory() as work:
    Path(work, "alerts.yml").write_text(rules)
    shutil.copy("tests/alert-rules.test.yml", work)
    subprocess.run(["promtool", "test", "rules", "alert-rules.test.yml"], cwd=work, check=True)
PY
```
