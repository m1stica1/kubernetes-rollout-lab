# Canary delivery with Argo Rollouts

The canary scenario runs one successful release and one deliberately unhealthy release under a continuous 600-second load. Ten Pods send 500 requests/s each to the same ClusterIP. Every attempt opens a new connection, calls `GET /version` and records the status, parsed version, duration and monotonic start time.

```mermaid
flowchart LR
    C["10 clients · 5,000 requests/s"] --> S["demo ClusterIP"]
    S --> A["v1 · 19 → 15 → 10 → 0"]
    S --> B["v2 · 1 → 5 → 10 → 20"]
    C -. "observed responses" .-> E["Metrics exporter"]
    E --> P["Prometheus · 2 s scrapes"]
    P --> G["Grafana"]
    P --> I["Inline AnalysisRun per step"]
    I --> R["Argo Rollouts"]
    R --> A
    R --> B
    R --> X["v3 · unready"]
    X -. "direct HTTP 503 probes" .-> E
    P --> H["Background AnalysisRun"]
    H -->|"abort v3"| R
```

## How traffic moves

The [Rollout and two AnalysisTemplates](../manifests/canary.yaml) run in `rollout-lab`. The [installer](../scripts/canary.sh) verifies the upstream [v1.11.0 manifest](https://github.com/argoproj/argo-rollouts/releases/tag/v1.11.0) by SHA-256 and pins the controller image by digest. The controller runs in its own namespace with the upstream cluster permissions inside a disposable kind cluster. The app and client Pods have no mounted Kubernetes API token.

Argo's [basic canary strategy](https://argo-rollouts.readthedocs.io/en/stable/features/canary/) changes the number of Pods in each ReplicaSet. With 20 replicas, the four weights correspond to whole Pods. The app requests 35 millicores per Pod, keeping the aggregate CPU request at 700 millicores. During a transition up to five extra Pods can start, and `maxUnavailable` is zero. Actual request shares vary because the Service chooses a ready backend for each new connection. Persistent sessions, a service mesh or a multi-node cluster could yield different results.

1. The runner waits for 20 ready v1 endpoints and ten active clients. It starts the measurement clock and submits the v2 image.
2. Argo sets each weight, pauses for 65 seconds, then runs a blocking [Prometheus analysis](https://argo-rollouts.readthedocs.io/en/stable/analysis/prometheus/). The 100% step also requires a successful analysis before Argo records v2 as stable.
3. During each pause, the [observer](../scripts/argo_canary.py) verifies the step and the Pod UIDs and IPs behind the ready EndpointSlice addresses. It allows six seconds for routing to settle, records a 36-second window, checks the endpoints again and queries the Grafana data source. The [client replay](../scripts/analyze_canary.py) measures each split independently. All transitions remain in the full 600-second availability and latency totals.
4. After v2 is stable, the runner submits v3. Its readiness probe fails. The runner confirms the v3 Pod is running, receives its HTTP 503 directly and checks that all 20 ready endpoints still serve v2. It points the independent release sampler at that Pod.
5. The background analysis queries Prometheus every five seconds. At least five confirmed unhealthy v3 responses cause a failed measurement. Argo aborts the rollout, removes v3 from the active replicas and keeps v2 stable. The observer checks `RolloutAborted`, the failed AnalysisRun and its value, the original v2 hash, v3 removal and all 20 ready v2 endpoints. A timeout or query error cannot pass the test.

An aborted Rollout reports `Degraded` with v3 still in the desired template. The stable ReplicaSet continues serving v2. A persistent environment would also need to reconcile the desired image in source control. The separate [Deployment burn-rate rollback](automatic-rollback.md) remains available through the default soak scenario. Only Argo controls promotion and abort in this scenario.

## Acceptance criteria

Each inline analysis collects three samples of every metric, ten seconds apart. Each query covers the last 20 seconds of client measurements. An empty result, invalid value or failed threshold prevents a successful gate. The observer also checks the AnalysisRun owner, revision, step index, argument, provider and recorded measurements.

| Signal | Required for promotion |
| --- | --- |
| Throughput | 4,750–5,250 requests/s, ten clients, exporter up, active window and snapshot younger than 6 s |
| Correct responses | At least 99.9% across the Service and separately for v2 |
| Latency | At least 99% of attempts within 10 ms |
| Share of v2 responses | Within 2 percentage points of each mixed target, exactly 100% at the final gate |

The independent replay is stricter. Each sampled share must be within **one percentage point** of its target, with no v1 responses at 100%. Each sampled window and the entire run must sustain 5,000 requests/s within 1%. The replay checks every sequence number and phase, rejects any incorrect response or timeout and enforces the [Service objectives](slo.md). The [isolated alert drill](alertmanager.md) and direct health probes are excluded from the load counters.

## Verified run

[Soak #7](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53213174404) ran [revision `5826b8a`](https://github.com/m1stica1/kubernetes-rollout-lab/commit/5826b8a041adaf333ec144fb92fc61a769bb0ede) in a single-node kind 0.33.0 cluster with Kubernetes 1.37.0. All **60 inline measurements** passed across four AnalysisRuns. Each row describes a separate 36-second sample during the corresponding pause. The Prometheus ranges cover the three later gate evaluations.

| Target v2 | v2 endpoints | Client v2 share | v1 / v2 requests | Requests/s | Client p99 | Gate share range |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 5% | 1/20 | 5.0406% | 170,927 / 9,073 | 4999.988 | 1.038 ms | 4.961–4.975% |
| 25% | 5/20 | 25.0132% | 134,977 / 45,024 | 5000.017 | 0.932 ms | 24.776–25.088% |
| 50% | 10/20 | 50.1622% | 89,708 / 90,292 | 4999.989 | 1.211 ms | 49.883–49.997% |
| 100% | 20/20 | 100.0000% | 0 / 180,000 | 4999.987 | 1.061 ms | 100% |

Over the full **600 seconds**, the clients recorded **2,998,895 valid responses and zero errors**. The target was 5,000 requests/s. The observed mean was **4,998.158 requests/s**, 0.037% below target. One-second counts ranged from 4,470 to 5,156, with the lowest count in second 282 during promotion. The longest interval between request starts was 4.565 ms. The replay checked another 2,749 requests outside the measurement window separately.

Client latency was **0.204 ms p50, 0.657 ms p95 and 2.542 ms p99**. Of the measured attempts, 2,691 exceeded 10 ms. The latency SLI was 99.910267% against a 99% objective. All 2,998 allowed availability misses and 27,297 of 29,988 allowed latency misses remained. Prometheus matched the client totals, including the version counts and latency buckets. Grafana verified 58 queries across 27 panels and 300 scrapes.

The v2 background analysis completed successfully with 73 measurements. During the next release, the failed v3 background measurement reported **31 confirmed HTTP 503 probes** against a threshold of five. Argo recorded `RolloutAborted` and preserved the v2 ReplicaSet. All **83,524 Service requests** in the 16.706-second rejection phase and the next 1,008,973 requests returned healthy v2. The 58 direct 503 observations in the sampler log include probes while v3 was being removed.

![Grafana service dashboard showing v1 traffic in cyan, v2 in purple, and zero Service errors](../evidence/canary-53213174404-service.png)

The dashboard shows rolling estimates. The full-window percentiles above come from individual client records. See the [measurements, AnalysisRun names, abort condition and artifact digests](../evidence/canary-53213174404.json).

## Reproduce

Select **Run workflow** in [Kubernetes soak test](https://github.com/m1stica1/kubernetes-rollout-lab/actions/workflows/soak.yml) and choose **canary**. On a [compatible Linux Docker host](../README.md#quick-start) with `curl` and `sha256sum`, run the same scenario locally.

```bash
LOAD_DIR=artifacts/canary bash scripts/rollout.sh --canary
```

Use a fresh output directory. The script creates its own cluster and kubeconfig and removes them on exit. To replay a GitHub run, extract `soak-results` and all three `soak-clients-*` archives into one empty directory within 14 days. From the tested revision, run the following commands.

```bash
cp artifacts/canary/traffic.json artifacts/canary/expected-traffic.json
cp artifacts/canary/soak.json artifacts/canary/expected-soak.json
python3 scripts/analyze_canary.py artifacts/canary
diff -u artifacts/canary/expected-traffic.json artifacts/canary/traffic.json
diff -u artifacts/canary/expected-soak.json artifacts/canary/soak.json
```

| Evidence | Contents |
| --- | --- |
| `argo-v1.json`, `argo-v2.json`, `argo-candidate.json`, `argo-aborted.json` | Rollout state before and after each release |
| `argo-runs.json`, `argo-analysis.json` | Original AnalysisRuns and validated metric samples |
| `stages.json`, `live.jsonl`, `traffic.json` | Monotonic sample boundaries, endpoint counts, Prometheus observations and client results |
| `soak.json`, `seconds.csv`, `slo.json` | Full load, one-second counts and request budgets |
| `probes.jsonl`, `monitoring.json`, `alerts.json`, `rollout.log` | Independent health probes, dashboard checks, drill results and cleanup |
