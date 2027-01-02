# Kubernetes Rollout Lab

[![GitHub Actions on main](https://github.com/m1stica1/kubernetes-rollout-lab/actions/workflows/checks.yml/badge.svg?branch=main)](https://github.com/m1stica1/kubernetes-rollout-lab/actions/workflows/checks.yml)

What happens when a new Pod starts but fails its readiness probe? This AI-assisted learning lab rolls out three releases in a local kind cluster. An in-cluster client compares the failing Pod’s health response with the version clients receive through the Service.

[Architecture](#architecture) · [Istio and mTLS](#istio-service-mesh) · [Argo canary](#canary-deployment) · [Continuous load](#continuous-load) · [Monitoring](#prometheus-and-grafana) · [Alerts](#alertmanager) · [SLOs](#slos-and-error-budgets) · [Auto rollback](#automatic-rollback) · [Ten-minute soak](#ten-minute-soak-test) · [Quick start](#quick-start) · [Verified results](#verified-results) · [Scope](#scope-and-limitations)

## Architecture

The diagram shows the Deployment scenario. The [canary architecture](docs/canary.md) uses Argo Rollouts with the same Service, clients and Prometheus metrics. The [Istio architecture](docs/istio.md) moves traffic control to Envoy and verifies workload mTLS.

<a name="design-decisions"></a>

```mermaid
flowchart LR
    C["Client Pod A"] -->|500 requests/s| S["ClusterIP Service · 5000 requests/s"]
    E["Client Pods B–J"] -->|9 × 500 requests/s| S
    S --> A["Ready v2 Pod"]
    S --> B["Ready v2 Pod"]
    C -.->|Direct GET /healthz| X["Unready v3 Pod · HTTP 503"]
    R["Rollout script"] -->|Restore v2| D["Deployment"]
    X -.->|Release probes| P["Prometheus"]
    P -->|CandidateFastBurn| W["Alertmanager webhook"]
    W -->|Soak only| R
    D --> A
    D --> B
    D --> X
```

<a name="repository-map"></a>

The [workload manifest](manifests/workload.yaml) gives the Deployment two replicas, `maxUnavailable: 0` and `maxSurge: 1`. Kubernetes can start a third Pod while both v2 replicas continue serving. The Service selector excludes all ten test clients.

- **Readiness.** Each [image](Dockerfile) contains a [release manifest](releases/). The [HTTP service](app.py) follows the health contract from [DevOps Release Lab](https://github.com/m1stica1/devops-release-lab). Version v3 deliberately returns HTTP 503 on `/healthz`. There is no liveness probe to restart it.
- **Routing.** The client [requests `/version` through the ClusterIP Service](scripts/check_service.py) and [checks v3 directly](scripts/probe_candidate.py) by Pod IP. These paths answer different questions about availability and candidate health.
- **Soak rollback.** [The controller](scripts/burn_rollback.py) requires a fresh candidate alert, matching live measurements and an unchanged deployment generation. The ten-minute test exercises this path five times.
- **Standard rollback.** In the shorter check Kubernetes reports the stalled rollout after a 45-second progress deadline. The [runner](scripts/rollout.sh) checks [Deployment status](scripts/check_state.py) and [Pod and EndpointSlice data](scripts/check_candidate.py) before explicitly running `kubectl rollout undo`. The Deployment controller does not initiate the rollback.

## Istio service mesh

[Soak #12](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53220516010) tested Argo Rollouts with **Istio 1.32.2** on a single ARM64 kind node. Two stable and two canary Pods served the release. Envoy shifted v2 traffic through **5% → 25% → 50% → 100%**. The client replay measured **4.885%, 25.006%, 50.057% and 100%** in the four steady windows.

![Traffic received by each version and the observed route rollback](evidence/istio-53220516010.svg)

The 600-second test recorded **3,000,001 requests at 5,000.002 requests/s**, zero incorrect responses and 4.764 ms p99. During the failure phase of the same run, v3 served 5.010% of requests while its deeper health check returned HTTP 503. Argo automatically restored 100% routing to v2. The last request served by v3 started 8.923 seconds after the observer saw zero weight. All 716,095 requests after verified recovery returned v2.

Destination Envoy samples confirmed **971,625 mTLS responses** and **40 rejected plaintext checks** on active backends. [Architecture and rollback timing](docs/istio.md) · [Measured results](evidence/istio-53220516010.json) · [Run the mesh test](docs/istio.md#how-to-run)

## Canary deployment

[Soak #7](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53213174404) verified an Argo Rollouts release from v1 to v2 under continuous load. The four target weights were **5% → 25% → 50% → 100%**. The clients measured **5.041% → 25.013% → 50.162% → 100%** v2 responses in separate 36-second windows. All four Prometheus analyses passed. Argo then aborted the unhealthy v3 release while all 20 ready endpoints continued serving v2.

The 600-second test targeted 5,000 requests/s and averaged **4,998.158 requests/s**. All **2,998,895 requests** returned the expected response. Client p95 was **0.657 ms** and p99 was **2.542 ms**.

[Architecture and gate thresholds](docs/canary.md) · [Measured splits](docs/canary.md#verified-run) · [Grafana capture](evidence/canary-53213174404-service.png) · [Evidence](evidence/canary-53213174404.json) · [Run and replay](docs/canary.md#reproduce)

## Continuous load

Ten [clients](scripts/continuous_load.py) target **5,000 requests per second** in total. In the Deployment and basic canary scenarios each Pod resolves the Service once, then sends 500 requests/s to `/version` over fresh TCP connections. Each request has a one-second deadline and no retries. Each client permits up to 640 requests in flight, records actual start times and recovers up to 50 ms of scheduling delays gradually.

Each Pod has its own IP and cycles through 50,000 source ports (4096–54095). At 500 requests/s per Pod, a source address and port pair repeats after 100 seconds. The clients use the range 54096–65535 for automatically allocated ports, keeping separate probes outside the load pool.

The first ready replica can receive the entire load before its peer joins the Service. At 500 requests/s with a 200m CPU limit, [run #15](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/52927958434) recorded 55 timeouts after v1 had already served a healthy response. Each web replica now has the same 1 CPU and 96 MiB limits as the [2,000 requests/s baseline](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/52935326650).

The [first 5,000 requests/s trial](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/52951421001) timed out before rollback. The [second trial](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/52952581441) stalled during v1. The web CPU request increased from 20m to 350m per replica to give the servers more scheduling weight alongside the ten clients. The CPU limit stayed at 1 per replica.

The [server](app.py) reads its immutable release manifest at startup. On Linux it handles complete GET requests immediately and delegates incomplete headers to eight workers. Within a single second, identical GETs can reuse an HTTP response rendered by that replica. Each new Pod has its own cache with at most 32 entries. The clients use nonblocking sockets, reuse parsing results only for identical response bytes and batch up to 32 completed log entries per write. In these scenarios every request opens a new connection and reads its own response. The mesh workload uses persistent HTTP/1.1 connections and the same per-request validation.

The runner limits [conntrack TIME_WAIT](https://docs.kernel.org/networking/nf_conntrack-sysctl.html) to 20 seconds inside the dedicated kind node's network namespace. At the target rate, 20 seconds represents roughly 100,000 closed connections. The job logs the original setting, table capacity and final count. The setting lasts until the temporary node is removed.

[Run #29](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/52954733106) returned correct responses but missed the rate threshold during promotion, endpoint drain and rollback. Each client now schedules nonblocking sockets on a single `select` loop. Time spent handling responses counts toward the next 2 ms interval. The client waits at least 1 ms between starts while recovering from delays. A stop marker prevents new starts and all outstanding requests complete or reach their original deadline before the final count is written.

The runner creates the namespace, Service and ten client Pods first. It waits for all clients to resolve the Service and confirm readiness, signals a common start, then checks that each client has made its first attempt before deploying v1. Traffic continues through the final image check after rollback. The direct v3 health probe and the four sets of 12 checks are separate from this stream.

| Phase | Expected Service response |
| --- | --- |
| Cold start | Record earlier attempts separately, including late successful replies and connections without an HTTP response. Any HTTP error fails the trial. |
| Initial deployment and v1 baseline | HTTP 200, healthy v1 |
| Rolling update | Healthy v1 or v2 while the replicas change |
| Endpoint transition (`drain`) | Track healthy v1 and v2 separately after Deployment completion. Require v2 traffic while the last v1 Pods retire. |
| Stable v2 and failed v3 | Healthy v2 only, including the wait for the progress deadline |
| Undo and recovery | Healthy v2 throughout rollback, v3 removal and the final routing check |

The runner sends phase changes over the existing `kubectl exec -i` connections and waits for all ten acknowledgements before changing the Deployment. This avoids starting ten extra processes on each transition. The [merge script](scripts/merge_load.py) checks each stream independently and aligns request starts on the single kind node's monotonic clock. Each phase begins at the earliest client marker. Recording ends at the last stop marker. The merged stream preserves each client's identity and sequence number. This method requires all ten Pods to share the same node clock.

New replicas must stay ready for two seconds. A five-second `preStop` delay lets terminating Pods finish serving while routing updates propagate. In [run #22](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/52934069907), 24 requests still reached v1 within 36 ms of the Deployment completion marker. The runner now records this transition as a separate phase. Stable v2 begins only after the old Pods have gone and the ready EndpointSlice addresses match two running v2 Pods by UID and IP. No request is discarded during the transition. A v1 response after this check fails the job.

The [analyzer](scripts/analyze_load.py) finds the first healthy v1 response by completion time. The measured interval starts when that request was sent. It includes that request and every later start, even if responses arrive out of order. Every measured request must return HTTP 200 and the expected JSON. Unexpected HTTP responses during cold start, missing requests or phases, and gaps over 250 ms between request starts also fail the job.

In [run #27](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/52953394919), all measured requests succeeded, but the 0.54-second rollback phase fell below the rate threshold. The runner now verifies the rollback through actual v3 Pod deletion and checks both v2 endpoints again before declaring recovery. It also logs the shorter `undo` and `rollout status` interval on the Linux runner's monotonic clock. The web process handles SIGTERM after the five-second drain so the kubelet can remove the Pod without waiting for a forced stop.

CI requires at least 4,750 requests/s combined and 475 requests/s per client (95% of target) over the whole run and from the first valid v1 onward. The same thresholds apply per phase, allowing one request at a phase boundary. The report calculates throughput from counts and elapsed time and p95 from individual latencies across all ten clients.

## Prometheus and Grafana

The [monitored soak #2](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53117434546) ran on a single kind node with **Prometheus 3.17.0** and **Grafana 13.4.1**. Over 600 seconds the clients started **3,000,000 requests at 5000.00 requests/s**. All returned HTTP 200 with the expected version. The raw client p95 was 0.307 ms and p99 was 0.743 ms.

- **[Rollout service](monitoring/dashboards/service.json)** tracks throughput, availability, errors, latency and the version that served each request. Only healthy v2 reached clients during the five v3 rejections and explicit rollbacks.
- **[Rollout resources](monitoring/dashboards/resources.json)** tracks CPU and memory for the node and five Pod groups, connection tracking, scrape health and snapshot age.

CI queried Grafana during every failed rollout and checked **38 queries across 17 panels** over the recorded interval. Prometheus completed 300 scrapes. Version counts, error counts and histogram observations matched the independent client replay. The full run and its measurements are separate from the regular rollout check.

[Setup and dashboard guide](docs/monitoring.md) · [Recorded measurements](evidence/monitoring-53117434546.json) · [Run the soak](https://github.com/m1stica1/kubernetes-rollout-lab/actions/workflows/soak.yml)

## Alertmanager

[Soak #3](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53121396860) verified the path from Prometheus rules through Alertmanager 0.35.1 to an internal webhook. The measured Service handled **3,000,001 requests at 5000.002 requests/s for 600 seconds**, with zero errors and **no firing Service alerts** across five failed v3 rollouts and successful rollbacks.

The same rules monitored an isolated HTTP fixture. A complete outage, partial errors and slow responses produced **three firing and three resolved notifications**. Each pair matched the corresponding Prometheus history. The drill traffic is excluded from Service measurements.

| Alert | Condition over 10 s | Hold | First delivery after fault | Recovery delivery after restoration |
| --- | --- | ---: | ---: | ---: |
| `ApplicationUnavailable` | No successful responses | 6 s | 16.780 s | 3.785 s |
| `HighErrorRate` | More than 1% failed with some successes | 12 s | 14.774 s | 7.781 s |
| `HighLatency` | p95 above 50 ms | 10 s | 12.773 s | 11.782 s |

[Alert rules and drill guide](docs/alertmanager.md) · [Notification evidence](evidence/alertmanager-53121396860.json) · [Run the soak](https://github.com/m1stica1/kubernetes-rollout-lab/actions/workflows/soak.yml)

## SLOs and error budgets

[Soak #5](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53124421043) measured **2,999,999 requests in 600 seconds** at 4999.998 requests/s. Both request-based objectives passed on the single-node kind cluster. The latency indicator counts all attempts, including errors.

| Objective | Target | Observed SLI | Misses | Allowed | Remaining | Budget left | Burn |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Correct responses | 99.9% | 100.000000% | 0 | 2,999 | 2,999 | 100.0000% | 0.000000× |
| Within 10 ms | 99.0% | 99.999567% | 13 | 29,999 | 29,986 | 99.9567% | 0.000433× |

The [Prometheus rules](monitoring/manifests.yaml) check two windows per alert. Fast burn requires more than **14.4×** in both 10 s and 60 s. Slow burn requires more than **6×** in both 30 s and 180 s. Both conditions must persist for four seconds. The isolated HTTP drill triggered **five burn alerts and five matching recoveries**. The measured Service had no firing alerts during any of the five rollouts.

[SLI calculations and incident timing](docs/slo.md) · [Measured budgets and alerts](evidence/slo-53124421043.json) · [Grafana dashboard](monitoring/dashboards/slo.json) · [Recorded dashboard](evidence/slo-53124421043.png)

## Automatic rollback

[Soak #6](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53204892869) verified **five automatic v3 → v2 rollbacks** under continuous load. The runner waited for a live `CandidateFastBurn` webhook, confirmed burn above 14.4× in both 10 s and 60 s windows, then conditionally patched the current Deployment. The candidate probes received real HTTP 503 responses. Two ready v2 endpoints kept the Service available.

Ten clients started **3,000,000 requests in 600 seconds** at 5000.000 requests/s with **zero errors**. All 498,680 requests during v3 rejection and rollback returned the expected v2 response. The time from webhook receipt to verified recovery was **6.884–7.496 s** across the five cycles.

[Decision policy and timing](docs/automatic-rollback.md) · [Recorded events and burn histories](evidence/rollback-53204892869.json) · [Run the soak](https://github.com/m1stica1/kubernetes-rollout-lab/actions/workflows/soak.yml)

## Ten-minute soak test

Select a release strategy when starting the workflow.

| Scenario | Local flag | Traffic control and failure test |
| --- | --- | --- |
| `deployment` (default) | `--soak` | Five cycles with a guarded burn-rate rollback |
| [`canary`](docs/canary.md) | `--canary` | Argo adjusts replica counts and aborts an unready v3 |
| [`istio`](docs/istio.md) | `--istio` | Argo adjusts Istio HTTP weights, sends real traffic to v3 and rolls back while the lab verifies mTLS |

The [soak workflow](.github/workflows/soak.yml) starts monitoring and the isolated alert drill. It keeps the same ten clients and the same ClusterIP for **600 seconds at a target of 5,000 requests/s**. It starts the measurement after all v1 endpoints are ready and all ten clients have made their first request. The regular rollout check still covers cold start.

In the default scenario, each of five cycles has a 120-second budget. The runner promotes v1 to v2, waits for the old endpoints to drain, deploys unhealthy v3 and checks Pod health and Service routing. The runner waits for the [burn alert](docs/automatic-rollback.md), restores the recorded v2 image, verifies that v3 is gone and keeps traffic flowing to v2 for the rest of the interval. Cycles 2–5 also include the rolling return to v1. A direct HTTP 503 from the v3 Pod is required. Any HTTP 503 through the Service fails the test.

The [streaming analyzer](scripts/analyze_soak.py) orders each client's requests by start sequence, then merges all ten sources using their shared Linux monotonic clock. In the Deployment test it verifies all 39 phases, including four returns to v1. The ten-minute report covers starts in the half-open interval `[start, start + 600 s)`. Requests outside that interval still undergo response checks. The clients allow 750 seconds for coordination and shutdown. A missing sequence, unexpected version, timeout, request gap over 250 ms or rate below 95% of the target fails the check. The rate threshold applies to each phase and the complete window, both per client and in aggregate. The CSV shows the observed rate for each individual second.

### Baseline before monitoring

[Soak #1](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53114568526) passed at [`a7c7f19`](https://github.com/m1stica1/kubernetes-rollout-lab/commit/a7c7f1900cbaa7a8dc352ae53f4921d1712ca956) on a single-node kind cluster. The ten clients sent **3,000,000 requests over 600 seconds** at **5000.00 requests/s**. Every measured request returned HTTP 200 with the expected version. The 600 one-second buckets ranged from 4,940 to 5,060 starts. The longest gap between consecutive starts was 3.039 ms.

| Cycle | Requests | Requests/s | Errors | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 600,020 | 4999.98 | 0 | 0.152 | 0.345 | 0.711 |
| 2 | 600,000 | 5000.00 | 0 | 0.153 | 0.365 | 0.750 |
| 3 | 600,000 | 5000.00 | 0 | 0.157 | 0.378 | 0.777 |
| 4 | 600,002 | 4999.99 | 0 | 0.154 | 0.370 | 0.765 |
| 5 | 599,978 | 5000.04 | 0 | 0.155 | 0.374 | 0.768 |
| Total | 3,000,000 | 5000.00 | 0 | 0.154 | 0.366 | 0.754 |

All 1,241,250 requests during the five failed v3 rollouts and all 152,458 requests during rollback returned v2. Each v3 Pod returned HTTP 503 when checked directly. These five direct probes and the 240 independent Service checks are separate from the load count. All 746 starts outside the window passed the same response checks.

The node sampler recorded 61 observations. Mean CPU usage was 1.245 cores and the highest observed memory use was 1860.6 MiB across the node, including its clients and control plane.

[Recorded measurements](evidence/soak-53114568526.json) include phase timings, per-second counts and checksums of the four original artifacts. This baseline predates the monitoring stack. The regular single-rollout CI result appears separately below.

### Run and replay

For the Deployment scenario, keep the default choice when you select **Run workflow** in [Actions → Kubernetes soak test](https://github.com/m1stica1/kubernetes-rollout-lab/actions/workflows/soak.yml). Changes to the runner, workload, monitoring stack or workflow on `soak/**` branches also trigger this test. The same paths on `canary/**` trigger the [Argo scenario](docs/canary.md#reproduce). On `istio/**` they trigger the [mesh scenario](docs/istio.md#how-to-run). For a local Deployment run, use `bash scripts/rollout.sh --soak` on a Linux host sharing a monotonic clock with the kind node.

GitHub retains four artifacts for 14 days. `soak-results` contains the summary, one-second counts, measurement start, [automatic rollback evidence](docs/automatic-rollback.md#reproduce) and rollout log. When the node exposes a private cgroup v2 namespace, `resources.csv` includes ten-second CPU averages, memory including cache and connection tracking counts for the whole node, including the control plane and clients. The three `soak-clients-*` archives hold all ten raw request logs. Unpack all four into the same empty directory and replay at the tested commit.

```bash
cp artifacts/soak/soak.json artifacts/soak/original.json
python3 scripts/analyze_soak.py artifacts/soak
diff -u artifacts/soak/original.json artifacts/soak/soak.json
```

## Quick start

<a name="run-the-lab"></a>

Use Bash on Linux or WSL, Python 3.12, Docker with Linux containers, [kind](https://kind.sigs.k8s.io/docs/user/quick-start/) and [kubectl](https://kubernetes.io/docs/tasks/tools/). The first run may need internet access to pull images.

Clone the repository and confirm that Docker points to a local development daemon. Do not use a production or remote Docker context.

```bash
git clone https://github.com/m1stica1/kubernetes-rollout-lab.git
cd kubernetes-rollout-lab
docker context show
docker version
kind version
kubectl version --client
```

Allow several minutes for the drill.

```bash
bash scripts/rollout.sh
```

The runner creates a uniquely named [single-node cluster](manifests/kind.yaml), uses a dedicated kubeconfig and loads three locally built images. The API binds to loopback. The app is accessible inside the cluster through a ClusterIP Service. No cloud account or external load balancer is required.

The standard run expects a v3 progress-deadline error. The Deployment soak uses the burn alert. The canary and mesh soaks use Argo AnalysisRuns. Look for the final `PASS` line and exit code `0`. By default the runner removes its cluster, image tags and temporary kubeconfig at exit.

The runner saves a summary and the request stream in `artifacts/<cluster-name>/`. To choose a new output directory, set `LOAD_DIR` before running the script. To replay a downloaded artifact, use the code at the tested commit and unpack the files into the repository root.

```bash
python3 scripts/merge_load.py .
python3 scripts/analyze_load.py requests.jsonl replay.json
diff -u load.json replay.json
```

### Inspect a retained cluster

Run `KEEP_CLUSTER=1 bash scripts/rollout.sh` to keep the resources. Use the printed cluster name and kubeconfig for inspection. After checking that the name belongs to your run, follow the printed cleanup instructions to remove the cluster and temporary directory. Replace `<cluster-name>` in the following command with that same name to remove the retained image tags.

```bash
docker image rm "<cluster-name>:v1" "<cluster-name>:v2" "<cluster-name>:v3"
```

If cleanup was interrupted, check `kind get clusters` before using `kind delete cluster --name "<cluster-name>"` for that run only.

### Verify without Kubernetes

Run the fast checks locally in a Python virtual environment.

```bash
python3 -m pip install -r requirements-test.txt
bash -n scripts/rollout.sh
python3 -m unittest discover -s tests -v
```

## Verified results

<a name="local-checks-without-a-cluster"></a>

### Local verification on 2026-12-30

All **28 tests** passed on Windows with Python 3.12.16 and PyYAML 6.0.3. `bash -n scripts/rollout.sh` also passed. The [HTTP and manifest tests](tests/test_lab.py) check the application and its YAML configuration. The [candidate tests](tests/test_candidate.py) exercise loopback HTTP. Synthetic API responses cover Deployment, Pod and EndpointSlice checks.

### GitHub Actions

The [Kubernetes rollout workflow](.github/workflows/checks.yml) runs on pushes to `main`, pull requests and manual dispatch. To repeat the trial, open [Actions → Kubernetes rollout checks](https://github.com/m1stica1/kubernetes-rollout-lab/actions/workflows/checks.yml) and select **Run workflow**.

1. `unit-and-manifest` checks Bash syntax, HTTP behavior, manifests and Kubernetes API fixtures.
2. `kind-rollout` creates a single-node Kubernetes cluster on a fresh Ubuntu runner. It runs [the same script as the local lab](scripts/rollout.sh), checks all eight load phases and verifies cleanup. The expected v3 progress deadline only passes if the API confirms the stall, the unready Pod returns the expected 503 payload and the Service still serves v2.

The job summary shows the results by phase. The `kind-rollout` artifact includes ten raw streams (`client.jsonl` and `client-b.jsonl` through `client-j.jsonl`), `requests.jsonl` (combined timeline), `load.json` (analysis) and `kind-results.txt` (rollout checks). GitHub retains it for 14 days. Only successful push and manual runs on `main` [update these results](.github/workflows/publish-results.yml).

<!-- ci:results:start -->

[Run #45](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53222862038) **passed** on 2027-01-02 UTC at commit [`074e915`](https://github.com/m1stica1/kubernetes-rollout-lab/commit/074e915f17da7888b62c2de88f9eafbc490200df). [Workflow](.github/workflows/checks.yml)

`actions/checkout` v7.0.1 and `actions/setup-python` v7.1.0 ran on **Node.js 24**. The job logs contained no Node.js 20 deprecation warnings.

The [Ubuntu 26.04 job](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53222862038/job/164817463278) passed `bash -n scripts/rollout.sh` and **all 180 tests** with Python 3.12.16 and PyYAML 6.0.3. The tests use loopback HTTP and Kubernetes API fixtures.

The [live rollout job](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53222862038/job/164817570449) ran Kubernetes 1.37.0 with kind 0.33.0 and kubectl 1.37.0. **48/48 Service requests** returned the expected version (12 per phase, in order v1 → v2 → v2 → v2).

The continuous test targeted 5000 requests per second and averaged **4999.81 requests/s** after startup. It counted 14270 cold-start attempts separately. From the first valid v1 response through rollback, **413698 requests completed with 0 errors** in 82.743 s. The p95 latency was **1 ms**. The longest gap between request starts across the run was 3 ms.

The running v3 Pod returned **HTTP 503** on `/healthz` and stayed out of the ready endpoints. Both v2 replicas remained available. After `ProgressDeadlineExceeded`, the script explicitly rolled back to v2 and verified removal of the cluster, temporary kubeconfig and image tags.

<!-- ci:results:end -->

<a name="acceptance-scenario"></a>

### Local kind cluster

All four phases passed on **2026-12-27**. The [run log](evidence/2026-12-27-kind-run.md) records the source revision, tool versions, Windows Git Bash workaround, API observations and cleanup. The runner exited with code `0`.

| Phase | Observed state | Service responses |
| --- | --- | --- |
| Deploy v1 | Both replicas became ready. | **12/12** returned v1 |
| Update to v2 | The rollout completed. | **12/12** returned v2 |
| Introduce unhealthy v3 | The Deployment reported `ProgressDeadlineExceeded`. The running v3 Pod returned **HTTP 503** on `/healthz`. Only the two v2 Pods had ready endpoints. | **12/12** returned v2 |
| Roll back to v2 | `kubectl rollout undo` restored the desired image to v2. | **12/12** returned v2 |

The runner required the exact v3 response `{"version":"v3","status":"unhealthy"}` and checked that v3 was absent from the ready EndpointSlice endpoints. A missing image or scheduling failure alone could not pass this test.

## Scope and limitations

- The test measures ten clients and one ClusterIP Service on a single-node kind cluster. An outage between requests could go undetected. The 12-request spot checks remain independent assertions at specific points in the rollout.
- CI verifies the kind and kubectl binaries by SHA-256 and pins the Kubernetes node image by digest. The lab builds the application images locally with unique tags. Application and client containers run as non-root with read-only root filesystems, dropped capabilities, explicit resource limits and automatic service account token mounting disabled. The optional Argo and Istio components use their upstream permissions inside the temporary cluster. Istio injects its own token volume and proxy into selected workloads.
- This is a learning project. In a declarative deployment, reconcile the rollback with the desired state in source control.

[Kubernetes Deployments](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/#failed-deployment) · [Readiness probes](https://kubernetes.io/docs/concepts/configuration/liveness-readiness-startup-probes/) · [kind quick start](https://kind.sigs.k8s.io/docs/user/quick-start/)
