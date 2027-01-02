# Istio traffic splitting and automatic rollback

This scenario keeps the number of Pods fixed during each split. Argo Rollouts changes the weights in one [Istio VirtualService](../manifests/istio.yaml). A single internal Service name stays in the client request throughout promotion, abort and recovery.

```mermaid
flowchart LR
    C["10 client Pods · 500 requests/s each"] --> E["Client Envoy · demo:8080"]
    R["Argo Rollouts"] --> V["VirtualService · primary"]
    V -. "weights" .-> E
    E -->|"mTLS · stable"| S["demo-stable · 2 Pods"]
    E -->|"mTLS · canary"| N["demo-canary · 2 Pods"]
    N -. "/healthz" .-> H["Independent release checks"]
    C -. "actual /version responses" .-> P["Prometheus"]
    H --> P
    P --> A["AnalysisRuns"]
    A --> R
    P --> G["Grafana"]
```

## How to run

Choose **istio** under **Run workflow** in [Kubernetes soak test](https://github.com/m1stica1/kubernetes-rollout-lab/actions/workflows/soak.yml). Changes to the workload, scripts, monitoring or soak workflow on `istio/**` branches also start this scenario. For a local run use a Linux ARM64 or x86-64 Docker host with the [lab prerequisites](../README.md#quick-start), `curl`, `tar` and `sha256sum`. Use a fresh output directory.

```bash
LOAD_DIR=artifacts/istio bash scripts/rollout.sh --istio
```

The [runner](../scripts/istio.sh) verifies the Linux [Istio 1.32.2 CLI](https://github.com/istio/istio/releases/tag/1.32.2) and the [Argo Rollouts 1.11.0 installer](https://github.com/argoproj/argo-rollouts/releases/tag/v1.11.0) by SHA-256. It installs the minimal Istio profile and the Argo controller in its own disposable kind cluster, with a private kubeconfig. There is no public gateway. The test removes the cluster and local lab images by default.

## Route and release decisions

1. **Start on v1.** Only client Pods, the release sampler and the web Pods receive Envoy sidecars. The clients send a total of 5,000 scheduled HTTP/1.1 requests/s to `demo.rollout-lab.svc.cluster.local:8080/version`. Before the common clock starts, each client opens eight streams and verifies one v1 response on each. These 80 warm-up requests are separate from the measured load. Clients reuse HTTP/1.1 connections and the destination rules request HTTP/2 between proxies. Each client permits up to eight in-flight requests. When full, it waits for a response or the oldest deadline. The replay measures actual start times and includes any rate shortfall. No failed request is retried. The VirtualService explicitly disables retries. Distribution occurs per HTTP request, including requests sharing a TCP connection.
2. **Promote v2.** The [Rollout](../manifests/mesh-rollout.yaml) uses [host-level splitting](https://argo-rollouts.readthedocs.io/en/stable/features/traffic-management/istio/) and fixes the canary scale at two replicas. Argo points each Service selector at the corresponding ReplicaSet hash. At each weight it pauses for 65 seconds, then runs the [shared Prometheus gate](../manifests/canary.yaml). Each gate requires three successful evaluations of all five metrics, ten seconds apart. The [thresholds](canary.md#acceptance-criteria) cover rate, latency, correctness and the observed v2 share. The final gate must pass at 100% before v2 becomes stable.
3. **Introduce a failing v3.** A failure behind a readiness check would keep v3 out of the route. In mesh mode only, `/readyz` and `/version` continue returning valid HTTP 200 responses. The separate `/healthz` endpoint returns HTTP 503 with the v3 unhealthy payload. The sampler goes through `demo-canary` with its own mesh identity. The measured clients reach v3 through the weighted route.
4. **Abort automatically.** A background AnalysisRun queries the confirmed v3 failure count every five seconds. At 175 HTTP 503s, about 35 seconds at five probes/s, the metric fails and Argo redirects all traffic to the stable v2 Service. This lab threshold allows time to measure the initial 5% exposure. An empty or stale metric cannot pass as a verified fault.
5. **Reconcile the desired image.** The [observer](../scripts/istio_rollout.py) first verifies a failed background analysis, `RolloutAborted`, 100% stable routing, removal of v3 and both v2 endpoints. The runner then restores the previous v2 Pod template using a conditional JSON Patch that checks UID, generation, both revision hashes, abort state and source template. It verifies the original v2 revision is Healthy. Only Argo changes traffic weights. A deployment managed through GitOps would also need its desired image reconciled in Git.

## How mTLS is checked

- A [STRICT PeerAuthentication](https://istio.io/latest/docs/reference/config/security/peer_authentication/) selects every web Pod. Both destination rules require `ISTIO_MUTUAL`. The control plane issues the workload identities.
- At both boundaries of each measured stage, a [verifier](../scripts/mesh_tls.py) reads destination Envoy counters for the actual ready Pod UIDs and IPs. It checks [`connection_security_policy="mutual_tls"`](https://istio.io/latest/docs/reference/config/metrics/), the destination identity `demo-web` and the caller identity `demo-load` or `demo-probe` under `spiffe://cluster.local/ns/rollout-lab/sa/`. Only successful load-client responses contribute to the mTLS traffic deltas. Every active backend must show an increase.
- The unmeshed `plaintext` control Pod opens TCP to the same web IPs on port 8080 and sends a plain HTTP request. An accepted TCP connection must close or reset before any HTTP response bytes arrive. A timeout, refused TCP connection or HTTP response fails this check.
- The [client replay](../scripts/analyze_mesh.py) counts starts in monotonic half-open windows. The Envoy samples bracket those windows and have slightly different totals. The verifier compares version shares across both data sources. This is sampled proof of workload-to-workload mTLS. The test does not claim encryption of local application-to-sidecar sockets, the monitoring stack or the Kubernetes control plane.

## Load generator checks

[Trial #8](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53218223820) stopped during the v1 baseline with timeouts and HTTP 503 responses. The next revision bounded concurrency, warmed the client pools and enabled proxy multiplexing. [Trial #9](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53218731522) reached the first 5% step but Prometheus measured only 4,147.56 requests/s. The node was using about 3.9 cores and the clients kept polling a full socket pool with a zero timeout. The [scheduler](../scripts/continuous_load.py) now waits for socket readiness or expiry when there is no capacity for a new request. The [regression test](../tests/test_mesh_http.py) covers that case. [Trial #10](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53219212961) reached the target rate, but the first Argo gate measured only 73.80% within 10 ms. [Trial #11](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53219838823) used the event-driven HTTP server and removed duplicate client-side proxy metrics. The latency gate still stopped promotion at 74.44%. The Istio workflow now runs on Ubuntu ARM64. The thresholds are unchanged. The successful run demonstrates the result on that runner and does not establish a general performance difference between architectures.

## Verified run

[Soak #12](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53220516010) ran [revision `c7d5c8d`](https://github.com/m1stica1/kubernetes-rollout-lab/commit/c7d5c8d09893b3a2761ea3a4954b2ec93e430dd1) on Ubuntu 24.04 ARM64 with kind 0.33.0 and Kubernetes 1.37.0. The measurement covered **3,000,001 requests in 600 seconds**, averaging **5,000.002 requests/s**. Every measured `/version` response returned HTTP 200 with a version allowed in that phase. One-second counts ranged from 4,994 to 5,006. A further 2,486 requests outside the measurement window were checked separately.

![Client traffic split over 600 seconds with the observed VirtualService rollback marked](../evidence/istio-53220516010.svg)

| Target | Window | Observed share | v1 | v2 | v3 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| v2 5% | 36 s | 4.8850% | 171,207 | 8,793 | 0 | 2.669 ms |
| v2 25% | 36 s | 25.0061% | 134,989 | 45,011 | 0 | 2.799 ms |
| v2 50% | 36 s | 50.0572% | 89,897 | 90,103 | 0 | 3.672 ms |
| v2 100% | 36 s | 100.0000% | 0 | 180,000 | 0 | 2.262 ms |
| v3 5% | 23 s | 5.0096% | 0 | 109,239 | 5,761 | 3.894 ms |
| v3 0% | 25 s | 0.0000% | 0 | 125,000 | 0 | 3.308 ms |

All 60 inline Prometheus measurements passed. The full-window p50 was **0.542 ms**, p95 **1.694 ms** and p99 **4.764 ms**. There were 7,332 responses over 10 ms, giving a latency SLI of 99.7556% against a 99% objective. During the 65.409-second v3 rejection phase alone p99 reached 11.262 ms. Availability was 100% against a 99.9% objective. All 3,000 allowed availability misses and 22,668 of 30,000 latency misses remained. Prometheus completed 300 scrapes and the Grafana API returned data for all 58 queries across 27 panels. The ARM64 runner lacked Google Chrome for the optional dashboard screenshot. The graph above uses [one-second client counts](../evidence/istio-53220516010-seconds.csv).

### What actually rolled back

Times below are relative to the common measurement start. The Kubernetes API reflects the desired route before the last request reaches a new backend. Client times identify **request starts** by the version that subsequently responded.

| Time | Observation |
| ---: | --- |
| 396.825 s | First measured request served by v3 |
| 397.803 s | First confirmed HTTP 503 from the independent health sampler |
| 436.646 s | Argo's failed measurement recorded 188 confirmed 503s against the 175 threshold |
| 437.828 s | Observer read 100% stable and 0% canary from the VirtualService |
| 446.751 s | Last measured request served by v3 |
| 456.781 s | Runner verified removal of v3 and marked restored v2 |

Argo aborted the release while the desired template still specified v3. In total **12,514** measured requests reached v3. Of these, **2,221** started after the first observed zero weight, with the last one starting **8.923 seconds** later. The measurements establish this lag but do not isolate its cause. All **716,095** requests after the verified restoration marker returned v2. The runner reconciled the desired template and verified `Healthy` with the original v2 hash `5c55bff984`. The isolated health sampler recorded 245 v3 HTTP 503s in total.

### Transport evidence

The six pairs of destination samples covered **971,625 successful load requests** with authenticated mTLS identities. All **40 plaintext controls on actively serving backends** were rejected. Four additional checks on idle v1 Pods during 100% v2 routing were also rejected. These checks cover six measurement windows. The full-run client total includes traffic outside those windows.

[AnalysisRuns, route observations, mTLS deltas, SLOs and artifact digests](../evidence/istio-53220516010.json)

## Replay the evidence

Within 14 days of the run, extract `soak-results` and the three `soak-clients-*` artifacts into one directory. At the tested revision, run the following commands.

```bash
cp artifacts/istio/traffic.json artifacts/istio/original-traffic.json
cp artifacts/istio/soak.json artifacts/istio/original-soak.json
python3 scripts/analyze_mesh.py artifacts/istio
diff -u artifacts/istio/original-traffic.json artifacts/istio/traffic.json
diff -u artifacts/istio/original-soak.json artifacts/istio/soak.json
```

| File | Evidence |
| --- | --- |
| `stages.json`, `live.jsonl`, `traffic.json` | VirtualService weights, Service selectors, Prometheus samples and client splits |
| `mesh-policy.json`, `mesh-tls-1.json` through `mesh-tls-6.json` | Web policy, injected clients, accepted identities, destination counters and plaintext controls |
| `argo-runs.json`, `argo-analysis.json`, `probes.jsonl` | Argo measurements and the health sampler history |
| `argo-aborted.json`, `mesh-rollback.json`, `argo-restored.json` | Controller decision, route before reconciliation and final Rollout |
| `mesh-report.json`, `soak.json`, `seconds.csv`, `monitoring.json`, `slo.json` | mTLS and rollback summary, whole-window counts, dashboard and budget checks |
