# Automatic rollback on fast burn

During the [ten-minute soak](../.github/workflows/soak.yml), the runner restores v2 only after a live `CandidateFastBurn` notification and a second check of the underlying measurements. The ordinary cold-start workflow retains the 45-second Kubernetes progress deadline and explicit undo.

## Which signal can roll back a release?

Readiness keeps the unhealthy v3 Pod out of the Service. A Service-only measurement would see healthy v2 while v3 fails. The lab therefore measures the release separately and keeps the following signals distinct.

| Stream | Measurement | Can trigger a patch? |
| --- | --- | --- |
| Ten load clients | 5,000 requests/s to the ClusterIP, validated against the current rollout phase | No. An incorrect response fails CI. |
| Release health probes | Five real HTTP requests/s to the Service between releases, then to the verified v3 Pod IP | Yes, for the current candidate only |
| Isolated drill | HTTP failures and delays on a loopback fixture | No. These exercise the other alerts. |

```mermaid
flowchart LR
    L["10 clients"] -->|"5,000 requests/s"| S["Service"]
    S --> V["2 ready v2 Pods"]
    P["Release sampler"] -->|"5 probes/s"| C["Unready v3 Pod"]
    P -->|"Counters"| M["Prometheus"]
    M -->|"CandidateFastBurn"| A["Alertmanager"]
    A -->|"Firing and resolved"| W["Internal webhook"]
    W -->|"Read event log"| G["Runner"]
    G -->|"Confirm both rates"| M
    G -->|"Conditional image patch"| D["demo Deployment"]
    D -->|"Restore v2"| V
```

## Decision and recovery

1. **Establish a baseline.** The [runner](../scripts/rollout.sh) starts the [sampler](../monitoring/serve.py) after v1 is ready. It keeps the first release healthy for at least 60 seconds of measured traffic, including promotion to v2. Each cycle records the stable Deployment UID, revision, generation and Pod template before switching to v3.
2. **Verify the candidate.** The runner checks the actual Pod and EndpointSlice data, two ready v2 endpoints, and a direct HTTP 503 with the v3 unhealthy payload. It then arms one cycle and switches the probe target to that Pod IP. No Service selector changes.
3. **Evaluate burn.** The [rule](../monitoring/manifests.yaml) divides each window's failed probe rate by the total probe rate and the 0.1% allowance. Both the 10-second and 60-second values must exceed **14.4×** continuously for four seconds. This corresponds to a failure fraction above 1.44% in each window. Prometheus evaluates every two seconds. It also requires a live scrape target, sufficient history, a recent probe and at least five confirmed v3 failures. Timeouts alone cannot satisfy that last condition.
4. **Authorize one rollback.** The [controller](../scripts/burn_rollback.py) reads the internal Alertmanager receiver log through the temporary kind context. It matches the receiver, job, scope, severity, cycle, fingerprint and start time. It checks the current firing state and both rates through Grafana's Prometheus data source, then repeats the checks before writing. A missing, stale or resolved notification, a cleared window or a changed release stops the test. The 30-second decision timeout never authorizes a fallback patch.
5. **Restore and verify.** Only an image change from the recorded v2 template is supported. A single Kubernetes JSON Patch tests the Deployment UID, generation, container name and v3 image before replacing the image with the pinned v2 tag. A replay against the restored generation cannot apply. Only the runner writes the Deployment. The receiver has no cluster credentials.
6. **Check recovery independently.** After the patch the sampler returns to the Service. Removing the active candidate label can resolve the alert before the burn rate falls. The runner verifies that v3 disappears and both Service endpoints lead to ready v2 Pods. The [audit](../scripts/check_rollback.py) also checks that the short window clears and a later probe receives a healthy v2 response. The runner keeps all ten clients active through these checks.

## Verified run

[Soak #6](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53204892869) tested [this revision](https://github.com/m1stica1/kubernetes-rollout-lab/commit/d3979be4d2fd2f5321becf264fadcb1e041d801e) on a single kind node. Each cycle produced one patch, one firing notification and a matching resolution. The separate drill produced eight incidents with no authority to change the Deployment. No Service alert fired.

| Cycle | v3 503s before patch | 10 s burn | 60 s burn | Arm to firing | Firing to webhook | Webhook to patch | Webhook to verified v2 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 41 | 645.05× | 91.34× | 6.681 s | 1.007 s | 0.978 s | 6.927 s |
| 2 | 44 | 725.00× | 100.00× | 7.066 s | 1.008 s | 1.138 s | 6.996 s |
| 3 | 47 | 800.00× | 110.34× | 7.675 s | 1.008 s | 1.173 s | 7.496 s |
| 4 | 44 | 750.00× | 103.45× | 7.330 s | 1.007 s | 0.908 s | 6.884 s |
| 5 | 43 | 725.00× | 100.00× | 7.199 s | 1.007 s | 0.867 s | 7.098 s |

The mean interval from the client marker before deploying v3 to the marker starting the rollback phase was **13.384 s**. In [soak #5](../evidence/slo-53124421043.json), which waited for the Kubernetes progress deadline, the same interval averaged 49.582 s. These two runs used different triggers, and their wall times also include runner overhead.

Burn values are taken at the first firing evaluation. Patch time is the start of the API command. Verified v2 includes Deployment convergence, removal of v3 and the EndpointSlice checks. Clients continued receiving v2 throughout this interval. The recovery duration measures how long the control action took.

The load window contained **3,000,000 requests in 600 seconds**, averaging 5000.000 requests/s. One-second counts ranged from 4,985 to 5,015. The clients observed zero errors, p50 0.136 ms, p95 0.316 ms and p99 0.835 ms. All 334,606 measured requests while v3 was rejected and 164,074 during rollback returned v2.

The Service achieved 100.000000% correct responses against a 99.9% objective and 99.998533% within 10 ms against a 99% objective. 44 attempts exceeded 10 ms. The 750 attempts outside the window, 240 Service spot checks and all release probes were counted separately. Grafana returned data for all 58 queries across 27 panels.

[Recorded rule samples, actions and artifact checksums](../evidence/rollback-53204892869.json).

## Reproduce

Select **Run workflow** in [Kubernetes soak test](https://github.com/m1stica1/kubernetes-rollout-lab/actions/workflows/soak.yml) or run `bash scripts/rollout.sh --soak` on a [compatible Linux Docker host](monitoring.md#inspect-locally). The runner owns one disposable kind cluster, creates unique image tags and uses a private kubeconfig. There is no persistent controller or external webhook endpoint.

The job checks the Prometheus rules and runs [nine candidate fixtures](../tests/candidate-rules.test.yml) before loading the Service. The [controller tests](../tests/test_burn_rollback.py) cover stale, duplicate, resolved and misrouted notifications, stale metrics and changes between decision and write. The [audit tests](../tests/test_rollback_evidence.py) reject missing probes, incomplete history and inconsistent timing.

Download `soak-results` and the three client archives within 14 days. Extract them into one empty directory. Keep `rollback.json` and `start-ms.txt` alongside the client logs when [replaying the load](../README.md#run-and-replay).

| File | What to check |
| --- | --- |
| `probes.jsonl` | Cycle, version, status and time of every release probe. Cycle zero indicates the Service. |
| `notifications.jsonl` | All delivered events including the separate exercise |
| `rollbacks.jsonl` | One action per cycle with the stable revision and checked generation |
| `rollback.json` | Two burn histories, firing intervals, paired webhook records and recovery timestamps |
| `soak.json`, `slo.json` | Request counts, client timing and [Service error budgets](slo.md) |
| `rollout.log` | Deployment changes, EndpointSlice checks, probe checks and cleanup |

The 60-second baseline and alert thresholds are lab settings for this experiment. A real release system would need a persistent health signal, reconciliation with its deployment owner, and an explicitly chosen rollback target.
