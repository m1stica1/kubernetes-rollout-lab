# Monitoring the Kubernetes rollout

The [soak workflow](../.github/workflows/soak.yml) creates Prometheus, Grafana and a metrics exporter in the same disposable kind cluster as the web service. It also provisions [Alertmanager and an isolated alert drill](alertmanager.md). The ordinary push and PR checks keep their shorter cold-start test.

## Live data path

```mermaid
flowchart LR
    L["10 client Pods"] -->|"5,000 GET /version per second"| S["ClusterIP Service"]
    S --> W["Ready web Pods"]
    L -->|"completion logs"| C["Runner collector"]
    N["Node cgroup + kubelet"] -->|"10 s samples"| C
    C -->|"kubectl exec · atomic snapshots"| E["Exporter · 9100"]
    P["Prometheus · 9090"] -->|"scrape every 2 s"| E
    G["Grafana · 3000"] -->|"PromQL"| P
    P -->|"scrape"| D["Isolated HTTP drill"]
    P -->|"alerts by job"| A["Alertmanager · 9093"]
    A -->|"notifications"| H["Internal webhook"]
```

[The collector](../scripts/live_metrics.py) tails the ten request logs while the rollout is in progress. It counts a request in the common 600-second window according to its start time, including replies that arrive after stop. It updates a classic latency histogram in seconds and counts completions by version and outcome. The client already checks the complete response, including JSON, status and deadline. HTTP 200 from a disallowed version counts as an error. The five direct v3 health checks and 240 independent probes use separate connections and stay outside the counters.

Every 200 ms plus processing time, the runner sends an aggregate snapshot over an existing Kubernetes exec stream. The [exporter](../monitoring/serve.py) replaces a file atomically on a memory-backed volume and serves it at `/metrics`. No client log, source IP or request ID becomes a metric label. The [monitoring workloads](../monitoring/manifests.yaml) use ClusterIP Services, read-only root filesystems and no Kubernetes service account tokens. Only the lab runner uses its temporary kubeconfig to obtain the kubelet summary.

## Read the dashboards

- **[Rollout SLO](../monitoring/dashboards/slo.json)** shows correct responses, the share within 10 ms, budget remaining and both pairs of burn windows. [SLO definitions and verified measurements](slo.md).

- **[Rollout service](../monitoring/dashboards/service.json)** shows throughput, correct response percentage, errors, traffic by version, p50, p95 and p99 latency, client count, cycle and phase. A healthy rejection of v3 keeps the v3 Service rate at zero. The phase changes when the first client reports its marker. Precise phase boundaries and conformance come from the [raw replay](../scripts/analyze_soak.py).
- **[Rollout resources](../monitoring/dashboards/resources.json)** shows node CPU and memory, tracked connections, Prometheus scrape health, exporter snapshot age and CPU and memory by Pod role. A healthy scrape can still read an old snapshot, so check both scrape health and snapshot age.

The Rollout service plots use 20-second rates. Small variations from the target are expected with two-second scrapes, batched responses and a rolling window. Grafana estimates latency percentiles from Prometheus histogram buckets. The soak report computes exact nearest ranks from microsecond client timings. The verification checks that each exact rank falls in the corresponding bucket. The final window count and all version and error counters must agree exactly.

[Resource samples](../scripts/soak_resources.py) arrive every ten seconds. Node CPU is the change in cgroup CPU time over the sampling interval in cores. Node memory includes file cache. The Pod plots group kubelet CPU and working set by web, clients, Prometheus, Grafana and exporter. CPU uses reported nanocores or the change in CPU time for the same Pod UID. Missing values may reuse a measurement for up to 25 seconds while a replacement Pod starts. The node also runs the control plane. Pod working sets and total node memory are different measures.

The stat tiles show recent values at the end of the selected range. A first rate window can include idle time as the collector starts receiving responses. For the exact whole-run rate, use the fixed-window client counts.

## Recorded dashboard checks

The [verified run](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53117434546) used [the tested revision](https://github.com/m1stica1/kubernetes-rollout-lab/commit/aa755bee2f5a4bd2c23c5b0186294cf8405f474b). There were 1,243,829 measured requests while v3 failed readiness and 151,755 during explicit rollback. All returned v2. Each direct v3 probe returned the expected 503. There were 734 additional successful requests outside the measurement window.

| Cycle | Live rate during rejection | Live p95 estimate | Client requests in cycle | Errors |
| --- | ---: | ---: | ---: | ---: |
| 1 | 4995.56 requests/s | 0.258 ms | 600,025 | 0 |
| 2 | 5013.33 requests/s | 0.271 ms | 599,996 | 0 |
| 3 | 5013.33 requests/s | 0.282 ms | 600,003 | 0 |
| 4 | 5013.33 requests/s | 0.281 ms | 599,999 | 0 |
| 5 | 5013.33 requests/s | 0.275 ms | 599,977 | 0 |

Live values use a 20-second rate immediately before rollback. Across the full run, the exact client p95 was 0.307 ms and the Prometheus histogram estimate was 0.308 ms. All 4,446 returned panel values were finite. The longest interval between successful scrapes was 2.000 s.

| Pod group | Average CPU, cores | Peak sampled working set, MiB |
| --- | ---: | ---: |
| Web | 0.222 | 46.5 |
| Clients | 0.746 | 179.5 |
| Prometheus | 0.002 | 40.2 |
| Grafana | 0.012 | 223.8 |
| Exporter | 0.002 | 26.4 |

At startup and during Pod replacements, the kubelet reported zero CPU and zero working set for the web group in six of 61 samples. The first sample was 31 ms before the window opened. The table and graph preserve those readings, so the web CPU average may be low. Check client outcomes for availability.

The entire kind node averaged 1.233 cores and reached 3935.6 MiB of sampled memory including cache. Short spikes between samples may be missed. [Measurement details](../evidence/monitoring-53117434546.json).

![Service traffic, correct responses, latency and the five rollout cycles](../evidence/monitoring-53117434546-service.png)

![Node and Pod CPU, memory, connection tracking and scrape health](../evidence/monitoring-53117434546-resources.png)

## Run in GitHub Actions

Open [Kubernetes soak test](https://github.com/m1stica1/kubernetes-rollout-lab/actions/workflows/soak.yml) and select **Run workflow**. The job starts the stack and verifies all three dashboards and the Prometheus target before sending load. During each of five v3 rejections it queries the Grafana data source before rollback. The [final check](../scripts/check_monitoring.py) compares the saved panel definitions with the live dashboards, executes every target over the test interval, and checks for finite samples, scrape coverage and agreement with client counts.

The `soak-results` artifact contains the following files in addition to the ordinary soak report.

| File | Contents |
| --- | --- |
| `slo.json`, `burn.csv` | [Objectives, budget usage and two-second burn samples](slo.md) |
| `alerts.json`, `drill.jsonl`, `notifications.jsonl` | [Alertmanager delivery and recovery evidence](alertmanager.md) |
| `monitoring.json` | Panel statistics, scrape coverage, live checks, final Prometheus counters and histogram estimates |
| `panels.csv` | Results of each panel target on a five-second grid after 20 seconds of warm-up |
| `live.jsonl` | One Grafana check per rejected v3 rollout |
| `resources.csv`, `pods.csv` | Node and Pod measurements on the monotonic clock |
| `start-ms.txt` | Window start on the Unix clock for the Grafana time range |
| `service.png`, `resources.png`, `slo.png` | Optional [Chrome captures](../scripts/capture_grafana.py) of the dashboards over the completed window |

GitHub retains the four artifacts for 14 days. The browser capture is optional. The Prometheus and Grafana API checks must pass. The ephemeral cluster and its time series are removed at the end of the job.

## Inspect locally

Use a Linux Docker host with cgroup v2, private cgroup namespaces and a shared monotonic clock, plus the [lab prerequisites](../README.md#quick-start). Use a new output directory for each run. To retain this disposable cluster for inspection, run the following from the repository root.

```bash
KEEP_CLUSTER=1 bash scripts/rollout.sh --soak
```

In two separate terminals, set `LAB_KUBECONFIG` to the **temporary kubeconfig path printed by the script**. Run one command in each terminal. The dashboard is available to anonymous viewers inside this isolated lab. Keep port forwarding on loopback.

```bash
kubectl --kubeconfig "$LAB_KUBECONFIG" -n rollout-lab port-forward --address 127.0.0.1 service/grafana 3000:3000
kubectl --kubeconfig "$LAB_KUBECONFIG" -n rollout-lab port-forward --address 127.0.0.1 service/prometheus 9090:9090
```

Open [Rollout service](http://127.0.0.1:3000/d/rollout-service/rollout-service), [Rollout resources](http://127.0.0.1:3000/d/rollout-resources/rollout-resources), [Rollout SLO](http://127.0.0.1:3000/d/rollout-slo/rollout-slo) or [Prometheus targets](http://127.0.0.1:9090/targets). Select the recorded time range from `start-ms.txt` to that value plus 600,000 ms. After the run the exporter holds its final snapshot, so its age increases and rolling rates fall to zero.

Stop both forwards and follow the cleanup instructions printed for that specific cluster and temporary directory. Remove the three local image tags named after the retained cluster when finished.
