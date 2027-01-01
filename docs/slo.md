# Request SLOs and multi-window burn alerts

The [soak test](../.github/workflows/soak.yml) measures five rollouts in one **600-second** window. These objectives describe this experiment on a single kind node. A monthly availability claim would need a separate, persistent measurement period and different alert windows.

The [automatic rollback policy](automatic-rollback.md) applies a separate fast burn rule to direct candidate health probes. Those probes stay outside both client budgets and the isolated drill.

## Two independent objectives

| Objective | Good request | Service level objective | Budget for exactly 3,000,000 attempts |
| --- | --- | ---: | ---: |
| Availability | Correct HTTP 200 response, JSON, version and deadline for that phase | 99.9% | 3,000 incorrect or missing responses |
| Latency | Client elapsed time at or below 10,000 µs, regardless of status | 99% | 30,000 attempts above 10 ms |

The denominator is every attempt **started** in the measurement window, including replies received after the end. Warm-up, direct Pod health checks, independent Service probes and the isolated HTTP drill stay outside that denominator. A fast error consumes the availability budget. A slow correct response consumes the latency budget. An attempt can consume both.

For each objective, let `N` be total requests, `B` bad requests and `T` the target.

- The service level indicator (SLI) is `(N − B) / N`.
- The whole-request allowance is `floor(N × (1 − T))`. The [analyzer](../scripts/analyze_soak.py) uses integer division by 1,000 or 100 to avoid rounding errors. The remaining count is the allowance minus `B`.
- Burn rate is `(B / N) / (1 − T)`. A rate of 1× consumes the budget at the target pace. The remaining fraction is `1 − burn rate`, calculated before rounding to whole requests. Negative values show overspend.
- With no requests the ratio is undefined. A silent generator cannot pass the soak. The existing zero-error rollout check also stays in force even if the availability budget would allow a small number of errors.

The aggregate indicator is weighted by requests. The client replay uses microsecond timings. Prometheus uses the matching `le="0.01"` histogram bucket for latency, so no percentile interpolation is needed. CI compares the final counts, SLIs and remaining fractions against both client calculations.

## Alert policy

[Prometheus](../monitoring/manifests.yaml) evaluates each job and objective separately every two seconds. Each rolling burn rate divides the bad request rate by the total request rate and the objective's allowed fraction. For latency, the bad fraction is one minus the share in the 10 ms bucket. Window rates are rounded to six decimal places before comparison.

| Alert names | Windows | Threshold in both windows | Hold | Severity |
| --- | --- | --- | --- | --- |
| `AvailabilityFastBurn`, `LatencyFastBurn` | 10 s and 60 s | > 14.4× | 4 s | Critical |
| `AvailabilitySlowBurn`, `LatencySlowBurn` | 30 s and 180 s | > 6× | 4 s | Warning |

The shorter window checks that the issue is still happening. The longer window filters brief spikes. Both values must exceed the threshold for the **same job and objective**, and a full long window must have elapsed on the shared soak clock. Either value dropping to or below the threshold clears the alert. For availability, 14.4× corresponds to more than 1.44% failed requests. For latency, it corresponds to more than 14.4% of requests exceeding 10 ms.

The chart can display partial windows while data accumulates. Alerts wait for 60 or 180 seconds. Both severities are delivered independently so the lab can verify each rule. These compressed windows suit a ten-minute exercise. The thresholds are lab choices.

## Measured results

[Soak #5](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/53124421043) ran at [the tested revision](https://github.com/m1stica1/kubernetes-rollout-lab/commit/971ebfce5a81ec41a337498b25bd83df547f91aa) on one kind node. Ten clients sent 2,999,999 measured requests at 4999.998 requests/s. One-second counts ranged from 4,992 to 5,009. The clients observed 0.140 ms at p50, 0.307 ms at p95 and 0.751 ms at p99. All 1,390,639 requests during v3 rejection and rollback returned v2.

| Objective | Target | Observed SLI | Misses | Allowed | Remaining | Budget left | Burn |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Correct responses | 99.9% | 100.000000% | 0 | 2,999 | 2,999 | 100.0000% | 0.000000× |
| Within 10 ms | 99.0% | 99.999567% | 13 | 29,999 | 29,986 | 99.9567% | 0.000433× |

The measured total was one request below 3,000,000. Rounding each allowed count down gives 2,999 and 29,999. All 13 slow responses were valid. Prometheus and the independent replay agreed on both good-request counts. The measured Service triggered zero alerts. The isolated drill generated five burn incidents alongside three [baseline incidents](alertmanager.md). All eight reached the webhook and resolved. The table shows how the four burn rules reacted.

| Fault | Rule | Short at firing | Long at firing | Delivery after fault | Recovery after restoration |
| --- | --- | ---: | ---: | ---: | ---: |
| HTTP 503 | `AvailabilityFastBurn` | 782.42× | 108.69× | 8.391 s | 10.398 s |
| 10% HTTP 500 | `AvailabilityFastBurn` | 100.00× | 22.41× | 14.387 s | 7.395 s |
| 10% HTTP 500 | `AvailabilitySlowBurn` | 25.00× | 227.66× | 8.389 s | 28.402 s |
| Slow HTTP 200 | `LatencyFastBurn` | 100.00× | 21.38× | 14.387 s | 10.395 s |
| Slow HTTP 200 | `LatencySlowBurn` | 51.43× | 8.26× | 16.387 s | 30.396 s |

The 180-second availability window still included the earlier outage when the partial failures began. This explains why the slow alert arrived before the fast one during that incident. For every incident the short window cleared first while the longer window was still above its threshold.

Delivery time includes rule evaluation, the hold and webhook delivery. Recovery time starts when the fixture resumes normal responses. Prometheus completed 300 Service scrapes and 300 drill scrapes. All 58 queries across 27 Grafana panels returned data. [Counts, timestamps and checksums](../evidence/slo-53124421043.json).

![Grafana with the measured SLIs, remaining budgets and separate burn graphs for the Service and isolated drill](../evidence/slo-53124421043.png)

## Reproduce and inspect

1. Open [Kubernetes soak test](https://github.com/m1stica1/kubernetes-rollout-lab/actions/workflows/soak.yml) and select **Run workflow**. For local testing, use the [retained cluster instructions](monitoring.md#inspect-locally).
2. The runner validates all three rule files with `promtool` and executes [five alert scenarios](../tests/alert-rules.test.yml), [seven SLO scenarios](../tests/slo-rules.test.yml) and [nine candidate scenarios](../tests/candidate-rules.test.yml) before loading the Service. A bounded scratch volume supports the rule tests on a read-only container filesystem.
3. The [isolated HTTP fixture](alertmanager.md) makes three faults. The 60–100 s outage has only a fast alert because 180 seconds have yet to elapse. The 200–240 s partial failures and the 340–380 s delay each exercise both speeds. The [webhook receiver](../monitoring/receiver.py) is internal to kind. No external recipients are configured.
4. The [verifier](../scripts/check_slo.py) checks the hold, firing history, both window values at recovery, severity and paired webhook timestamps. A second availability incident reuses the first fingerprint, so the verifier also checks the incident start time. A firing alert on the measured Service fails the run.
5. For a retained cluster, open [Rollout SLO](http://127.0.0.1:3000/d/rollout-slo/rollout-slo) via the Grafana loopback forward and select the time range from `start-ms.txt` to that timestamp plus 600,000 ms. The top four values reflect the most recent scrape in the displayed interval. Use the final counters in `slo.json` for exact totals.

The `soak-results` artifact contains these files in addition to the [standard monitoring output](monitoring.md#run-in-github-actions).

| File | Contents |
| --- | --- |
| `soak.json` | Exact window, phase counts, latency ranks and both objectives |
| `slo.json` | Final budgets, Prometheus good counts, burn peaks and incident evidence |
| `burn.csv` | Two-second evaluations for both objectives, both jobs and all four windows |
| `alerts.json`, `notifications.jsonl` | Prometheus firing samples and delivered events including the three baseline alerts |
| `slo.png` | Browser capture of the [provisioned dashboard](../monitoring/dashboards/slo.json) when Chrome is available |

GitHub retains the four run artifacts for 14 days. The cluster is deleted after CI. The recorded summary below the README's SLO heading remains in the repository.
