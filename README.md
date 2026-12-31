# Kubernetes Rollout Lab

[![GitHub Actions on main](https://github.com/m1stica1/kubernetes-rollout-lab/actions/workflows/checks.yml/badge.svg?branch=main)](https://github.com/m1stica1/kubernetes-rollout-lab/actions/workflows/checks.yml)

What happens when a new Pod starts but fails its readiness probe? This AI-assisted learning lab rolls out three releases in a local kind cluster. An in-cluster client compares the failing Pod’s health response with the version clients receive through the Service.

[Architecture](#architecture) · [Quick start](#quick-start) · [Verified results](#verified-results) · [Scope](#scope-and-limitations)

## Architecture

<a name="design-decisions"></a>

```mermaid
flowchart LR
    C["In-cluster test client"] -->|GET /version| S["ClusterIP Service"]
    S --> A["Ready v2 Pod"]
    S --> B["Ready v2 Pod"]
    C -.->|Direct GET /healthz| X["Unready v3 Pod · HTTP 503"]
    R["Rollout script"] -->|Explicit rollback| D["Deployment"]
    D --> A
    D --> B
    D --> X
```

<a name="repository-map"></a>

The [workload manifest](manifests/workload.yaml) gives the Deployment two replicas, `maxUnavailable: 0` and `maxSurge: 1`. Kubernetes can start a third Pod while both v2 replicas continue serving. The Service selector excludes the test client.

- **Readiness.** Each [image](Dockerfile) contains a [release manifest](releases/). The [HTTP service](app.py) follows the health contract from [DevOps Release Lab](https://github.com/m1stica1/devops-release-lab). Version v3 deliberately returns HTTP 503 on `/healthz`. There is no liveness probe to restart it.
- **Routing.** The client [requests `/version` through the ClusterIP Service](scripts/check_service.py) and [checks v3 directly](scripts/probe_candidate.py) by Pod IP. These paths answer different questions about availability and candidate health.
- **Rollback.** Kubernetes reports the stalled rollout after a 45-second progress deadline. The [runner](scripts/rollout.sh) checks [Deployment status](scripts/check_state.py) and [Pod and EndpointSlice data](scripts/check_candidate.py) before explicitly running `kubectl rollout undo`. The Deployment controller does not initiate the rollback.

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

The v3 progress-deadline error is expected. Look for the final `PASS` line and exit code `0`. By default the runner removes its cluster, image tags and temporary kubeconfig at exit.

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
2. `kind-rollout` creates a single-node Kubernetes cluster on a fresh Ubuntu runner. It runs [the same script as the local lab](scripts/rollout.sh), checks the four phases and verifies cleanup. The expected v3 progress deadline only passes if the API confirms the stall, the unready Pod returns the expected 503 payload and the Service still serves v2.

The job summary and the `kind-rollout` artifact record versions, Service samples, readiness, rollback and cleanup. The artifact expires after 14 days. Only successful push and manual runs on `main` [update these results](.github/workflows/publish-results.yml).

<!-- ci:results:start -->

[Run #7](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/52921764224) **passed** on 2026-12-31 UTC at commit [`6eb1877`](https://github.com/m1stica1/kubernetes-rollout-lab/commit/6eb18771c4a06a6c052dc9a60d897d97345f578a). [Workflow](.github/workflows/checks.yml)

`actions/checkout` v7.0.1 and `actions/setup-python` v7.1.0 ran on **Node.js 24**. The job logs contained no Node.js 20 deprecation warnings.

The [Ubuntu 26.04 job](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/52921764224/job/163843327572) passed `bash -n scripts/rollout.sh` and **all 28 tests** with Python 3.12.16 and PyYAML 6.0.3. The tests use loopback HTTP and Kubernetes API fixtures.

The [live rollout job](https://github.com/m1stica1/kubernetes-rollout-lab/actions/runs/52921764224/job/163843427220) ran Kubernetes 1.37.0 with kind 0.33.0 and kubectl 1.37.0. **48/48 Service requests** returned the expected version (12 per phase, in order v1 → v2 → v2 → v2).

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

- Each phase samples 12 responses after the rollout completes or stalls. The samples cannot establish uninterrupted service throughout a rollout or guarantee production availability.
- CI verifies the kind and kubectl binaries by SHA-256 and pins the Kubernetes node image by digest. The lab builds the application images locally with unique tags. Both containers run as non-root with read-only root filesystems, dropped capabilities, explicit resource limits and automatic service account token mounting disabled.
- This is a learning project. In a declarative deployment, reconcile the rollback with the desired state in source control.

[Kubernetes Deployments](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/#failed-deployment) · [Readiness probes](https://kubernetes.io/docs/concepts/configuration/liveness-readiness-startup-probes/) · [kind quick start](https://kind.sigs.k8s.io/docs/user/quick-start/)
