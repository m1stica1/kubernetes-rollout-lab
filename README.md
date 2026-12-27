# Kubernetes Rollout Lab

**Deployment lifecycle · HTTP readiness · Service routing · explicit rollback**

A small, AI-assisted DevOps learning lab demonstrating how a rolling update can keep a previously healthy release available when a candidate fails readiness. It builds on the HTTP health contract from [DevOps Release Lab](https://github.com/m1stica1/devops-release-lab), but here each release has its own locally built container image and a Kubernetes Deployment controls promotion.

## Architecture

```mermaid
flowchart LR
    C[In-cluster test client] --> S[ClusterIP Service]
    S --> A[Ready v2 pod]
    S --> B[Ready v2 pod]
    D[Deployment controller] --> A
    D --> B
    D --> X[Candidate v3: HTTP 503]
    X -. readiness fails: excluded from ready endpoints .-> S
    D --> R[Explicit kubectl rollout undo]
```

The Service selects only the demo application's pods, not the probe client. Kubernetes normally routes Service traffic to ready endpoints; a stalled Deployment reports failure rather than automatically rolling back. The script tests the Service itself from inside the cluster instead of port-forwarding to one pod.

## Acceptance scenario

| Step | Action | Expected evidence |
| --- | --- | --- |
| 1 | Deploy v1 (two replicas) | Rollout completes, 12/12 Service requests return v1 |
| 2 | Change image to v2 | Rollout completes, 12/12 responses return v2 |
| 3 | Change image to unhealthy v3 | Rollout stalls with `ProgressDeadlineExceeded`; the v3 pod is Running but unready; direct v3 Pod /healthz returns HTTP 503 with the v3 unhealthy payload; v3 is excluded from ready EndpointSlice endpoints and at least two distinct v2 endpoints are ready; 12/12 Service requests return v2 |
| 4 | Run `kubectl rollout undo` | Desired image restored to v2 and 12/12 Service requests return v2 |

This is a finite local acceptance test, not a proof of production zero downtime. The failure gate checks the Pod and EndpointSlice state plus a direct HTTP response so that a stalled rollout caused by a missing image or unrelated scheduling failure does not count as readiness evidence. No load balancer, port exposure, Kubernetes cloud account or paid services are required.

## Run the lab

Requirements: Bash (Linux/WSL), Python 3.12, Docker with Linux containers, [kind](https://kind.sigs.k8s.io/docs/user/quick-start/) and [kubectl](https://kubernetes.io/docs/tasks/tools/). Docker and the Kubernetes node image may require internet access on first use. Check your Docker context before running; use a local daemon, not a remote production context.

```bash
# Verify your local Docker daemon and tools before creating anything.
docker context show
docker version
kind version
kubectl version --client

# Execute the isolated drill (typically takes several minutes).
bash scripts/rollout.sh
```

The script creates a randomly named disposable kind cluster, generates a separate kubeconfig, explicitly scopes every kubectl call to that cluster, and uses unique local image tags. The Kubernetes API binds to loopback; the app is exposed only as a ClusterIP Service. It deletes its own cluster and tags on exit. To inspect the drill afterward, run `KEEP_CLUSTER=1 bash scripts/rollout.sh` and follow the printed cleanup instructions; retained Docker tags can be removed with `docker image rm <cluster-name>:v1 <cluster-name>:v2 <cluster-name>:v3`. Do not run this lab against any production daemon. If Interrupted or cleanup fails, delete only the exact printed lab cluster name after checking it belongs to this run.

## Verify without Kubernetes

```bash
python3 -m pip install -r requirements-test.txt
python3 -m unittest discover -s tests -v
bash -n scripts/rollout.sh
```

**Verified locally:** 28 tests passed (real loopback HTTP for the application and direct candidate probe, manifest structure, and positive/negative Deployment, Pod and EndpointSlice evidence fixtures). Bash syntax and YAML parsing passed. The API evidence tests use synthetic fixtures to check validation logic, not observations from a real cluster. The GitHub Actions workflow is manually triggered; no hosted CI success is claimed.

**Verified in a real local kind cluster (2026-12-27):** all four acceptance phases passed, including the direct v3 HTTP 503 and EndpointSlice exclusion checks. The runner exited 0; the disposable cluster, lab image tags and kubeconfig were removed. See the [sanitized local run evidence](evidence/2026-12-27-kind-run.md) for precise versions, observations, and limitations.

## Design decisions

- Separate image builds use a baked-in release manifest; v3 intentionally returns HTTP 503. These are local tags, not signed or digest-pinned supply-chain releases.
- Rolling update with `maxUnavailable: 0`, `maxSurge: 1` allows a candidate to be tested before reducing available replicas. Readiness is distinct from liveness: intentional failure must not join the Service; no liveness restart is configured.
- `progressDeadlineSeconds` exposes rollout failure. The operator explicitly chooses rollback; a stalled rollout does not automatically undo itself.
- Non-root containers, no automatically mounted service account tokens, read-only root filesystem, dropped capabilities, and resource requests/limits keep the example constrained.

## Repository map

- `app.py`, `releases/`, `Dockerfile` — versioned HTTP service builds.
- `manifests/` — disposable cluster, Deployment, Service, test client.
- `scripts/` — orchestration, real Service and direct candidate Pod probes, Deployment/Pod/EndpointSlice failure-evidence checks.
- `tests/` — HTTP contract and static configuration tests.
- `.github/workflows/checks.yml` — manually triggered unit and manifest checks (not cluster CI).

Further reading: [Kubernetes Deployments](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/#failed-deployment) · [Readiness probes](https://kubernetes.io/docs/concepts/configuration/liveness-readiness-startup-probes/) · [kind quick start](https://kind.sigs.k8s.io/docs/user/quick-start/).

This is an AI-assisted learning project, not a production client deployment or a claim of professional Kubernetes experience.
