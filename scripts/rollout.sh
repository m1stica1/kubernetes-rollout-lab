#!/usr/bin/env bash
# Own one fresh kind cluster and never operate against the user's active kubeconfig.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
for cmd in docker kind kubectl python3; do
  command -v "$cmd" >/dev/null || { echo "Missing prerequisite: $cmd" >&2; exit 1; }
done
docker info >/dev/null
cluster="rollout-lab-$(python3 -c 'import secrets; print(secrets.token_hex(4))')"
if kind get clusters | grep -Fxq "$cluster"; then
  echo "Refusing to use an existing cluster: $cluster" >&2
  exit 1
fi
tmp=$(mktemp -d)
config="$tmp/kubeconfig"
export KUBECONFIG="$config"
image="$cluster"  # unique tags avoid replacing unrelated local images
cleanup() {
  result=$?
  trap - EXIT
  if [[ ${KEEP_CLUSTER:-0} == 1 ]]; then
    printf 'Retained cluster %s; kubeconfig: %s\n' "$cluster" "$config"
    printf 'Cleanup: kind delete cluster --name %s; remove %s\n' "$cluster" "$tmp"
  else
    kind delete cluster --name "$cluster" >/dev/null 2>&1 || { echo "Cleanup failed: $cluster (kubeconfig $config)" >&2; exit 1; }
    for v in v1 v2 v3; do docker image rm "$image:$v" >/dev/null 2>&1 || true; done
    rm -rf -- "$tmp"
    nodes=$(docker ps -aq --filter "label=io.x-k8s.kind.cluster=$cluster") || exit 1
    tags=$(docker image ls -q "$image") || exit 1
    if [[ -n "$nodes" || -n "$tags" || -e "$tmp" ]]; then
      echo "Cleanup incomplete for $cluster" >&2
      exit 1
    fi
    echo 'PASS: kind cluster, temporary kubeconfig and lab image tags removed'
  fi
  exit "$result"
}
trap cleanup EXIT
node_args=()
if [[ -n ${KIND_NODE_IMAGE:-} ]]; then node_args=(--image "$KIND_NODE_IMAGE"); fi
kind create cluster --name "$cluster" --kubeconfig "$config" --config manifests/kind.yaml --wait 120s "${node_args[@]}"
k() { kubectl --kubeconfig "$config" --context "kind-$cluster" "$@"; }
n() { k --namespace rollout-lab "$@"; }
k wait --for=condition=Ready nodes --all --timeout=120s
k -n kube-system rollout status deployment/coredns --timeout=120s
k get nodes
k version -o json | python3 -c '
import json, sys
versions = json.load(sys.stdin)
client, server = (versions[key]["gitVersion"].lstrip("v") for key in ("clientVersion", "serverVersion"))
print(f"Lab versions: kind {sys.argv[1]}, kubectl {client}, Kubernetes {server}")
' "$(kind version | awk '{sub(/^v/, "", $2); print $2}')"
for version in v1 v2 v3; do
  docker build --build-arg RELEASE="$version" -t "$image:$version" .
  kind load docker-image "$image:$version" --name "$cluster"
done
sed "s|rollout-lab:v1|$image:v1|g" manifests/workload.yaml | k apply -f -
n wait --for=condition=Ready pod/client --timeout=90s
n rollout status deployment/demo --timeout=90s
probe() { n exec -i pod/client -- python - "$1" 12 < scripts/check_service.py; }
probe v1
n set image deployment/demo "web=$image:v2"
n rollout status deployment/demo --timeout=90s
probe v2
n set image deployment/demo "web=$image:v3"
# Fail only if the bad rollout unexpectedly succeeds; then verify the exact failure reason.
if n rollout status deployment/demo --timeout=90s; then
  echo 'ERROR: unhealthy v3 rolled out' >&2
  exit 1
fi
n get deployment demo -o json | python3 scripts/check_state.py "$image:v3"
n get pods,replicasets -l app=rollout-demo -o wide
n get pods -l app=rollout-demo -o json > "$tmp/pods.json"
n get endpointslices -l kubernetes.io/service-name=demo -o json > "$tmp/slices.json"
candidate_ip=$(python3 scripts/check_candidate.py "$tmp/pods.json" "$tmp/slices.json" "$image:v3" "$image:v2" 2)
n exec -i pod/client -- python - "$candidate_ip" < scripts/probe_candidate.py
probe v2
# Kubernetes reports failure; it does not revert the Deployment automatically.
n rollout undo deployment/demo
n rollout status deployment/demo --timeout=90s
probe v2
n get deployment demo -o json | python3 -c '
import json, sys
deployment = json.load(sys.stdin)
containers = deployment["spec"]["template"]["spec"]["containers"]
if [c["image"] for c in containers if c["name"] == "web"] != [sys.argv[1]]:
    raise SystemExit("Rollback did not restore the expected web image")
' "$image:v2"
echo 'PASS: healthy image rollout, failed readiness gate, Service checks, explicit rollback'
