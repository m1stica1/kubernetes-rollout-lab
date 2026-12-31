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
load_dir=${LOAD_DIR:-"artifacts/$cluster"}
load_pids=()
phase_fds=()
cleanup() {
  result=$?
  trap - EXIT
  if (( ${#load_pids[@]} )); then
    signal_phase stop || true
    for pid in "${load_pids[@]}"; do
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    done
  fi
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
# Limit the time closed flows occupy the private kind node's conntrack table.
# Never tune the Docker host or a node in a shared network namespace.
node="$cluster-control-plane"
network=$(docker inspect -f '{{.HostConfig.NetworkMode}}' "$node")
owner=$(docker inspect -f '{{index .Config.Labels "io.x-k8s.kind.cluster"}}' "$node")
if [[ "$owner" != "$cluster" || "$network" == host || "$network" == container:* ]]; then
  echo "Expected a dedicated kind node network namespace" >&2
  exit 1
fi
docker exec "$node" sh -ec '
  cd /proc/sys/net/netfilter
  echo "Node conntrack capacity $(cat nf_conntrack_max), original TIME_WAIT $(cat nf_conntrack_tcp_timeout_time_wait)s"
  if [ "$(cat nf_conntrack_tcp_timeout_time_wait)" -gt 20 ]; then
    echo 20 > nf_conntrack_tcp_timeout_time_wait
  fi
  echo "Node conntrack TIME_WAIT $(cat nf_conntrack_tcp_timeout_time_wait)s"
'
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
sed "s|rollout-lab:v1|$image:v1|g" manifests/workload.yaml > "$tmp/workload.yaml"
k apply -f "$tmp/workload.yaml" -l rollout-stage=bootstrap
# Reuse the bootstrap Pod spec. Each additional client gets its own Pod IP.
names=$(python3 -c 'from scripts.continuous_load import CLIENTS; print(" ".join(CLIENTS))')
read -r -a clients <<< "$names"
for client in "${clients[@]:1}"; do
  sed "s/^  name: client$/  name: $client/" "$tmp/workload.yaml" | k apply -f - -l app=rollout-lab-client
done
n wait --for=condition=Ready "${clients[@]/#/pod/}" --timeout=90s
existing=$(n get deployment demo --ignore-not-found -o name)
[[ -z "$existing" ]] || { echo "Deployment started before the load client" >&2; exit 1; }

# Use the existing exec streams for control and results throughout the trial.
mkdir -p "$load_dir"
signal_phase() {
  local fd
  for fd in "${phase_fds[@]}"; do
    printf '%s\n' "$1" >&"$fd"
  done
}
phase() {
  local name=$1 pattern i index pending
  if [[ "$name" == startup ]]; then
    pattern='"event":"request","seq":0,'
  else
    signal_phase "$name"
    pattern="\"event\":\"phase\",\"phase\":\"$name\""
  fi
  # Confirm every client observed this boundary before changing the Deployment.
  for ((i=0; i<150; i++)); do
    pending=0
    for index in "${!clients[@]}"; do
      if grep -Fq "$pattern" "$load_dir/${clients[index]}.jsonl"; then continue; fi
      if [[ "$name" != stop ]] && ! kill -0 "${load_pids[index]}" 2>/dev/null; then
        echo "${clients[index]} exited before acknowledging $name" >&2
        return 1
      fi
      pending=1
    done
    if (( ! pending )); then return 0; fi
    sleep 0.1
  done
  echo "Missing load client acknowledgement for $name" >&2
  return 1
}
for client in "${clients[@]}"; do
  mkfifo "$tmp/$client.in"
  exec {fd}<>"$tmp/$client.in"
  phase_fds+=("$fd")
  kubectl --kubeconfig "$config" --context "kind-$cluster" --namespace rollout-lab \
    exec -i "pod/$client" -- python -u /app/continuous_load.py <&"$fd" > "$load_dir/$client.jsonl" 2> "$tmp/$client.log" &
  load_pids+=("$!")
done
# A slow exec session must not shorten that client's startup measurement.
for index in "${!clients[@]}"; do
  client=${clients[index]}
  for ((i=0; i<150; i++)); do
    if grep -Fxq ready "$tmp/$client.log"; then break; fi
    if ! kill -0 "${load_pids[index]}" 2>/dev/null; then break; fi
    sleep 0.1
  done
  if ! grep -Fxq ready "$tmp/$client.log"; then
    echo "$client failed to reach the startup barrier" >&2
    cat "$tmp/$client.log" >&2
    exit 1
  fi
done
signal_phase startup
phase startup
k apply -f "$tmp/workload.yaml" -l rollout-stage=release
n rollout status deployment/demo --timeout=90s
probe() { n exec -i pod/client -- python - "$1" 12 < scripts/check_service.py; }
phase v1
probe v1
phase promote
n set image deployment/demo "web=$image:v2"
n rollout status deployment/demo --timeout=90s
# Rollout status can precede Pod deletion. Check the actual routing state after
# both promotion and rollback, while the same clients keep sending requests.
wait_for_v2_endpoints() {
  local i
  for ((i=0; i<80; i++)); do
    n get pods -l app=rollout-demo -o json > "$tmp/pods.json"
    n get endpointslices -l kubernetes.io/service-name=demo -o json > "$tmp/slices.json"
    if python3 - "$tmp/pods.json" "$tmp/slices.json" "$image:v2" <<'PY'
import json, sys
from scripts.check_candidate import validate_promotion
with open(sys.argv[1]) as pods, open(sys.argv[2]) as slices:
    try:
        validate_promotion(json.load(pods), json.load(slices), sys.argv[3], 2)
    except ValueError as exc:
        sys.exit(str(exc))
PY
    then return 0; fi
    sleep 0.25
  done
  echo "Service never converged on two ready v2 endpoints" >&2
  return 1
}
phase drain
wait_for_v2_endpoints
echo 'Verified v1 Pods drained and Service has two ready v2 endpoints'
phase v2
probe v2
phase rejected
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
phase rollback
# On the Linux CI runner the clients share the host monotonic clock. Log the
# short command window separately from the full rollback through v3 deletion.
stamp() { python3 -S -c 'import time; print(time.monotonic_ns() // 1000)'; }
undo_start=$(stamp)
n rollout undo deployment/demo
n rollout status deployment/demo --timeout=90s
undo_end=$(stamp)
echo "Undo and status monotonic us $undo_start $undo_end"
n get deployment demo -o json | python3 -c '
import json, sys
deployment = json.load(sys.stdin)
containers = deployment["spec"]["template"]["spec"]["containers"]
if [c["image"] for c in containers if c["name"] == "web"] != [sys.argv[1]]:
    raise SystemExit("Rollback did not restore the expected web image")
' "$image:v2"
wait_for_v2_endpoints
echo 'Verified v3 Pod removed and Service has two ready v2 endpoints'
phase restored
probe v2
phase stop
docker exec "$node" sh -ec 'echo "Node conntrack entries after recording $(cat /proc/sys/net/netfilter/nf_conntrack_count)"'
for index in "${!load_pids[@]}"; do
  if ! wait "${load_pids[index]}"; then
    cat "$tmp/${clients[index]}.log" >&2
    exit 1
  fi
done
load_pids=()
for fd in "${phase_fds[@]}"; do exec {fd}>&-; done
python3 scripts/merge_load.py "$load_dir"
python3 scripts/analyze_load.py "$load_dir/requests.jsonl" "$load_dir/load.json"
echo "Load evidence: $load_dir"
echo 'PASS: healthy image rollout, failed readiness gate, Service checks, explicit rollback'
