#!/usr/bin/env bash
# Own one fresh kind cluster and never operate against the user's active kubeconfig.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
soak=0
canary=0
mesh=0
case "${1:-}" in
  --soak) soak=1 ;;
  --canary) soak=1; canary=1 ;;
  --istio) soak=1; canary=1; mesh=1 ;;
  "") ;;
  *) echo "Usage: bash scripts/rollout.sh [--soak|--canary|--istio]" >&2; exit 2 ;;
esac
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
sampler=
publisher=
forwarder=
stop_sampler() {
  if [[ -n "$sampler" ]]; then
    kill -TERM "$sampler" 2>/dev/null || true
    wait "$sampler" || true
    sampler=
  fi
}
cleanup() {
  result=$?
  trap - EXIT
  if (( canary && result != 0 )) && declare -F n >/dev/null; then
    if (( mesh )); then
      n get virtualservices.networking.istio.io -o yaml || true
      k -n istio-system get pods -o wide || true
      n logs pod/client -c istio-proxy --tail=15 || true
      n logs -l app=rollout-demo -c web --tail=10 || true
      tail -n 3 "$load_dir/client.jsonl" || true
    fi
    n get pods,rollouts,analysisruns -o wide || true
    n get analysisruns -o json > "$load_dir/argo-debug.json" || true
    n get events --sort-by=.lastTimestamp | tail -n 25 || true
    k -n argo-rollouts logs deployment/argo-rollouts --tail=35 || true
  fi
  stop_sampler
  if [[ -n "$publisher" ]]; then
    touch "$tmp/stop-metrics"
    wait "$publisher" || true
  fi
  if [[ -n "$forwarder" ]]; then
    kill "$forwarder" 2>/dev/null || true
    wait "$forwarder" || true
  fi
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
if (( mesh )); then
  source scripts/istio.sh
  install_mesh
else
  k apply -f "$tmp/workload.yaml" -l rollout-stage=bootstrap
fi
# Reuse the bootstrap Pod spec. Each additional client gets its own Pod IP.
names=$(python3 -c 'from scripts.continuous_load import CLIENTS; print(" ".join(CLIENTS))')
read -r -a clients <<< "$names"
for client in "${clients[@]:1}"; do
  sed "s/^  name: client$/  name: $client/" "$tmp/workload.yaml" | k apply -f - -l app=rollout-lab-client
done
n wait --for=condition=Ready "${clients[@]/#/pod/}" --timeout=150s
existing=$(n get deployment demo --ignore-not-found -o name)
[[ -z "$existing" ]] || { echo "Deployment started before the load client" >&2; exit 1; }

# Use the existing exec streams for control and results throughout the trial.
mkdir -p "$load_dir"
apply_v1() {
  k apply -f "$tmp/workload.yaml" -l rollout-stage=release
  n rollout status deployment/demo --timeout=90s
}
stamp() { python3 -S -c 'import time; print(time.monotonic_ns() // 1000)'; }
probe() { n exec -i pod/client -- python - "$1" 12 < scripts/check_service.py; }
client_args=()
if (( soak )); then
  if [[ -e "$load_dir/window-us.txt" || -e "$load_dir/live.jsonl" ]]; then
    echo "Choose a fresh LOAD_DIR for each soak" >&2
    exit 1
  fi
  n create configmap rule-tests --from-file=tests/alert-rules.test.yml --from-file=tests/slo-rules.test.yml --from-file=tests/candidate-rules.test.yml
  n create configmap rollout-dashboards --from-file=monitoring/dashboards
  n create configmap exporter-code --from-file=monitoring/serve.py
  n create configmap alert-code --from-file=monitoring/receiver.py --from-file=monitoring/drill.py
  k apply -f monitoring/alertmanager.yaml
  for manifest in monitoring/alert-lab.yaml monitoring/manifests.yaml; do
    sed "s|rollout-lab:v1|$image:v1|g" "$manifest" | k apply -f -
  done
  if (( mesh )); then
    # The sampler initiates mesh calls. Its metrics endpoint stays open to Prometheus.
    n patch deployment/exporter --type merge -p '{"spec":{"template":{"metadata":{"labels":{"sidecar.istio.io/inject":"true"}},"spec":{"serviceAccountName":"demo-probe"}}}}'
  fi
  for app in exporter alert-receiver alert-drill alertmanager prometheus grafana; do
    if ! n rollout status "deployment/$app" --timeout=150s; then
      n get pods -o wide
      n get events --sort-by=.lastTimestamp | tail -n 25
      n logs "deployment/$app" --tail=20 || true
      exit 1
    fi
  done
  n exec deployment/prometheus -- /bin/promtool check rules /etc/prometheus/{alerts,slo,candidate}.yml
  n exec deployment/prometheus -- /bin/promtool test rules /etc/prometheus/{alert,slo,candidate}-rules.test.yml
  # A single loopback port reaches both dashboard APIs and the Grafana data source.
  kubectl --kubeconfig "$config" --context "kind-$cluster" --namespace rollout-lab \
    port-forward --address 127.0.0.1 service/grafana :3000 > "$tmp/forward.log" 2>&1 &
  forwarder=$!
  for ((i=0; i<100; i++)); do
    grafana_port=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\) .*/\1/p' "$tmp/forward.log")
    if [[ -n "$grafana_port" ]]; then break; fi
    sleep 0.1
  done
  [[ -n "$grafana_port" ]] || { cat "$tmp/forward.log" >&2; exit 1; }
  capacity=$(docker exec "$node" cat /proc/sys/net/netfilter/nf_conntrack_max)
  metrics_args=()
  if (( mesh )); then metrics_args+=(--mesh); fi
  python3 scripts/live_metrics.py "$load_dir" "$capacity" "$tmp/stop-metrics" "${metrics_args[@]}" | \
    n exec -i deployment/exporter -c exporter -- python -u /monitor/serve.py publish &
  publisher=$!
  python3 scripts/check_monitoring.py ready "$grafana_port" "$load_dir"
  # The soak measures an already serving application. The normal check retains cold start.
  if (( canary )); then
    source scripts/canary.sh
    if (( mesh )); then install_mesh_workload; else install_canary; fi
  else
    apply_v1
  fi
  client_args+=(--soak)
  if (( mesh )); then
    n exec deployment/exporter -c exporter -- python /monitor/serve.py mesh-stable
    client_args+=(--mesh)
  else
    n exec deployment/exporter -- python /monitor/serve.py baseline
  fi
fi
signal_phase() {
  local fd
  for fd in "${phase_fds[@]}"; do
    printf '%s\n' "$1" >&"$fd"
  done
}
phase() {
  local name=$1 pattern i index pending file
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
      file="$load_dir/${clients[index]}.jsonl"
      # Markers are unique. Avoid rescanning hundreds of MB on every boundary.
      if tail -c 262144 "$file" | grep -F "$pattern" >/dev/null; then continue; fi
      if (( i > 0 && i % 20 == 0 )) && grep -Fq "$pattern" "$file"; then continue; fi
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
    exec -i "pod/$client" -c client -- python -u /app/continuous_load.py "${client_args[@]}" <&"$fd" > "$load_dir/$client.jsonl" 2> "$tmp/$client.log" &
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
# Rollout status can precede Pod deletion. Check the actual routing state after
# both promotion and rollback, while the same clients keep sending requests.
wait_for_endpoints() {
  local i version=$1
  for ((i=0; i<80; i++)); do
    n get pods -l app=rollout-demo -o json > "$tmp/pods.json"
    n get endpointslices -l kubernetes.io/service-name=demo -o json > "$tmp/slices.json"
    if python3 - "$tmp/pods.json" "$tmp/slices.json" "$image:$version" <<'PY'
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
  echo "Service never converged on two ready $version endpoints" >&2
  return 1
}
# In soak mode the initial startup marker already represents healthy v1.
step() {
  if (( soak )); then
    if [[ $cycle == 1 && $1 == v1 ]]; then return 0; fi
    phase "$cycle-$1"
  else
    phase "$1"
  fi
}
guard() {
  python3 scripts/burn_rollback.py "$1" "$image" "$config" "$tmp" "$load_dir" "$cycle" "$grafana_port"
}
candidate() {
  n get pods -l app=rollout-demo -o json > "$tmp/pods.json" || return 1
  n get endpointslices -l kubernetes.io/service-name=demo -o json > "$tmp/slices.json" || return 1
  python3 scripts/check_candidate.py "$tmp/pods.json" "$tmp/slices.json" "$image:v3" "$image:v2" 2
}
run_cycle() {
  if (( cycle > 1 )); then
    step reset
    n set image deployment/demo "web=$image:v1"
    n rollout status deployment/demo --timeout=90s
    wait_for_endpoints v1
    echo "Verified return to two ready v1 endpoints"
  fi
  step v1
  probe v1
  step promote
  n set image deployment/demo "web=$image:v2"
  n rollout status deployment/demo --timeout=90s
  step drain
  wait_for_endpoints v2
  echo 'Verified v1 Pods drained and Service has two ready v2 endpoints'
  step v2
  probe v2
  if (( soak )); then
    # Fill the long window on healthy traffic before the first candidate.
    if (( cycle == 1 )); then
      python3 -c 'import sys,time; time.sleep(max(0, int(sys.argv[1])/1e6+60-time.monotonic()))' "$start_us"
    fi
    n get deployment demo -o json > "$tmp/stable.json"
  fi
  step rejected
  n set image deployment/demo "web=$image:v3"
  if (( soak )); then
    # Observe the actual candidate, without waiting for ProgressDeadlineExceeded.
    candidate_ip=
    for ((attempt=0; attempt<60; attempt++)); do
      if candidate_ip=$(candidate 2>"$tmp/candidate.log"); then break; fi
      sleep 0.25
    done
    cat "$tmp/candidate.log" >&2
    [[ -n "$candidate_ip" ]] || { echo "No verified unready candidate" >&2; exit 1; }
  else
    if n rollout status deployment/demo --timeout=90s; then
      echo 'ERROR: unhealthy v3 rolled out' >&2
      exit 1
    fi
    n get deployment demo -o json | python3 scripts/check_state.py "$image:v3"
    n get pods,replicasets -l app=rollout-demo -o wide
    candidate_ip=$(candidate)
  fi
  n exec -i pod/client -- python - "$candidate_ip" < scripts/probe_candidate.py
  probe v2
  if (( soak )); then
    guard arm
    n exec deployment/exporter -- python /monitor/serve.py candidate "$cycle" "$candidate_ip"
    guard wait
    python3 scripts/check_monitoring.py live "$grafana_port" "$load_dir" "$cycle"
  fi
  step rollback
  # On the Linux CI runner the clients share the host monotonic clock. Log the
  # short command window separately from the full rollback through v3 deletion.
  undo_start=$(stamp)
  if (( soak )); then
    [[ $(candidate) == "$candidate_ip" ]] || { echo "Candidate changed before patch" >&2; exit 1; }
    guard apply
    n exec deployment/exporter -- python /monitor/serve.py baseline
  else
    n rollout undo deployment/demo
  fi
  n rollout status deployment/demo --timeout=90s
  undo_end=$(stamp)
  echo "Undo and status monotonic us $undo_start $undo_end"
  n get deployment demo -o json | python3 -c '
import json, sys
deployment = json.load(sys.stdin)
if deployment["status"].get("observedGeneration") != deployment["metadata"]["generation"]:
    raise SystemExit("Deployment controller has not observed the rollback")
containers = deployment["spec"]["template"]["spec"]["containers"]
if [c["image"] for c in containers if c["name"] == "web"] != [sys.argv[1]]:
    raise SystemExit("Rollback did not restore the expected web image")
' "$image:v2"
  wait_for_endpoints v2
  echo 'Verified v3 Pod removed and Service has two ready v2 endpoints'
  if (( soak )); then guard finish; fi
  step restored
  probe v2
}
cycles=1
if (( soak )); then
  if (( ! canary )); then
    cycles=5
    wait_for_endpoints v1
  fi
  python3 scripts/soak_resources.py "$node" "$load_dir" "$config" &
  sampler=$!
fi
signal_phase startup
phase startup
if (( soak )); then
  # All ten client clocks and this Linux runner use the same monotonic timebase.
  start_us=$(stamp)
  echo "$start_us" > "$load_dir/window-us.txt"
  python3 -c 'import sys,time; print((time.time_ns() - time.monotonic_ns() + int(sys.argv[1])*1000)//1000000)' \
    "$start_us" > "$load_dir/start-ms.txt"
  # Only the isolated fixture reads this clock marker. No change to Service routing.
  n exec -i deployment/alert-drill -- python -c '
from pathlib import Path
import sys
marker = Path("/drill/start.tmp")
marker.write_text(str(int(sys.stdin.read())))
marker.replace("/drill/start-ms.txt")
' < "$load_dir/start-ms.txt"
else
  apply_v1
fi
if (( mesh )); then
  run_mesh
elif (( canary )); then
  run_canary
else
  for ((cycle=1; cycle<=cycles; cycle++)); do
    echo "Starting rollout cycle $cycle of $cycles"
    run_cycle
    if (( soak )); then
      echo "Verified cycle $cycle through rollback"
      # Hold the restored release under load. Deadlines are absolute to avoid drift.
      python3 -c 'import sys,time; time.sleep(max(0, int(sys.argv[1])/1e6 + 120*int(sys.argv[2]) - time.monotonic()))' "$start_us" "$cycle"
    fi
  done
fi
phase stop
stop_sampler
docker exec "$node" sh -ec 'echo "Node conntrack entries after recording $(cat /proc/sys/net/netfilter/nf_conntrack_count)"'
for index in "${!load_pids[@]}"; do
  if ! wait "${load_pids[index]}"; then
    cat "$tmp/${clients[index]}.log" >&2
    exit 1
  fi
done
load_pids=()
for fd in "${phase_fds[@]}"; do exec {fd}>&-; done
if (( soak )); then
  wait "$publisher"
  publisher=
  n exec deployment/alert-receiver -- cat /events/notifications.jsonl > "$load_dir/notifications.jsonl"
  n exec deployment/alert-drill -- cat /drill/phases.jsonl > "$load_dir/drill.jsonl"
  n exec deployment/exporter -c exporter -- cat /snapshots/probes.jsonl > "$load_dir/probes.jsonl"
  if (( mesh )); then
    python3 scripts/analyze_mesh.py "$load_dir"
    mesh_observe verify
    python3 scripts/check_monitoring.py istio "$grafana_port" "$load_dir"
  elif (( canary )); then
    python3 scripts/analyze_canary.py "$load_dir"
    python3 scripts/check_monitoring.py canary "$grafana_port" "$load_dir"
  else
    python3 scripts/check_rollback.py "$grafana_port" "$load_dir"
    python3 scripts/analyze_soak.py "$load_dir"
    python3 scripts/check_monitoring.py verify "$grafana_port" "$load_dir"
  fi
  python3 scripts/check_alerts.py "$grafana_port" "$load_dir"
  python3 scripts/check_slo.py "$grafana_port" "$load_dir"
  if [[ ${CAPTURE_GRAFANA:-0} == 1 ]]; then
    start_ms=$(cat "$load_dir/start-ms.txt")
    python3 scripts/capture_grafana.py "$grafana_port" "$load_dir" "$start_ms" "$((start_ms+600000))" \
      || echo "Grafana screenshot unavailable. See the dashboard query evidence."
  fi
else
  python3 scripts/merge_load.py "$load_dir"
  python3 scripts/analyze_load.py "$load_dir/requests.jsonl" "$load_dir/load.json"
fi
echo "Load evidence: $load_dir"
if (( ! canary )); then
  echo 'PASS: healthy image rollout, failed readiness gate, Service checks, explicit rollback'
fi
