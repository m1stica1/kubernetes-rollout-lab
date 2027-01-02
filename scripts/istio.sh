# Sourced by rollout.sh only after creating the private kind kubeconfig.
install_mesh() {
  local archive="$tmp/istioctl.tar.gz"
  local arch sha
  case "$(uname -m)" in
    x86_64) arch=amd64; sha=c227513cc33f90c84c303d50642eee987c3a9081a1a07ed8a989625503abc9e1 ;;
    aarch64) arch=arm64; sha=6c264cd9f87c89d41caedaa42b36159ceebe7d41d8110ff140779311042258db ;;
    *) echo "Unsupported Linux architecture" >&2; exit 2 ;;
  esac
  curl -fsSL --retry 4 --max-time 150 -o "$archive" \
    "https://github.com/istio/istio/releases/download/1.32.2/istioctl-1.32.2-linux-$arch.tar.gz"
  echo "$sha  $archive" | sha256sum --check
  tar -xzf "$archive" -C "$tmp" istioctl
  "$tmp/istioctl" install --kubeconfig "$config" --context "kind-$cluster" -y \
    --set profile=minimal --set values.global.proxy.resources.requests.cpu=25m \
    --set values.pilot.resources.requests.cpu=100m --set meshConfig.enableTracing=false \
    --set meshConfig.defaultConfig.concurrency=1 \
    --set meshConfig.defaultConfig.holdApplicationUntilProxyStarts=true
  k -n istio-system rollout status deployment/istiod --timeout=150s
  # Reuse the original ClusterIP and the client image. Explicitly opt in only
  # the ten generators, the sampler and the web workload, never the control.
  k apply -f "$tmp/workload.yaml" -l 'rollout-stage=bootstrap,app!=rollout-lab-client'
  k apply -f manifests/istio.yaml
  sed 's/^  name: client$/  name: plaintext/;s/cpu: 100m/cpu: 10m/' "$tmp/workload.yaml" |
    k apply -f - -l app=rollout-lab-client
  sed -i -e '/^    app: rollout-lab-client$/a\    sidecar.istio.io/inject: "true"' \
    -e '/^  restartPolicy: Never$/a\  serviceAccountName: demo-load' \
    -e 's/cpu: 100m/cpu: 60m/' "$tmp/workload.yaml"
  k apply -f "$tmp/workload.yaml" -l app=rollout-lab-client
  n wait --for=condition=Ready pod/plaintext --timeout=90s
}

mesh_observe() {
  python3 -u scripts/istio_rollout.py "$1" "$image" "$config" "$load_dir" "$grafana_port"
}

install_mesh_workload() {
  install_argo
  k apply -f manifests/canary.yaml -l rollout-lab-template=traffic
  sed "s|rollout-lab:v1|$image:v1|g" manifests/mesh-rollout.yaml | k apply -f -
  mesh_observe initial
  "$tmp/istioctl" proxy-status --kubeconfig "$config" --context "kind-$cluster"
}

mesh_release() {
  n patch rollout.argoproj.io demo --type=json -p \
    "[{\"op\":\"test\",\"path\":\"/spec/template/spec/containers/0/image\",\"value\":\"$image:$1\"},
      {\"op\":\"test\",\"path\":\"/spec/template/metadata/labels/version\",\"value\":\"$1\"},
      {\"op\":\"replace\",\"path\":\"/spec/template/spec/containers/0/image\",\"value\":\"$image:$2\"},
      {\"op\":\"replace\",\"path\":\"/spec/template/metadata/labels/version\",\"value\":\"$2\"}]"
}

run_mesh() {
  probe v1
  sleep 12
  phase 1-promote
  mesh_release v1 v2
  mesh_observe promote
  phase 1-v2
  probe v2
  phase 1-rejected
  mesh_release v2 v3
  mesh_observe canary
  n exec deployment/exporter -c exporter -- python /monitor/serve.py mesh-canary
  mesh_observe reject
  n exec deployment/exporter -c exporter -- python /monitor/serve.py mesh-stable
  phase 1-restored
  probe v2
  # Argo has already returned all traffic to v2 and removed v3. Only then
  # reconcile the desired image to the proven stable revision in this lab.
  mesh_observe reconcile
  mesh_observe recovery
  python3 - "$start_us" <<'PY'
import sys, time
remaining = int(sys.argv[1]) / 1e6 + 600 - time.monotonic()
if remaining < 10:
    raise SystemExit("Insufficient time to verify restored v2")
print(f"Holding the recovered v2 for {remaining:.1f} more seconds", flush=True)
time.sleep(remaining)
PY
  mesh_observe final
}
