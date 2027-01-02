# Shared Argo installation for the private kind cluster.
argo() {
  python3 -u scripts/argo_canary.py "$1" "$image" "$config" "$load_dir" "$grafana_port"
}

install_argo() {
  local manifest="$tmp/install.yaml"
  curl -fsSL --retry 4 --max-time 120 -o "$manifest" \
    https://github.com/argoproj/argo-rollouts/releases/download/v1.11.0/install.yaml
  echo "8ba1b15e22b4d1a38b12893af295fa803a925ac456aac8dda97f7149fdddcffc  $manifest" | sha256sum --check
  sed -i 's|quay.io/argoproj/argo-rollouts:v1.11.0$|&@sha256:33929dffd2f74bb328e16b0575c821a5afcee0c032465145b6ffd2ba491212fb|' "$manifest"
  k create namespace argo-rollouts
  k -n argo-rollouts apply --server-side -f "$manifest"
  k wait --for=condition=Established --timeout=90s \
    crd/{rollouts,analysistemplates,analysisruns}.argoproj.io
  k -n argo-rollouts rollout status deployment/argo-rollouts --timeout=180s
}

install_canary() {
  install_argo
  sed "s|rollout-lab:v1|$image:v1|g" manifests/canary.yaml | k apply -f -
  argo initial
}

release() {
  # Only submit a new image. The runner never promotes, sets weights or aborts.
  n patch rollout.argoproj.io demo --type=json -p \
    "[{\"op\":\"test\",\"path\":\"/spec/template/spec/containers/0/image\",\"value\":\"$image:$1\"},
      {\"op\":\"replace\",\"path\":\"/spec/template/spec/containers/0/image\",\"value\":\"$image:$2\"}]"
}

run_canary() {
  local candidate_ip
  probe v1
  sleep 12
  phase 1-promote
  release v1 v2
  argo promote
  phase 1-v2
  probe v2
  phase 1-rejected
  release v2 v3
  candidate_ip=$(argo candidate)
  n exec -i pod/client -- python - "$candidate_ip" < scripts/probe_candidate.py
  n exec deployment/exporter -- python /monitor/serve.py candidate 1 "$candidate_ip"
  argo abort
  n exec deployment/exporter -- python /monitor/serve.py baseline
  phase 1-restored
  probe v2
  python3 - "$start_us" <<'PY'
import sys, time
remaining = int(sys.argv[1]) / 1e6 + 600 - time.monotonic()
if remaining < 10:
    raise SystemExit("Argo rollout left too little time to verify restored v2")
print(f"Holding the stable ReplicaSet for another {remaining:.1f} seconds", flush=True)
time.sleep(remaining)
PY
  argo final
}
