#!/usr/bin/env bash
# One command: everything up. Idempotent: re-running reuses whatever already exists.
source "$(dirname "$0")/lib.sh"

# Wait for a workload by name: first until it exists (Argo CD creates it), then for its
# rollout. Never waits on a pod name captured earlier, so a pod replaced meanwhile
# (image change, rescheduling) cannot stall or fail the wait.
wait_rollout() { # namespace kind/name timeout-seconds
  local ns=$1 obj=$2 t=${3:-600} start=$SECONDS
  until $K -n "$ns" get "$obj" >/dev/null 2>&1; do
    (( SECONDS - start > t )) && die "$obj not created in $ns after ${t}s"; sleep 2
  done
  $K -n "$ns" rollout status "$obj" --timeout="$(( t - (SECONDS - start) ))s" >/dev/null \
    || die "$obj in $ns not ready — try: $K -n $ns get pods"
}

step "1/9 Tools"
for t in colima docker kubectl helm git; do
  if command -v "$t" >/dev/null; then ok "$t present"; else
    command -v brew >/dev/null || die "$t missing and Homebrew not found"
    warn "$t missing → brew install $t"; brew install "$t" >/dev/null
  fi
done

step "2/9 Colima VM with Kubernetes (profile: $PROFILE)"
if colima status --profile "$PROFILE" >/dev/null 2>&1; then
  ok "colima '$PROFILE' already running — reusing it"
  $K get nodes >/dev/null 2>&1 || { warn "Kubernetes off in this VM → enabling"; colima kubernetes start --profile "$PROFILE"; }
else
  if colima list 2>/dev/null | awk '{print $1}' | grep -qx "$PROFILE"; then
    warn "colima '$PROFILE' exists but is stopped → starting it"
    colima start --profile "$PROFILE" --kubernetes
  else
    warn "creating colima '$PROFILE' (${CPUS} CPU, ${MEM} GiB, k3s)"
    colima start --profile "$PROFILE" --cpu "$CPUS" --memory "$MEM" --disk 40 --kubernetes
  fi
fi
until $K get nodes 2>/dev/null | grep -q " Ready"; do sleep 2; done
ok "k3s node ready ($($K get nodes -o jsonpath='{.items[0].status.nodeInfo.kubeletVersion}'))"

step "3/9 Local credentials (generated once, stored in .run/secrets.env, never in git)"
if [[ ! -f "$RUN_DIR/secrets.env" ]]; then
  {
    echo "GRAFANA_PASSWORD=$(openssl rand -hex 8)"
    echo "POSTGRES_PASSWORD=$(openssl rand -hex 12)"
    echo "PGADMIN_PASSWORD=$(openssl rand -hex 8)"
  } > "$RUN_DIR/secrets.env"
  chmod 600 "$RUN_DIR/secrets.env"
  ok "generated"
else ok "reusing existing"; fi
# Added later: older installs get it appended, never regenerated.
grep -q '^PSP_WEBHOOK_SECRET=' "$RUN_DIR/secrets.env" || echo "PSP_WEBHOOK_SECRET=$(openssl rand -hex 16)" >> "$RUN_DIR/secrets.env"
grep -q '^ADMIN_TOKEN=' "$RUN_DIR/secrets.env" || echo "ADMIN_TOKEN=$(openssl rand -hex 16)" >> "$RUN_DIR/secrets.env"
grep -q '^TURNSTILE_SECRET=' "$RUN_DIR/secrets.env" || echo "TURNSTILE_SECRET=$(openssl rand -hex 16)" >> "$RUN_DIR/secrets.env"
# ES256 token signing key: the private key goes only to auth-service, the public key to purchase-service.
if [[ ! -f "$RUN_DIR/auth/private.pem" ]]; then
  mkdir -p "$RUN_DIR/auth" && chmod 700 "$RUN_DIR/auth"
  openssl ecparam -name prime256v1 -genkey -noout -out "$RUN_DIR/auth/private.pem" 2>/dev/null || die "openssl failed"
  openssl ec -in "$RUN_DIR/auth/private.pem" -pubout -out "$RUN_DIR/auth/public.pem" 2>/dev/null
  chmod 600 "$RUN_DIR/auth/private.pem"
fi

step "4/9 Build the Go service image into colima's docker (no registry needed)"
old_id=$(cat "$RUN_DIR/image.id" 2>/dev/null || true)
build_image
new_id=$($D image inspect -f '{{.Id}}' "$IMAGE")   # saved only after the pods run it (step 8)
ok "$IMAGE ${new_id:7:12}"

step "5/9 Namespaces and secrets"
for ns in ticketing monitoring argocd gitops; do
  $K create namespace "$ns" --dry-run=client -o yaml | $K apply -f - >/dev/null
done
$K -n ticketing create secret generic local-credentials \
  --from-literal=postgres-password="$(secret POSTGRES_PASSWORD)" \
  --from-literal=pgadmin-password="$(secret PGADMIN_PASSWORD)" \
  --from-literal=psp-webhook-secret="$(secret PSP_WEBHOOK_SECRET)" \
  --from-literal=admin-token="$(secret ADMIN_TOKEN)" \
  --from-literal=turnstile-secret="$(secret TURNSTILE_SECRET)" \
  --dry-run=client -o yaml | $K apply -f - >/dev/null
$K -n ticketing create secret generic auth-signing-key --from-file=private.pem="$RUN_DIR/auth/private.pem" \
  --dry-run=client -o yaml | $K apply -f - >/dev/null
$K -n ticketing create secret generic auth-public-key --from-file=public.pem="$RUN_DIR/auth/public.pem" \
  --dry-run=client -o yaml | $K apply -f - >/dev/null
ok "ticketing, monitoring, argocd, gitops"

step "6/9 Prometheus + Grafana (kube-prometheus-stack) and the Flash Sale dashboard"
$H repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null 2>&1 || true
$H repo update prometheus-community >/dev/null
$H upgrade --install kps prometheus-community/kube-prometheus-stack -n monitoring \
  -f "$ROOT_DIR/deploy/k8s/monitoring/values.yaml" --set grafana.adminPassword="$(secret GRAFANA_PASSWORD)" >/dev/null
$K -n monitoring create configmap flash-sale-dashboard \
  --from-file=flash-sale.json="$ROOT_DIR/deploy/k8s/monitoring/flash-sale.json" --dry-run=client -o yaml \
  | $K label --local -f - grafana_dashboard=1 -o yaml | $K apply -f - >/dev/null
ok "helm release kps installed/upgraded"
$H upgrade --install prometheus-adapter prometheus-community/prometheus-adapter -n monitoring \
  -f "$ROOT_DIR/deploy/k8s/monitoring/prometheus-adapter.yaml" >/dev/null
ok "prometheus-adapter (custom metric reserve_inflight_requests for the HPA)"

step "7/9 Argo CD + in-cluster Git repo"
$K apply -n argocd --server-side --force-conflicts -f "https://raw.githubusercontent.com/argoproj/argo-cd/${ARGOCD_VERSION:-stable}/manifests/install.yaml" >/dev/null
if [[ "$($K -n argocd get cm argocd-cmd-params-cm -o jsonpath='{.data.server\.insecure}' 2>/dev/null)" != "true" ]]; then
  $K -n argocd patch cm argocd-cmd-params-cm --type merge -p '{"data":{"server.insecure":"true"}}' >/dev/null
  $K -n argocd rollout restart deploy/argocd-server >/dev/null 2>&1 || true
fi
$K apply -f "$ROOT_DIR/deploy/k8s/bootstrap/gitserver.yaml" >/dev/null
if [[ -n "$old_id" && "$old_id" != "$new_id" ]]; then
  $K -n gitops rollout restart deploy/gitserver >/dev/null 2>&1 || true
fi
wait_rollout gitops deploy/gitserver 300
"$ROOT_DIR/scripts/gitops-push.sh" --quiet
wait_rollout argocd deploy/argocd-server 600
wait_rollout argocd deploy/argocd-repo-server 600
wait_rollout argocd statefulset/argocd-application-controller 600
$K apply -f "$ROOT_DIR/deploy/k8s/argocd/applications.yaml" >/dev/null
ok "Argo CD syncing ticketing-infra and ticketing-app from the in-cluster repo"

step "8/9 Waiting for everything to become ready (first run pulls images: a few minutes)"
if [[ -n "$old_id" && "$old_id" != "$new_id" ]]; then
  warn "image changed → rolling restart of the app deployments"
  for a in "${APP_DEPLOYS[@]}"; do $K -n ticketing rollout restart "deploy/$a" >/dev/null 2>&1 || true; done
fi
for a in redis kafka postgres dynamodb "${APP_DEPLOYS[@]}" kafka-ui pgadmin dynamodb-admin redisinsight; do
  wait_rollout ticketing "deploy/$a" 900; ok "$a"
done
echo "$new_id" > "$RUN_DIR/image.id"
wait_rollout monitoring deploy/kps-grafana 600; ok "grafana"
wait_rollout monitoring statefulset/prometheus-kps-prometheus 600; ok "prometheus"

step "9/9 Port-forwards to localhost"
"$ROOT_DIR/scripts/ports.sh" start
"$ROOT_DIR/scripts/info.sh"
