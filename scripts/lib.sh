# Shared settings for the local-stack scripts.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_DIR="$ROOT_DIR/.run"            # git-ignored: generated passwords, port-forward pids, logs
PROFILE="${COLIMA_PROFILE:-ticketing}"
CTX="colima-$PROFILE"
CPUS="${COLIMA_CPUS:-6}"
MEM="${COLIMA_MEMORY:-9}"
K="kubectl --context $CTX"
D="docker --context $CTX"
H="helm --kube-context $CTX"
IMAGE="ticketing/app:dev"
mkdir -p "$RUN_DIR"

# local port | namespace | service | service port | what
PORTS=(
  "8080|ticketing|emulator|8080|Emulator UI (test flows, load test, live scaling)"
  "3000|monitoring|kps-grafana|80|Grafana — dashboard \"Flash Sale — Overview\""
  "8088|argocd|argocd-server|80|Argo CD (GitOps sync, pods, HPA)"
  "9090|monitoring|kps-prometheus|9090|Prometheus"
  "8082|ticketing|kafka-ui|8080|Kafka UI (KRaft cluster, topic checkout.commands)"
  "5050|ticketing|pgadmin|80|pgAdmin (PostgreSQL orders)"
  "8001|ticketing|dynamodb-admin|8001|DynamoDB Admin (queue_tokens, order_status)"
  "5540|ticketing|redisinsight|5540|RedisInsight (inventory keys)"
  "8081|ticketing|purchase-service|8080|purchase-service (REST, direct)"
  "18089|gitops|gitserver|8080|Git repo watched by Argo CD"
)

c_bold=$'\033[1m'; c_dim=$'\033[2m'; c_grn=$'\033[32m'; c_cyn=$'\033[36m'; c_ylw=$'\033[33m'; c_red=$'\033[31m'; c_off=$'\033[0m'
step() { printf '\n%s▶ %s%s\n' "$c_bold$c_cyn" "$*" "$c_off"; }
ok()   { printf '  %s✔%s %s\n' "$c_grn" "$c_off" "$*"; }
warn() { printf '  %s!%s %s\n' "$c_ylw" "$c_off" "$*"; }
die()  { printf '  %s✘ %s%s\n' "$c_red" "$*" "$c_off"; exit 1; }

secret() { grep "^$1=" "$RUN_DIR/secrets.env" | cut -d= -f2-; }

# The Go deployments that run $IMAGE (namespace ticketing).
APP_DEPLOYS=(purchase-service auth-service webhook-service order-worker payment-result-worker loadgen emulator)

# Build $IMAGE into colima's docker: shared by up.sh (step 4) and redeploy.sh.
build_image() {
  # With Go on the host, cross-compile here and copy the binary in: compiling inside the
  # VM rebuilds every dependency and can starve the running cluster of memory.
  if command -v go >/dev/null 2>&1; then
    case "$($D info -f '{{.Architecture}}')" in aarch64|arm64) arch=arm64 ;; *) arch=amd64 ;; esac
    rm -rf "$ROOT_DIR/.bin" && mkdir -p "$ROOT_DIR/.bin"
    (cd "$ROOT_DIR" && GOOS=linux GOARCH=$arch CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o .bin/ ./cmd/... ./tools/emulator ./tools/loadgen ./tools/gitserver) \
      || die "go build failed"
    $D build -q -f "$ROOT_DIR/deploy/Dockerfile.prebuilt" -t "$IMAGE" "$ROOT_DIR/.bin" > "$RUN_DIR/build.log" 2>&1 \
      || { cat "$RUN_DIR/build.log"; die "image build failed"; }
  else
    $D build -f "$ROOT_DIR/deploy/Dockerfile" -t "$IMAGE" "$ROOT_DIR" > "$RUN_DIR/build.log" 2>&1 || { tail -30 "$RUN_DIR/build.log"; die "image build failed"; }
  fi
}

# The image ID the running pods were started from, and the one just built.
running_image_id() { cat "$RUN_DIR/image.id" 2>/dev/null || true; }
built_image_id() { $D image inspect -f '{{.Id}}' "$IMAGE"; }
