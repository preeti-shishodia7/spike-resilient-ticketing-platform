#!/usr/bin/env bash
# Fast path after a Go change: rebuild the image (as `make up` step 4 does) and restart the
# Go deployments only. No VM, Helm, Argo CD, Git server, monitoring or credential steps.
# SVC=order-worker,emulator restarts only those; without SVC, every deployment in APP_DEPLOYS.
source "$(dirname "$0")/lib.sh"

$K get --raw=/readyz >/dev/null 2>&1 || die "cluster '$CTX' is not running — run: make up"

if [[ -n "${SVC:-}" ]]; then
  IFS=',' read -r -a targets <<<"$SVC"
  for t in "${targets[@]}"; do
    [[ " ${APP_DEPLOYS[*]} " == *" $t "* ]] || die "unknown SVC '$t' — one of: ${APP_DEPLOYS[*]}"
  done
else
  targets=("${APP_DEPLOYS[@]}")
fi

step "Build $IMAGE"
build_image
new_id=$(built_image_id)
ok "$IMAGE ${new_id:7:12}"

# Restart only targets whose pods run another image (the ID each running container reports).
stale=()
for t in "${targets[@]}"; do
  ids=$($K -n ticketing get pods -l "app=$t" -o jsonpath='{range .items[*]}{.status.containerStatuses[0].imageID}{"\n"}{end}')
  if [[ -z "$ids" ]] || grep -qv "${new_id#sha256:}" <<<"$ids"; then stale+=("$t"); fi
done
if (( ${#stale[@]} == 0 )); then
  ok "image unchanged for ${targets[*]} — nothing restarted"
else
  step "Restart: ${stale[*]}"
  for t in "${stale[@]}"; do $K -n ticketing rollout restart "deploy/$t" >/dev/null; done
  for t in "${stale[@]}"; do
    $K -n ticketing rollout status "deploy/$t" --timeout=600s >/dev/null || die "$t not ready — try: $K -n ticketing get pods"
    ok "$t"
  done
fi
if [[ -z "${SVC:-}" ]]; then echo "$new_id" > "$RUN_DIR/image.id"; fi   # make up then skips its own restart
"$ROOT_DIR/scripts/ports.sh" heal
# A forward to a replaced pod reconnects within seconds; wait so the UI answers when this returns.
for _ in $(seq 1 30); do curl -sf -o /dev/null http://127.0.0.1:8080/readyz && exit 0; sleep 1; done
warn "localhost:8080 not answering yet — run: make ports"
