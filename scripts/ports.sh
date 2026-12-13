#!/usr/bin/env bash
# start | stop | heal the localhost port-forwards. Each runs in a retry loop, so it
# reconnects by itself when a pod is replaced (deploys, scale-down).
source "$(dirname "$0")/lib.sh"
PIDS="$RUN_DIR/port-forward.pids"

stop() {
  if [[ -f "$PIDS" ]]; then
    while read -r pid; do
      pkill -P "$pid" 2>/dev/null || true
      kill "$pid" 2>/dev/null || true
    done < "$PIDS"
    rm -f "$PIDS"
  fi
  # Forwards orphaned by an interrupted run (parent gone) still hold the ports; only this cluster's.
  pkill -f "kubectl --context $CTX -n [a-z]* port-forward --address 127.0.0.1" 2>/dev/null || true
}

listening() { lsof -nP -iTCP:"$1" -sTCP:LISTEN >/dev/null 2>&1; }

forward() { # lport ns svc sport
  nohup bash -c "while true; do $K -n $2 port-forward --address 127.0.0.1 svc/$3 $1:$4 >>'$RUN_DIR/pf-$3.log' 2>&1; sleep 1; done" >/dev/null 2>&1 &
  echo $! >> "$PIDS"
}

start() {
  stop
  for p in "${PORTS[@]}"; do
    IFS='|' read -r lport ns svc sport _ <<<"$p"
    if listening "$lport"; then
      warn "localhost:$lport is already in use — skipping $svc (free it and run: make ports)"; continue
    fi
    forward "$lport" "$ns" "$svc" "$sport"
  done
  sleep 3
  ok "port-forwards running (logs: .run/pf-*.log)"
}

# Restart only the forwards that are dead; leave the live ones alone. A forward between
# reconnects (pod replaced a moment ago) gets a few seconds before it counts as dead.
heal() {
  local dead=()
  for p in "${PORTS[@]}"; do
    IFS='|' read -r lport _ svc _ _ <<<"$p"
    listening "$lport" || dead+=("$p")
  done
  local fixed=0
  (( ${#dead[@]} )) || { ok "port-forwards alive"; return; }   # bash 3.2: no loop over an empty array
  sleep 3
  for p in "${dead[@]}"; do
    IFS='|' read -r lport ns svc sport _ <<<"$p"
    listening "$lport" && continue
    pkill -f "port-forward --address 127.0.0.1 svc/$svc $lport:" 2>/dev/null || true
    forward "$lport" "$ns" "$svc" "$sport"; warn "port-forward localhost:$lport ($svc) was dead → restarted"; fixed=1
  done
  (( fixed )) || ok "port-forwards alive"
}

case "${1:-start}" in
  start) start ;;
  heal) heal ;;
  stop) stop; ok "port-forwards stopped" ;;
  *) echo "usage: $0 start|stop|heal"; exit 2 ;;
esac
