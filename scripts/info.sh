#!/usr/bin/env bash
# Prints where everything runs and the credentials to log in.
source "$(dirname "$0")/lib.sh"

argo_pw=$($K -n argocd get secret argocd-initial-admin-secret -o jsonpath='{.data.password}' 2>/dev/null | base64 -d || echo "(not ready yet)")

printf '\n%s══════════════════ Flash-sale local stack is up ══════════════════%s\n\n' "$c_bold$c_grn" "$c_off"
printf '%s%-28s %-34s %s%s\n' "$c_bold" "URL" "WHAT" "LOGIN" "$c_off"
for p in "${PORTS[@]}"; do
  IFS='|' read -r lport ns svc sport what <<<"$p"
  case $svc in
    kps-grafana)    login="admin / $(secret GRAFANA_PASSWORD)" ;;
    argocd-server)  login="admin / $argo_pw" ;;
    pgadmin)        login="admin@example.com / $(secret PGADMIN_PASSWORD)" ;;
    *)              login="—" ;;
  esac
  printf '%s%-28s%s %-34s %s\n' "$c_cyn" "http://localhost:$lport" "$c_off" "${what%% (*}" "$login"
done
cat <<EOF

${c_bold}Inside pgAdmin${c_off}   server "ticketing (orders)" → password: $(secret POSTGRES_PASSWORD)
${c_bold}PostgreSQL${c_off}       host postgres:5432  db/user ticketing  password $(secret POSTGRES_PASSWORD)
${c_bold}Redis${c_off}            redis:6379 (no auth, cluster-internal)   ${c_bold}Kafka${c_off} kafka:9092 (KRaft, no ZooKeeper)
${c_bold}DynamoDB Local${c_off}   http://dynamodb:8000 (any key/secret, region us-east-1)

${c_bold}Try it${c_off}
  1. Open the emulator  →  http://localhost:8080   (buy flow, chaos, spike test, live pods)
  2. Open Grafana       →  http://localhost:3000   (home = "Flash Sale — Overview")
  3. make loadtest      →  spike 3,000 rps for 3 min; watch pods scale in Argo CD / Grafana
     watch: kubectl --context $CTX -n ticketing get hpa,pods -w

${c_dim}make info · make ports · make status · make gitops-push · make down (stop VM) · make destroy${c_off}
EOF
