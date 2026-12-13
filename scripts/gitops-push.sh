#!/usr/bin/env bash
# Pushes deploy/k8s/{infra,services} to the in-cluster Git repo and asks Argo CD to refresh.
# Edit a manifest (e.g. HPA maxReplicas), run `make gitops-push`, watch Argo CD sync it.
source "$(dirname "$0")/lib.sh"

work=$(mktemp -d); trap 'rm -rf "$work"; [[ -n "${pf:-}" ]] && kill $pf 2>/dev/null || true' EXIT
cp -R "$ROOT_DIR/deploy/k8s/infra" "$ROOT_DIR/deploy/k8s/services" "$work/"

port=18089
if ! curl -fsS "http://127.0.0.1:$port/deploy.git/info/refs?service=git-upload-pack" >/dev/null 2>&1; then
  port=18099
  $K -n gitops port-forward svc/gitserver $port:8080 >/dev/null 2>&1 & pf=$!
  for _ in $(seq 1 30); do curl -fsS "http://127.0.0.1:$port/deploy.git/info/refs?service=git-upload-pack" >/dev/null 2>&1 && break; sleep 1; done
fi

git -C "$work" init -q -b main
git -C "$work" add -A
git -C "$work" -c user.name=local -c user.email=local@localhost commit -q -m "deploy $(date -u +%FT%TZ)"
# The forward may still point at a git-server pod that was just replaced: retry while it reconnects.
for try in 1 2 3 4 5 6; do
  git -C "$work" push -q --force "http://127.0.0.1:$port/deploy.git" main 2>"$work.err" && break
  [[ $try == 6 ]] && { cat "$work.err"; die "git push to the in-cluster repo failed (kubectl -n gitops logs deploy/gitserver)"; }
  sleep 3
done

for app in ticketing-infra ticketing-app; do
  $K -n argocd annotate application "$app" argocd.argoproj.io/refresh=hard --overwrite >/dev/null 2>&1 || true
done
[[ "${1:-}" == "--quiet" ]] || ok "manifests pushed; Argo CD refresh requested"
