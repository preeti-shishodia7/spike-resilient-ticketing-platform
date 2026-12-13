#!/usr/bin/env bash
# make test: every package with the race detector, then the coverage gate: at least
# 80% per internal/ package. Not gated: cmd/ and tools/ (wiring and local tooling) and internal/emulator (the
# development-only UI, mock PSP pages and operator helpers).
set -euo pipefail
cd "$(dirname "$0")/.."
MIN=${COVERAGE_MIN:-80}
out=$(mktemp); trap 'rm -f "$out"' EXIT
go test -race -count=1 -cover ./... 2>&1 | grep -E '^(ok|FAIL|---|\?|panic)|coverage:' | tee "$out"
grep -qE '^(FAIL|panic)' "$out" && { echo "tests failed"; exit 1; }
fail=0
while read -r pkg pct; do
  case $pkg in ticketing/internal/emulator) continue ;; ticketing/internal/*) ;; *) continue ;; esac
  if awk -v p="$pct" -v m="$MIN" 'BEGIN{exit !(p < m)}'; then echo "coverage gate: $pkg $pct% < $MIN%"; fail=1; fi
done < <(awk '/^ok/ && /coverage:/ {for(i=1;i<=NF;i++) if($i=="coverage:") {sub("%","",$(i+1)); print $2, $(i+1)}}' "$out")
missing=$(go list ./internal/... | grep -v -e /internal/emulator$ | while read -r p; do grep -q "^ok[[:space:]]*$p[[:space:]].*coverage:" "$out" || echo "$p"; done)
[[ -n "$missing" ]] && { echo "coverage gate: no tests in:"; echo "$missing"; fail=1; }
(( fail == 0 )) && echo "coverage gate: every internal package ≥ $MIN%"
exit $fail
