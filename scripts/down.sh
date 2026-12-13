#!/usr/bin/env bash
# down: stop port-forwards and the VM (state is kept, `make up` resumes).
# destroy: delete the colima profile entirely.
source "$(dirname "$0")/lib.sh"
"$ROOT_DIR/scripts/ports.sh" stop || true
if [[ "${1:-}" == "--destroy" ]]; then
  colima delete --profile "$PROFILE" --force && rm -rf "$RUN_DIR" && ok "colima '$PROFILE' deleted"
else
  colima stop --profile "$PROFILE" && ok "colima '$PROFILE' stopped (make up to resume)"
fi
