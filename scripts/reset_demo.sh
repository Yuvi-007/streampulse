#!/usr/bin/env bash
# Return the live demo to a clean 10k-session baseline in < 30 s.
# Clears live hot-store state only; rec:*, catalog:*, recent:*, metrics:*, the Parquet lake,
# Spark checkpoints and every named Docker volume are left untouched.
#
# Usage: scripts/reset_demo.sh
# Env:   SIM_URL (default http://localhost:8001)
set -euo pipefail
cd "$(dirname "$0")/.."

SIM_URL="${SIM_URL:-http://localhost:8001}"
# Live state written during a demo run (PROJECT_RULES.md §13 + transient ml-scorer state).
PATTERNS=("snap:*" "alerts:*" "atrisk:*" "session:*" "recovered:count")

log() { printf '[%s] %s\n' "$(date -u +%H:%M:%S)" "$*"; }

# Reset the simulator first so it stops feeding surge/fault traffic while we clear keys.
log "Resetting simulator via $SIM_URL/control/reset"
if curl -fsS -m 10 -X POST "$SIM_URL/control/reset" >/dev/null; then
  log "Simulator back to baseline"
else
  log "WARN: simulator reset failed (is the stream profile up?) - continuing with Redis cleanup"
fi

# SCAN + UNLINK instead of KEYS/FLUSHALL: non-blocking and keeps ALS recs and the catalogue.
for pattern in "${PATTERNS[@]}"; do
  count="$(docker exec sp-redis sh -c \
    "redis-cli --scan --pattern '$pattern' | tee /tmp/reset_keys | xargs -r redis-cli UNLINK >/dev/null; wc -l < /tmp/reset_keys" \
    | tr -d '\r[:space:]')"
  log "Cleared $pattern ($count keys)"
done

log "Done. Spark repopulates snap:* within one trigger (~2 s)."
