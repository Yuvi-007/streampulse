#!/usr/bin/env bash
# Drill D1: stop one Kafka broker, prove the cluster keeps serving with min.insync.replicas=2,
# restart it, wait for full ISR, then compare produced vs processed over the drill window.
#
# Usage: scripts/chaos_kill_broker.sh [kafka1|kafka2|kafka3]   (default: kafka3)
# Env:   DOWN_SECONDS (default 60), DRAIN_SECONDS (default 30)
set -euo pipefail
cd "$(dirname "$0")/.."

# Git Bash rewrites /opt/... args into Windows paths; docker exec needs them untouched.
export MSYS_NO_PATHCONV=1

BROKER="${1:-kafka3}"
DOWN_SECONDS="${DOWN_SECONDS:-60}"
DRAIN_SECONDS="${DRAIN_SECONDS:-30}"
TOPICS_CLI=/opt/kafka/bin/kafka-topics.sh

case "$BROKER" in
  kafka1|kafka2|kafka3) ;;
  *) echo "Unknown broker '$BROKER' (expected kafka1|kafka2|kafka3)" >&2; exit 2 ;;
esac

# Run Kafka CLI from a broker that stays up.
case "$BROKER" in
  kafka1) PROBE=kafka2 ;;
  *)      PROBE=kafka1 ;;
esac

log() { printf '[%s] %s\n' "$(date -u +%H:%M:%S)" "$*"; }

topics() { docker exec "sp-$PROBE" "$TOPICS_CLI" --bootstrap-server "$PROBE:9092" --describe "$@"; }

counter() { docker exec sp-redis redis-cli HGET "$1" "$2" | tr -d '\r'; }

# Fails if any partition is leaderless or has fewer in-sync replicas than min.insync.replicas.
assert_cluster_serving() {
  local unavailable under_min
  unavailable="$(topics --unavailable-partitions)"
  under_min="$(topics --under-min-isr-partitions)"
  if [ -n "$unavailable" ] || [ -n "$under_min" ]; then
    log "FAIL: cluster not serving all partitions with ISR >= 2"
    [ -n "$unavailable" ] && printf 'Unavailable:\n%s\n' "$unavailable"
    [ -n "$under_min" ] && printf 'Under min ISR:\n%s\n' "$under_min"
    return 1
  fi
}

wait_healthy() {
  local status
  for _ in $(seq 1 60); do
    status="$(docker inspect -f '{{.State.Health.Status}}' "sp-$1" 2>/dev/null || true)"
    [ "$status" = "healthy" ] && return 0
    sleep 2
  done
  log "FAIL: sp-$1 did not become healthy"; return 1
}

wait_full_isr() {
  for _ in $(seq 1 60); do
    [ -z "$(topics --under-replicated-partitions)" ] && return 0
    sleep 2
  done
  log "FAIL: partitions still under-replicated after restart"; return 1
}

log "Pre-check: all brokers serving"
assert_cluster_serving
produced_start="$(counter metrics:sim produced_total)"
processed_start="$(counter metrics:stream processed_total)"

log "Stopping $BROKER (sp-$BROKER)"
docker stop "sp-$BROKER" >/dev/null
sleep 10  # let the controller move leadership off the dead broker

log "Broker down: verifying every partition still has a leader and ISR >= 2"
assert_cluster_serving
topics --exclude-internal | grep -E 'Partition:' | sed 's/^[[:space:]]*/  /'

log "Holding $BROKER down for ${DOWN_SECONDS}s"
sleep "$DOWN_SECONDS"
assert_cluster_serving

log "Restarting $BROKER"
docker start "sp-$BROKER" >/dev/null
wait_healthy "$BROKER"
wait_full_isr
log "$BROKER back, ISR fully restored"

log "Draining for ${DRAIN_SECONDS}s"
sleep "$DRAIN_SECONDS"
produced_end="$(counter metrics:sim produced_total)"
processed_end="$(counter metrics:stream processed_total)"

if [ -z "$produced_start" ] || [ -z "$processed_start" ] || [ -z "$produced_end" ] || [ -z "$processed_end" ]; then
  log "PASS (cluster survived) - counter check skipped: metrics:sim/metrics:stream not populated yet"
  exit 0
fi

# Totals may be stored as floats; awk handles both.
read -r delta_produced delta_processed < <(awk -v a="$produced_start" -v b="$produced_end" \
  -v c="$processed_start" -v d="$processed_end" 'BEGIN { printf "%d %d\n", b - a, d - c }')
log "delta_produced=$delta_produced delta_processed=$delta_processed"

if [ "$delta_processed" -ge "$delta_produced" ]; then
  log "PASS: no data lost while $BROKER was down"
else
  log "FAIL: processed trails produced by $((delta_produced - delta_processed)) events (raise DRAIN_SECONDS if lag is still draining)"
  exit 1
fi
