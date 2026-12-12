#!/usr/bin/env sh
# Creates the 6 contract topics (contracts/topics.json, PROJECT_RULES.md section 5) idempotently.
# Run by the one-shot `kafka-init` service (apache/kafka:4.1.2) after all 3 brokers are healthy:
#   docker compose -f infra/docker-compose.yml --profile core up kafka-init
# Re-running is safe: existing topics are skipped and their min.insync.replicas is re-asserted.
set -eu

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka1:9092,kafka2:9092,kafka3:9092}"
KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
RF=3
MIN_ISR=2
WAIT_SECONDS="${KAFKA_INIT_WAIT_SECONDS:-120}"

log() { echo "[kafka-init] $(date -u +%Y-%m-%dT%H:%M:%SZ) $*"; }

# Healthchecks only prove the TCP port is open; wait until the KRaft quorum answers metadata requests.
log "Waiting for cluster at $BOOTSTRAP"
elapsed=0
until "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list >/dev/null 2>&1; do
  elapsed=$((elapsed + 2))
  if [ "$elapsed" -ge "$WAIT_SECONDS" ]; then
    log "ERROR: cluster not reachable after ${WAIT_SECONDS}s"
    exit 1
  fi
  sleep 2
done
log "Cluster reachable"

# name:partitions  (key per topic is a producer concern, documented in contracts/topics.json)
TOPICS="player_heartbeat:6 engagement_event:3 qoe_alerts:3 player_actions:3 cdn_commands:1 dead_letter:1"

for spec in $TOPICS; do
  name="${spec%%:*}"
  partitions="${spec##*:}"
  "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor "$RF" \
    --config min.insync.replicas="$MIN_ISR"
  # --if-not-exists ignores --config for a pre-existing topic, so pin it explicitly as well.
  "$KAFKA_BIN/kafka-configs.sh" --bootstrap-server "$BOOTSTRAP" --alter \
    --entity-type topics --entity-name "$name" \
    --add-config min.insync.replicas="$MIN_ISR" >/dev/null
  log "OK $name (partitions=$partitions rf=$RF min.insync.replicas=$MIN_ISR)"
done

log "Topic layout:"
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --exclude-internal

# Fail the init container if any contract topic is missing.
existing="$("$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list)"
for spec in $TOPICS; do
  name="${spec%%:*}"
  echo "$existing" | grep -qx "$name" || { log "ERROR: topic $name missing"; exit 1; }
done
log "All 6 contract topics present"
