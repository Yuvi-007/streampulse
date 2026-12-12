#!/usr/bin/env sh
set -eu

BOOTSTRAP_SERVER="${KAFKA_BOOTSTRAP_SERVERS:-kafka1:9092,kafka2:9092,kafka3:9092}"
MAX_RETRIES="${KAFKA_TOPIC_RETRIES:-30}"
RETRY_DELAY="${KAFKA_TOPIC_RETRY_DELAY:-2}"

create_topic() {
  topic="$1"
  partitions="$2"
  attempt=1

  while [ "$attempt" -le "$MAX_RETRIES" ]; do
    if /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER" --create --if-not-exists --topic "$topic" --partitions "$partitions" --replication-factor 3 --config min.insync.replicas=2; then
      echo "[kafka-init] Verified topic: $topic (partitions=$partitions, rf=3, min.insync.replicas=2)"
      return 0
    fi
    echo "[kafka-init] Waiting for brokers for $topic (attempt $attempt/$MAX_RETRIES)..."
    sleep "$RETRY_DELAY"

    attempt=$((attempt + 1))
  done

  echo "[kafka-init] Failed to create topic $topic after $MAX_RETRIES attempts" >&2
  return 1
}

create_topic "player_heartbeat" 6
create_topic "engagement_event" 3
create_topic "qoe_alerts" 3
create_topic "player_actions" 3
create_topic "cdn_commands" 1
create_topic "dead_letter" 1

