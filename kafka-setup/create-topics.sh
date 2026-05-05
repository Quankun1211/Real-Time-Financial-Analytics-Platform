#!/bin/bash
# ─────────────────────────────────────────────────────────────────
# Kafka Topic Initialisation Script
# Runs once at startup to create all required topics
# ─────────────────────────────────────────────────────────────────

set -e

BOOTSTRAP="kafka:9092"
PARTITIONS=3
REPLICATION=1

echo "⏳ Waiting for Kafka to be ready..."
# Poll until the broker accepts connections
until kafka-topics --bootstrap-server "$BOOTSTRAP" --list > /dev/null 2>&1; do
  echo "   Kafka not ready yet, retrying in 3s..."
  sleep 3
done

echo "✅ Kafka is ready. Creating topics..."

create_topic() {
  local topic=$1
  local partitions=${2:-$PARTITIONS}
  local retention_ms=${3:-86400000}   # default 24 h

  if kafka-topics --bootstrap-server "$BOOTSTRAP" --list | grep -q "^${topic}$"; then
    echo "   ⚠️  Topic '${topic}' already exists — skipping."
  else
    kafka-topics --bootstrap-server "$BOOTSTRAP" \
      --create \
      --topic "$topic" \
      --partitions "$partitions" \
      --replication-factor "$REPLICATION" \
      --config "retention.ms=${retention_ms}"
    echo "   ✅ Created topic: ${topic}"
  fi
}

# Raw incoming transactions (high-throughput)
create_topic "transactions" 3 86400000

# Processed & enriched records written by the processor
create_topic "processed_transactions" 3 86400000

# Fraud / anomaly alerts (low-volume, keep longer)
create_topic "fraud_alerts" 1 604800000

echo ""
echo "📋 Current topics:"
kafka-topics --bootstrap-server "$BOOTSTRAP" --list

echo ""
echo "🎉 Kafka topic setup complete."
