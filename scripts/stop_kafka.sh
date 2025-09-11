#!/bin/bash
# scripts/stop_kafka.sh - Stop Kafka infrastructure

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KAFKA_HOME="$PROJECT_ROOT/tools/kafka/kafka"

echo "============================================================"
echo "Stopping Pinterest Data Engineering - Kafka Infrastructure"
echo "============================================================"

# Stop Kafka Server
echo "🛑 Stopping Kafka Server..."
$KAFKA_HOME/bin/kafka-server-stop.sh

# Stop Zookeeper
echo "🛑 Stopping Zookeeper..."
$KAFKA_HOME/bin/zookeeper-server-stop.sh

# Clean up log directories
echo "🧹 Cleaning up temporary files..."
rm -rf /tmp/kafka-logs
rm -rf /tmp/zookeeper

echo "✅ Kafka Infrastructure Stopped Successfully"
