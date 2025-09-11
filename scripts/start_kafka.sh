#!/bin/bash
# scripts/start_kafka.sh - Start Kafka infrastructure

set -e

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KAFKA_HOME="$PROJECT_ROOT/tools/kafka/kafka"
CONFIG_DIR="$PROJECT_ROOT/config/kafka"

echo "============================================================"
echo "Starting Pinterest Data Engineering - Kafka Infrastructure"
echo "============================================================"

# Check if Kafka is installed
if [ ! -d "$KAFKA_HOME" ]; then
    echo "❌ Kafka not found at $KAFKA_HOME"
    echo "Please run the Kafka installation steps first."
    exit 1
fi

# Function to check if a port is in use
check_port() {
    if lsof -Pi :$1 -sTCP:LISTEN -t >/dev/null 2>&1; then
        return 0
    else
        return 1
    fi
}

# Start Zookeeper
echo "🚀 Starting Zookeeper..."
if check_port 2181; then
    echo "⚠️  Zookeeper already running on port 2181"
else
    nohup $KAFKA_HOME/bin/zookeeper-server-start.sh $CONFIG_DIR/zookeeper.properties > logs/zookeeper.log 2>&1 &
    echo "Zookeeper PID: $!"
    sleep 3
    
    if check_port 2181; then
        echo "✅ Zookeeper started successfully"
    else
        echo "❌ Failed to start Zookeeper"
        exit 1
    fi
fi

# Start Kafka Server
echo "🚀 Starting Kafka Server..."
if check_port 9092; then
    echo "⚠️  Kafka already running on port 9092"
else
    nohup $KAFKA_HOME/bin/kafka-server-start.sh $CONFIG_DIR/server.properties > logs/kafka.log 2>&1 &
    echo "Kafka PID: $!"
    sleep 5
    
    if check_port 9092; then
        echo "✅ Kafka started successfully"
    else
        echo "❌ Failed to start Kafka"
        exit 1
    fi
fi

echo ""
echo "============================================================"
echo "✅ Kafka Infrastructure Started Successfully"
echo "============================================================"
echo "Zookeeper: localhost:2181"
echo "Kafka:     localhost:9092"
echo ""
echo "Logs:"
echo "  Zookeeper: logs/zookeeper.log"
echo "  Kafka:     logs/kafka.log"
echo ""
echo "To stop services, run: ./scripts/stop_kafka.sh"
echo "============================================================"
