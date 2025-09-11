#!/bin/bash
# scripts/manage_kafka_connect.sh - Manage Kafka Connect for Pinterest data

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KAFKA_HOME="$PROJECT_ROOT/tools/kafka/kafka"
CONNECT_CONFIG="$PROJECT_ROOT/config/kafka-connect"

case "$1" in
    start)
        echo "============================================================"
        echo "Starting Kafka Connect for Pinterest Data Pipeline"
        echo "============================================================"
        
        # Check if Kafka is running
        if ! lsof -Pi :9092 -sTCP:LISTEN -t >/dev/null 2>&1; then
            echo "❌ Kafka is not running. Please start Kafka first:"
            echo "   ./scripts/start_kafka.sh"
            exit 1
        fi
        
        echo "🚀 Starting Kafka Connect..."
        nohup $KAFKA_HOME/bin/connect-standalone.sh \
            $CONNECT_CONFIG/connect-standalone.properties \
            $CONNECT_CONFIG/pinterest-file-sink.properties \
            > logs/kafka-connect.log 2>&1 &
            
        echo "Kafka Connect PID: $!"
        sleep 5
        
        # Check if Kafka Connect is running
        if lsof -Pi :8083 -sTCP:LISTEN -t >/dev/null 2>&1; then
            echo "✅ Kafka Connect started successfully"
            echo "📊 REST API: http://localhost:8083"
            echo "📝 Logs: logs/kafka-connect.log"
            echo "📁 Output: data/kafka-connect/output/pinterest-data.json"
        else
            echo "❌ Failed to start Kafka Connect"
            echo "Check logs: logs/kafka-connect.log"
            exit 1
        fi
        ;;
        
    stop)
        echo "🛑 Stopping Kafka Connect..."
        pkill -f "connect-standalone.sh"
        echo "✅ Kafka Connect stopped"
        ;;
        
    status)
        echo "============================================================"
        echo "Kafka Connect Status"
        echo "============================================================"
        
        if lsof -Pi :8083 -sTCP:LISTEN -t >/dev/null 2>&1; then
            echo "✅ Kafka Connect is running on port 8083"
        else
            echo "❌ Kafka Connect is not running"
        fi
        ;;
        
    *)
        echo "Usage: $0 {start|stop|status}"
        exit 1
        ;;
esac
