#!/bin/bash
# scripts/manage_topics.sh - Manage Kafka topics for Pinterest data

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KAFKA_HOME="$PROJECT_ROOT/tools/kafka/kafka"

# Pinterest data topics (using underscores instead of periods)
TOPICS=("pin_data_pin" "pin_data_geo" "pin_data_user")

case "$1" in
    create)
        echo "============================================================"
        echo "Creating Pinterest Data Topics"
        echo "============================================================"
        
        for topic in "${TOPICS[@]}"; do
            echo "📝 Creating topic: $topic"
            $KAFKA_HOME/bin/kafka-topics.sh --create \
                --topic $topic \
                --bootstrap-server localhost:9092 \
                --partitions 3 \
                --replication-factor 1 \
                --config retention.ms=604800000 \
                --config segment.ms=86400000
            
            if [ $? -eq 0 ]; then
                echo "✅ Topic $topic created successfully"
            else
                echo "❌ Failed to create topic $topic"
            fi
            echo ""
        done
        ;;
        
    list)
        echo "============================================================"
        echo "Listing Pinterest Data Topics"
        echo "============================================================"
        $KAFKA_HOME/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
        ;;
        
    describe)
        echo "============================================================"
        echo "Describing Pinterest Data Topics"
        echo "============================================================"
        
        for topic in "${TOPICS[@]}"; do
            echo "📋 Topic Details: $topic"
            $KAFKA_HOME/bin/kafka-topics.sh --describe \
                --topic $topic \
                --bootstrap-server localhost:9092
            echo ""
        done
        ;;
        
    delete)
        echo "============================================================"
        echo "Deleting Pinterest Data Topics"
        echo "============================================================"
        
        # Delete old topics with periods
        OLD_TOPICS=("pin_data.pin" "pin_data.geo" "pin_data.user")
        for topic in "${OLD_TOPICS[@]}"; do
            echo "🗑️ Deleting old topic: $topic"
            $KAFKA_HOME/bin/kafka-topics.sh --delete \
                --topic $topic \
                --bootstrap-server localhost:9092 2>/dev/null || echo "Topic $topic not found"
        done
        
        # Delete new topics with underscores
        for topic in "${TOPICS[@]}"; do
            echo "🗑️ Deleting topic: $topic"
            $KAFKA_HOME/bin/kafka-topics.sh --delete \
                --topic $topic \
                --bootstrap-server localhost:9092 2>/dev/null || echo "Topic $topic not found"
        done
        ;;
        
    *)
        echo "Usage: $0 {create|list|describe|delete}"
        echo ""
        echo "Commands:"
        echo "  create   - Create all Pinterest data topics"
        echo "  list     - List all topics"
        echo "  describe - Show detailed topic information"
        echo "  delete   - Delete all Pinterest data topics"
        exit 1
        ;;
esac
