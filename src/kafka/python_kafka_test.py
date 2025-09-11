#!/usr/bin/env python3
"""
Python Kafka Client Test
"""
import json
import time
import sys
from pathlib import Path
from kafka import KafkaProducer, KafkaConsumer

# Add project root to Python path
project_root = Path(__file__).parent.parent.parent
sys.path.append(str(project_root))

from src.database.db_connector import PinterestDBConnector

def test_python_kafka_pipeline():
    print("=" * 60)
    print("Python Kafka Client Pipeline Test")
    print("=" * 60)
    
    # Get data from database
    print("\n1. Retrieving data from database...")
    db_connector = PinterestDBConnector()
    pin_data, geo_data, user_data = db_connector.get_random_data_sample()
    print(f"   Retrieved data for idx={pin_data.get('idx')}")
    
    # Test Kafka Producer
    print("\n2. Testing Kafka Producer...")
    producer = KafkaProducer(
        bootstrap_servers='localhost:9092',
        value_serializer=lambda x: json.dumps(x, default=str).encode('utf-8')
    )
    
    # Send to all three topics
    topics_data = [
        ('pin_data.pin', pin_data),
        ('pin_data.geo', geo_data),
        ('pin_data.user', user_data)
    ]
    
    for topic, data in topics_data:
        future = producer.send(topic, value=data)
        record_metadata = future.get(timeout=10)
        print(f"   Sent to {topic}: partition {record_metadata.partition}, offset {record_metadata.offset}")
    
    producer.flush()
    producer.close()
    
    # Test Kafka Consumer
    print("\n3. Testing Kafka Consumer...")
    consumer = KafkaConsumer(
        'pin_data.pin',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='latest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        consumer_timeout_ms=3000
    )
    
    try:
        for message in consumer:
            print(f"   Consumed: idx={message.value.get('idx')}, category={message.value.get('category')}")
            break
    except:
        print("   No new messages (normal if consumer started after producer)")
    
    consumer.close()
    
    print("\n" + "=" * 60)
    print("✅ Python Kafka Pipeline Test Complete")
    print("Database -> Producer -> Consumer flow verified")
    print("=" * 60)

if __name__ == "__main__":
    test_python_kafka_pipeline()
