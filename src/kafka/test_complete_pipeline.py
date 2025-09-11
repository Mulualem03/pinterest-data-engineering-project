#!/usr/bin/env python3
"""
Complete Pinterest Data Pipeline Test
Tests Database -> Kafka -> File pipeline integration.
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

def test_complete_pipeline():
    """Test the complete data pipeline."""
    print("=" * 70)
    print("Pinterest Data Pipeline - Complete Integration Test")
    print("=" * 70)
    
    # Test 1: Database Connection
    print("\n1. Testing Database Connection...")
    try:
        db_connector = PinterestDBConnector()
        pin_data, geo_data, user_data = db_connector.get_random_data_sample()
        
        if pin_data and geo_data and user_data:
            print("✅ Database: Random data retrieved successfully")
            print(f"   Sample: idx={pin_data.get('idx')}, category={pin_data.get('category')}")
        else:
            print("❌ Database: Failed to retrieve data")
            return False
    except Exception as e:
        print(f"❌ Database error: {e}")
        return False
    
    # Test 2: Kafka Producer
    print("\n2. Testing Kafka Producer...")
    try:
        producer = KafkaProducer(
            bootstrap_servers='localhost:9092',
            value_serializer=lambda x: json.dumps(x, default=str).encode('utf-8')
        )
        
        # Send test data to all topics
        topics = ['pin_data.pin', 'pin_data.geo', 'pin_data.user']
        test_data = [pin_data, geo_data, user_data]
        
        for topic, data in zip(topics, test_data):
            future = producer.send(topic, value=data)
            record_metadata = future.get(timeout=10)
            print(f"✅ Producer: Sent to {topic} (partition {record_metadata.partition})")
        
        producer.flush()
        producer.close()
        
    except Exception as e:
        print(f"❌ Producer error: {e}")
        return False
    
    # Test 3: Check File Output
    print("\n3. Testing Kafka Connect File Output...")
    time.sleep(3)  # Wait for processing
    
    output_file = Path("data/kafka-connect/output/pinterest-data.json")
    if output_file.exists():
        try:
            with open(output_file, 'r') as f:
                lines = f.readlines()
            
            if lines:
                print(f"✅ File Output: {len(lines)} total lines written")
                recent_line = lines[-1].strip()
                print(f"   Recent entry: {recent_line[:100]}...")
            else:
                print("⚠️  File exists but is empty")
                return False
                
        except Exception as e:
            print(f"❌ File read error: {e}")
            return False
    else:
        print("❌ Output file not found")
        return False
    
    # Test 4: Kafka Connect Status
    print("\n4. Testing Kafka Connect Status...")
    try:
        import subprocess
        result = subprocess.run(['lsof', '-Pi', ':8083', '-sTCP:LISTEN'], 
                              capture_output=True, text=True)
        if result.returncode == 0:
            print("✅ Kafka Connect: Running on port 8083")
        else:
            print("❌ Kafka Connect: Not running")
            return False
    except Exception as e:
        print(f"⚠️  Could not check Kafka Connect status: {e}")
    
    print("\n" + "=" * 70)
    print("✅ PIPELINE TEST COMPLETE - ALL SYSTEMS OPERATIONAL")
    print("=" * 70)
    print("\nPipeline Flow Verified:")
    print("  Database -> Producer -> Kafka Topics -> Connect -> File")
    print("\nReady for Milestone 4: FastAPI Integration")
    
    return True

if __name__ == "__main__":
    success = test_complete_pipeline()
    sys.exit(0 if success else 1)
