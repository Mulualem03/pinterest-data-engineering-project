"""
Kafka Service for Pinterest API
Handles Kafka producer/consumer operations for the Pinterest data pipeline.
"""
import json
import logging
from typing import Dict, Any, Optional
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError
import asyncio
from concurrent.futures import ThreadPoolExecutor

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class PinterestKafkaService:
    """Service class for handling Kafka operations in the Pinterest API."""
    
    def __init__(self, bootstrap_servers: str = "localhost:9092"):
        """Initialize Kafka service with connection parameters."""
        self.bootstrap_servers = bootstrap_servers
        self.topics = {
            "pin": "pin_data.pin",
            "geo": "pin_data.geo", 
            "user": "pin_data.user"
        }
        self.producer = None
        self.executor = ThreadPoolExecutor(max_workers=3)
        
    def _get_producer(self) -> KafkaProducer:
        """Get or create Kafka producer with proper configuration."""
        if not self.producer:
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=self.bootstrap_servers,
                    value_serializer=lambda x: json.dumps(x, default=str).encode('utf-8'),
                    key_serializer=lambda x: x.encode('utf-8') if x else None,
                    client_id="pinterest_api_producer",
                    acks='all',  # Wait for acknowledgment from all replicas
                    retries=3,   # Retry failed sends
                    batch_size=16384,
                    linger_ms=10,  # Wait up to 10ms for batching
                    buffer_memory=33554432,
                    compression_type=None
                )
                logger.info("Kafka producer initialized successfully")
            except Exception as e:
                logger.error(f"Failed to initialize Kafka producer: {e}")
                raise
        return self.producer
    
    async def send_pinterest_data(self, pin_data: Dict[str, Any], 
                                geo_data: Dict[str, Any], 
                                user_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Send Pinterest data to appropriate Kafka topics asynchronously.
        
        Args:
            pin_data: Pinterest post data
            geo_data: Geolocation data
            user_data: User data
            
        Returns:
            Dict containing send results for each topic
        """
        loop = asyncio.get_event_loop()
        
        try:
            # Prepare data payloads
            payloads = [
                (self.topics["pin"], pin_data, "pin"),
                (self.topics["geo"], geo_data, "geo"), 
                (self.topics["user"], user_data, "user")
            ]
            
            results = {}
            producer = self._get_producer()
            
            # Send to all topics concurrently
            futures = []
            for topic, data, data_type in payloads:
                future = loop.run_in_executor(
                    self.executor, 
                    self._send_to_topic, 
                    producer, topic, data, data_type
                )
                futures.append((data_type, future))
            
            # Wait for all sends to complete
            for data_type, future in futures:
                result = await future
                results[data_type] = result
            
            # Ensure all messages are sent
            await loop.run_in_executor(self.executor, producer.flush)
            
            logger.info(f"Successfully sent data to {len(results)} topics")
            return {
                "status": "success",
                "results": results,
                "topics_count": len(results)
            }
            
        except Exception as e:
            logger.error(f"Failed to send Pinterest data: {e}")
            return {
                "status": "error", 
                "error": str(e),
                "results": {}
            }
    
    def _send_to_topic(self, producer: KafkaProducer, topic: str, 
                      data: Dict[str, Any], data_type: str) -> Dict[str, Any]:
        """Send data to a specific Kafka topic (synchronous)."""
        try:
            # Use idx as key if available for better partitioning
            key = str(data.get('idx', '')) if data.get('idx') else None
            
            future = producer.send(
                topic=topic,
                value=data,
                key=key
            )
            
            # Get the record metadata
            record_metadata = future.get(timeout=30)
            
            return {
                "topic": topic,
                "partition": record_metadata.partition,
                "offset": record_metadata.offset,
                "timestamp": record_metadata.timestamp,
                "data_type": data_type
            }
            
        except KafkaError as e:
            logger.error(f"Kafka error sending to {topic}: {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error sending to {topic}: {e}")
            raise
    
    async def get_recent_data(self, topic_type: str = "pin", 
                            count: int = 10) -> Dict[str, Any]:
        """
        Get recent data from a specific Kafka topic.
        
        Args:
            topic_type: Type of topic (pin, geo, user)
            count: Number of messages to retrieve
            
        Returns:
            Dict containing retrieved messages
        """
        if topic_type not in self.topics:
            return {
                "status": "error",
                "error": f"Invalid topic type: {topic_type}",
                "data": []
            }
        
        topic = self.topics[topic_type]
        loop = asyncio.get_event_loop()
        
        try:
            messages = await loop.run_in_executor(
                self.executor,
                self._consume_recent_messages,
                topic, count
            )
            
            return {
                "status": "success",
                "topic": topic,
                "count": len(messages),
                "data": messages
            }
            
        except Exception as e:
            logger.error(f"Failed to get recent data from {topic}: {e}")
            return {
                "status": "error",
                "error": str(e),
                "data": []
            }
    
    def _consume_recent_messages(self, topic: str, count: int) -> list:
        """Consume recent messages from a topic (synchronous)."""
        consumer = None
        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=self.bootstrap_servers,
                auto_offset_reset='latest',
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                consumer_timeout_ms=5000,
                client_id="pinterest_api_consumer"
            )
            
            messages = []
            for message in consumer:
                messages.append({
                    "topic": message.topic,
                    "partition": message.partition,
                    "offset": message.offset,
                    "timestamp": message.timestamp,
                    "data": message.value
                })
                
                if len(messages) >= count:
                    break
            
            return messages
            
        except Exception as e:
            logger.error(f"Error consuming from {topic}: {e}")
            return []
        finally:
            if consumer:
                consumer.close()
    
    def health_check(self) -> Dict[str, Any]:
        """Check Kafka service health."""
        try:
            producer = self._get_producer()
            # Try to get cluster metadata
            metadata = producer.bootstrap_connected()
            
            available_topics = []
            for topic in self.topics.values():
                if topic in metadata.topics:
                    available_topics.append(topic)
            
            return {
                "status": "healthy",
                "bootstrap_servers": self.bootstrap_servers,
                "available_topics": available_topics,
                "topics_count": len(available_topics)
            }
            
        except Exception as e:
            logger.error(f"Kafka health check failed: {e}")
            return {
                "status": "unhealthy",
                "error": str(e),
                "available_topics": []
            }
    
    def close(self):
        """Clean up Kafka connections."""
        if self.producer:
            try:
                self.producer.flush()
                self.producer.close()
                logger.info("Kafka producer closed successfully")
            except Exception as e:
                logger.error(f"Error closing Kafka producer: {e}")
        
        self.executor.shutdown(wait=True)
