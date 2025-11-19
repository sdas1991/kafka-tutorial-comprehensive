"""
Kafka Producer Examples in Python

Demonstrates:
1. Simple synchronous producer
2. Asynchronous producer with callbacks
3. Producer with partitioning
4. Idempotent producer
5. Production-ready producer class

Requirements:
    pip install kafka-python confluent-kafka
"""

from kafka import KafkaProducer
from kafka.errors import KafkaError
import json
import logging
import time
from typing import Optional, Dict, Any

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = ['localhost:9092']
TOPIC_NAME = 'user-events'


# ===================================
# Example 1: Simple Synchronous Producer
# ===================================
def simple_sync_producer():
    """
    Basic producer that waits for acknowledgment
    """
    logger.info("=== Simple Synchronous Producer ===")

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    try:
        for i in range(10):
            message = {'message_id': i, 'text': f'Message {i}'}

            # Synchronous send - blocks until acknowledged
            future = producer.send(TOPIC_NAME, value=message)
            record_metadata = future.get(timeout=10)

            logger.info(f"Sent: {message} -> Partition: {record_metadata.partition}, "
                       f"Offset: {record_metadata.offset}")

    except KafkaError as e:
        logger.error(f"Failed to send message: {e}")
    finally:
        producer.close()


# ===================================
# Example 2: Asynchronous Producer with Callback
# ===================================
def async_producer_with_callback():
    """
    High-performance async producer
    """
    logger.info("=== Asynchronous Producer with Callback ===")

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        # Performance optimizations
        compression_type='snappy',
        linger_ms=10,  # Wait up to 10ms for batching
        batch_size=32768,  # 32KB
        acks='all'  # Wait for all replicas
    )

    def on_send_success(record_metadata):
        logger.debug(f"Message delivered: partition={record_metadata.partition}, "
                    f"offset={record_metadata.offset}")

    def on_send_error(excp):
        logger.error(f"Message delivery failed: {excp}")

    try:
        for i in range(100):
            message = {
                'user_id': f'user-{i % 10}',
                'action': 'click',
                'timestamp': int(time.time() * 1000)
            }

            # Asynchronous send with callbacks
            producer.send(TOPIC_NAME, value=message) \
                .add_callback(on_send_success) \
                .add_errback(on_send_error)

        # Wait for all messages to be sent
        producer.flush()
        logger.info("All 100 messages sent asynchronously")

    finally:
        producer.close()


# ===================================
# Example 3: Producer with Key (Partitioning)
# ===================================
def producer_with_key():
    """
    Messages with same key go to same partition
    """
    logger.info("=== Producer with Key (Partition Ordering) ===")

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode('utf-8'),
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    try:
        users = ['user1', 'user2', 'user3']

        for i in range(30):
            user_id = users[i % len(users)]
            message = {
                'user_id': user_id,
                'action': 'click',
                'item': f'item-{i}'
            }

            # Key ensures ordering per user
            future = producer.send(TOPIC_NAME, key=user_id, value=message)
            metadata = future.get(timeout=10)

            logger.info(f"User {user_id} -> Partition {metadata.partition}, "
                       f"Offset {metadata.offset}")

    finally:
        producer.close()


# ===================================
# Example 4: Custom Partitioner
# ===================================
from kafka.partitioner.default import DefaultPartitioner

class VIPPartitioner:
    """
    Custom partitioner: VIP users go to partition 0
    """
    def __init__(self, partitions):
        self.partitions = partitions

    def __call__(self, key, all_partitions, available_partitions):
        if key and key.decode('utf-8').startswith('VIP-'):
            return 0  # VIP users to partition 0

        # Others use default partitioning
        return hash(key) % len(all_partitions)


def custom_partitioner_producer():
    """
    Producer with custom partitioning logic
    """
    logger.info("=== Custom Partitioner Producer ===")

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode('utf-8'),
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        partitioner=VIPPartitioner
    )

    try:
        users = ['user-1', 'VIP-alice', 'user-2', 'VIP-bob', 'user-3']

        for user_id in users:
            message = {'user_id': user_id, 'action': 'purchase'}
            future = producer.send('orders', key=user_id, value=message)
            metadata = future.get(timeout=10)

            logger.info(f"{user_id} -> Partition {metadata.partition}")

    finally:
        producer.close()


# ===================================
# Example 5: Production-Ready Producer Class
# ===================================
class ProductionKafkaProducer:
    """
    Production-ready Kafka producer with:
    - Error handling
    - Retry logic
    - Metrics
    - Graceful shutdown
    """

    def __init__(
        self,
        bootstrap_servers: list,
        topic: str,
        **kwargs
    ):
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            # Idempotent producer settings
            enable_idempotence=True,
            acks='all',
            retries=2147483647,  # Max retries
            max_in_flight_requests_per_connection=5,
            # Performance settings
            compression_type='lz4',
            linger_ms=10,
            batch_size=32768,
            **kwargs
        )

        # Metrics
        self.messages_sent = 0
        self.messages_failed = 0

    def send(self, key: Optional[str], value: Dict[Any, Any]) -> bool:
        """
        Send message with error handling
        """
        try:
            future = self.producer.send(self.topic, key=key, value=value)
            future.add_callback(self._on_success)
            future.add_errback(self._on_error)
            return True

        except Exception as e:
            logger.error(f"Failed to send message: {e}")
            self.messages_failed += 1
            return False

    def _on_success(self, metadata):
        """Callback for successful sends"""
        self.messages_sent += 1
        logger.debug(f"Message sent: partition={metadata.partition}, "
                    f"offset={metadata.offset}")

    def _on_error(self, exc):
        """Callback for failed sends"""
        self.messages_failed += 1
        logger.error(f"Message failed: {exc}")

    def flush(self):
        """Ensure all messages are sent"""
        self.producer.flush()

    def close(self):
        """Graceful shutdown"""
        logger.info("Closing producer...")
        self.producer.flush()
        self.producer.close()
        logger.info(f"Producer closed. Sent: {self.messages_sent}, "
                   f"Failed: {self.messages_failed}")

    def get_metrics(self) -> Dict[str, int]:
        """Get producer metrics"""
        return {
            'messages_sent': self.messages_sent,
            'messages_failed': self.messages_failed
        }


# ===================================
# Example 6: Using Confluent Kafka (High Performance)
# ===================================
def confluent_kafka_producer():
    """
    Using confluent-kafka-python for better performance
    """
    from confluent_kafka import Producer

    logger.info("=== Confluent Kafka Producer ===")

    config = {
        'bootstrap.servers': 'localhost:9092',
        'client.id': 'python-producer',
        'acks': 'all',
        'enable.idempotence': True,
        'compression.type': 'lz4',
        'linger.ms': 10,
        'batch.size': 32768
    }

    producer = Producer(config)

    def delivery_callback(err, msg):
        if err:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.info(f"Message delivered: {msg.topic()} [{msg.partition()}] "
                       f"@ offset {msg.offset()}")

    try:
        for i in range(50):
            message = {
                'event_id': i,
                'event_type': 'page_view',
                'timestamp': int(time.time() * 1000)
            }

            # Asynchronous produce
            producer.produce(
                topic='user-events',
                key=f'user-{i % 10}',
                value=json.dumps(message),
                callback=delivery_callback
            )

            # Poll to handle delivery callbacks
            producer.poll(0)

        # Wait for all messages to be delivered
        producer.flush()
        logger.info("All messages sent via confluent-kafka")

    finally:
        producer.flush()


# ===================================
# Main Demo
# ===================================
if __name__ == '__main__':
    print("\n" + "="*60)
    print("KAFKA PRODUCER EXAMPLES IN PYTHON")
    print("="*60 + "\n")

    # Run examples
    simple_sync_producer()
    print("\n")

    async_producer_with_callback()
    print("\n")

    producer_with_key()
    print("\n")

    # Production-ready example
    print("=== Production-Ready Producer ===")
    producer = ProductionKafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        topic='user-events'
    )

    try:
        for i in range(100):
            key = f"user-{i % 10}"
            value = {
                'user_id': key,
                'action': 'purchase',
                'amount': 100 + i,
                'timestamp': int(time.time() * 1000)
            }
            producer.send(key, value)

        producer.flush()
        metrics = producer.get_metrics()
        logger.info(f"Metrics: {metrics}")

    finally:
        producer.close()

    print("\n" + "="*60)
    print("All examples completed!")
    print("="*60)
