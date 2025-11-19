# Kafka Cheat Sheet - Quick Reference 📋

## CLI Commands

### Topics

```bash
# Create topic
kafka-topics --bootstrap-server localhost:9092 \
  --create --topic my-topic \
  --partitions 3 --replication-factor 3

# List all topics
kafka-topics --bootstrap-server localhost:9092 --list

# Describe topic
kafka-topics --bootstrap-server localhost:9092 \
  --describe --topic my-topic

# Delete topic
kafka-topics --bootstrap-server localhost:9092 \
  --delete --topic my-topic

# Alter topic (increase partitions)
kafka-topics --bootstrap-server localhost:9092 \
  --alter --topic my-topic --partitions 10

# Get topic configuration
kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name my-topic --describe

# Set topic configuration
kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name my-topic \
  --alter --add-config retention.ms=86400000
```

### Producer

```bash
# Console producer
kafka-console-producer --bootstrap-server localhost:9092 \
  --topic my-topic

# With key
kafka-console-producer --bootstrap-server localhost:9092 \
  --topic my-topic \
  --property "parse.key=true" \
  --property "key.separator=:"

# Performance test
kafka-producer-perf-test --topic my-topic \
  --num-records 1000000 \
  --record-size 1024 \
  --throughput 10000 \
  --producer-props bootstrap.servers=localhost:9092
```

### Consumer

```bash
# Console consumer from beginning
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic my-topic --from-beginning

# With consumer group
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic my-topic --group my-group

# Show key and partition
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic my-topic \
  --property print.key=true \
  --property print.partition=true \
  --property print.offset=true

# Performance test
kafka-consumer-perf-test --topic my-topic \
  --messages 1000000 \
  --threads 1 \
  --bootstrap-server localhost:9092
```

### Consumer Groups

```bash
# List consumer groups
kafka-consumer-groups --bootstrap-server localhost:9092 --list

# Describe consumer group
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group my-group

# Reset offsets to beginning
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group my-group --topic my-topic \
  --reset-offsets --to-earliest --execute

# Reset offsets to specific offset
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group my-group --topic my-topic:0 \
  --reset-offsets --to-offset 100 --execute

# Shift offset by N
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group my-group --topic my-topic \
  --reset-offsets --shift-by -10 --execute

# Delete consumer group
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --delete --group my-group
```

### ACLs

```bash
# List ACLs
kafka-acls --bootstrap-server localhost:9092 --list

# Add read ACL
kafka-acls --bootstrap-server localhost:9092 \
  --add --allow-principal User:alice \
  --operation Read --topic my-topic

# Add write ACL
kafka-acls --bootstrap-server localhost:9092 \
  --add --allow-principal User:bob \
  --operation Write --topic my-topic

# Remove ACL
kafka-acls --bootstrap-server localhost:9092 \
  --remove --allow-principal User:alice \
  --operation Read --topic my-topic
```

---

## Java Producer

### Basic Producer

```java
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

KafkaProducer<String, String> producer = new KafkaProducer<>(props);

ProducerRecord<String, String> record =
    new ProducerRecord<>("my-topic", "key", "value");

producer.send(record);
producer.close();
```

### Production Configuration

```java
props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
props.put(ProducerConfig.ACKS_CONFIG, "all");
props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
props.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);
```

### Async Send with Callback

```java
producer.send(record, (metadata, exception) -> {
    if (exception != null) {
        System.err.println("Send failed: " + exception);
    } else {
        System.out.println("Sent to partition " + metadata.partition());
    }
});
```

---

## Java Consumer

### Basic Consumer

```java
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("group.id", "my-group");
props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
consumer.subscribe(Arrays.asList("my-topic"));

while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    for (ConsumerRecord<String, String> record : records) {
        System.out.printf("offset=%d, key=%s, value=%s%n",
            record.offset(), record.key(), record.value());
    }
}
```

### Production Configuration

```java
props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 30000);
props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);
props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3000);
```

### Manual Commit

```java
ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
for (ConsumerRecord<String, String> record : records) {
    processRecord(record);
}
consumer.commitSync();  // Blocking commit

// Or async
consumer.commitAsync((offsets, exception) -> {
    if (exception != null) {
        System.err.println("Commit failed: " + exception);
    }
});
```

---

## Python

### Producer

```python
from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    acks='all',
    retries=3
)

producer.send('my-topic', {'key': 'value'})
producer.flush()
producer.close()
```

### Consumer

```python
from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'my-topic',
    bootstrap_servers=['localhost:9092'],
    group_id='my-group',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    enable_auto_commit=False
)

for message in consumer:
    print(f"Received: {message.value}")
    consumer.commit()
```

---

## Node.js (KafkaJS)

### Producer

```javascript
const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'my-app',
  brokers: ['localhost:9092']
});

const producer = kafka.producer();

await producer.connect();
await producer.send({
  topic: 'my-topic',
  messages: [
    { key: 'key1', value: 'value1' },
    { key: 'key2', value: 'value2' }
  ]
});
await producer.disconnect();
```

### Consumer

```javascript
const consumer = kafka.consumer({ groupId: 'my-group' });

await consumer.connect();
await consumer.subscribe({ topic: 'my-topic' });

await consumer.run({
  eachMessage: async ({ topic, partition, message }) => {
    console.log({
      offset: message.offset,
      key: message.key.toString(),
      value: message.value.toString()
    });
  }
});
```

---

## Topic Configurations

| Config | Description | Default | Production |
|--------|-------------|---------|------------|
| `retention.ms` | How long to keep messages | 7 days | Depends on use case |
| `retention.bytes` | Max size before deletion | -1 (unlimited) | Set based on capacity |
| `cleanup.policy` | delete or compact | delete | delete or compact |
| `compression.type` | Compression algorithm | producer | lz4 or zstd |
| `min.insync.replicas` | Min replicas for ack | 1 | 2 |
| `max.message.bytes` | Max message size | 1MB | Adjust if needed |

---

## Performance Tuning Quick Reference

### High Throughput

```properties
# Producer
compression.type=lz4
batch.size=65536
linger.ms=10
buffer.memory=67108864

# Consumer
fetch.min.bytes=1048576
fetch.max.wait.ms=500
max.poll.records=500

# Broker
num.network.threads=8
num.io.threads=8
socket.send.buffer.bytes=1048576
socket.receive.buffer.bytes=1048576
```

### Low Latency

```properties
# Producer
linger.ms=0
batch.size=16384
compression.type=lz4

# Consumer
fetch.min.bytes=1
fetch.max.wait.ms=10
max.poll.records=100
```

---

## Kafka Streams Quick Start

```java
Properties props = new Properties();
props.put(StreamsConfig.APPLICATION_ID_CONFIG, "my-stream-app");
props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

StreamsBuilder builder = new StreamsBuilder();

// Simple stream processing
KStream<String, String> source = builder.stream("input-topic");
source.filter((key, value) -> value.contains("important"))
      .mapValues(value -> value.toUpperCase())
      .to("output-topic");

KafkaStreams streams = new KafkaStreams(builder.build(), props);
streams.start();
```

---

## Docker Compose Kafka

```yaml
version: '3'
services:
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk
```

---

## Monitoring Metrics

### Critical Metrics

```
# Under-replicated partitions (should be 0)
kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions

# Offline partitions (should be 0)
kafka.controller:type=KafkaController,name=OfflinePartitionsCount

# Consumer lag
kafka.consumer:type=consumer-fetch-manager-metrics,name=records-lag-max

# Request latency (p99 < 100ms)
kafka.network:type=RequestMetrics,name=TotalTimeMs,request=Produce
```

---

## Common Error Messages

### Producer Errors

| Error | Meaning | Solution |
|-------|---------|----------|
| `NOT_ENOUGH_REPLICAS` | Not enough in-sync replicas | Check broker health |
| `RECORD_TOO_LARGE` | Message exceeds max size | Reduce message size or increase limit |
| `NETWORK_EXCEPTION` | Network issue | Check connectivity |
| `TIMEOUT_EXCEPTION` | Request timeout | Increase timeout or check brokers |

### Consumer Errors

| Error | Meaning | Solution |
|-------|---------|----------|
| `OFFSET_OUT_OF_RANGE` | Offset doesn't exist | Reset offset |
| `GROUP_COORDINATOR_NOT_AVAILABLE` | Coordinator down | Wait for election |
| `REBALANCE_IN_PROGRESS` | Group rebalancing | Normal, will retry |
| `NOT_COORDINATOR` | Wrong coordinator | Will auto-resolve |

---

## Useful Shortcuts

```bash
# Tail Kafka logs
docker logs -f kafka-tutorial

# Check if Kafka is running
nc -zv localhost 9092

# Count messages in topic
kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic my-topic --time -1

# Monitor consumer lag in real-time
watch -n 1 kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group my-group
```

---

## Environment Variables

```bash
# Java heap for broker
export KAFKA_HEAP_OPTS="-Xmx6G -Xms6G"

# Java heap for producer/consumer
export KAFKA_JVM_PERFORMANCE_OPTS="-XX:+UseG1GC -XX:MaxGCPauseMillis=20"

# Log directory
export LOG_DIR="/var/kafka-logs"
```

---

## Quick Troubleshooting

```bash
# Check broker is up
kafka-broker-api-versions --bootstrap-server localhost:9092

# Check topic exists
kafka-topics --bootstrap-server localhost:9092 --list | grep my-topic

# Check consumer group is consuming
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group my-group | grep LAG

# Test producer
echo "test" | kafka-console-producer --bootstrap-server localhost:9092 --topic test

# Test consumer
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic test --from-beginning --max-messages 1
```

---

**Print this page for quick reference!** 🖨️
