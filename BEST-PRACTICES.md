# Kafka Best Practices - Production-Ready Guide 🏆

## Table of Contents
1. [Producer Best Practices](#producer-best-practices)
2. [Consumer Best Practices](#consumer-best-practices)
3. [Topic Design](#topic-design)
4. [Performance Tuning](#performance-tuning)
5. [Monitoring & Alerting](#monitoring--alerting)
6. [Security](#security)
7. [Operations](#operations)
8. [Troubleshooting](#troubleshooting)

---

## Producer Best Practices

### ✅ Always Use Idempotent Producers

```java
// Enables exactly-once semantics at producer level
props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
props.put(ProducerConfig.ACKS_CONFIG, "all");
props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
```

**Why?** Prevents duplicate messages during retries.

### ✅ Choose Right Acknowledgment Level

```java
// For critical data (financial, orders)
props.put(ProducerConfig.ACKS_CONFIG, "all");

// For logs, metrics (some loss acceptable)
props.put(ProducerConfig.ACKS_CONFIG, "1");

// For maximum throughput (loss acceptable)
props.put(ProducerConfig.ACKS_CONFIG, "0");
```

### ✅ Use Compression

```java
// Best compression ratio
props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "zstd");

// Good balance (recommended)
props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");

// Fast but lower ratio
props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
```

**Impact**: 50-70% reduction in network and storage.

### ✅ Batch for Throughput

```java
props.put(ProducerConfig.LINGER_MS_CONFIG, 10);  // Wait up to 10ms
props.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);  // 32KB batches
```

**Trade-off**: Latency vs throughput.

### ✅ Use Async Sends with Callbacks

```java
// ❌ Avoid - blocks thread
RecordMetadata metadata = producer.send(record).get();

// ✅ Preferred - non-blocking
producer.send(record, (metadata, exception) -> {
    if (exception != null) {
        logger.error("Send failed", exception);
        // Handle error (retry, DLQ, alert)
    } else {
        logger.debug("Sent to partition {}", metadata.partition());
    }
});
```

### ✅ Partition by Key for Ordering

```java
// ✅ Same key → same partition → ordered
ProducerRecord<String, String> record =
    new ProducerRecord<>("orders", userId, orderJson);

// ❌ No key → round-robin → no ordering
ProducerRecord<String, String> record =
    new ProducerRecord<>("orders", orderJson);
```

### ✅ Handle Producer Exceptions

```java
try {
    producer.send(record);
} catch (BufferExhaustedException e) {
    // Producer buffer full - slow down production
    Thread.sleep(100);
} catch (TimeoutException e) {
    // Broker unreachable - alert and retry
    alertOncall("Kafka broker timeout");
} catch (Exception e) {
    // Send to dead letter queue
    dlqProducer.send(record);
}
```

---

## Consumer Best Practices

### ✅ Manual Offset Management

```java
// ❌ Avoid auto-commit
props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

// ✅ Commit after processing
ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
for (ConsumerRecord<String, String> record : records) {
    processRecord(record);
}
consumer.commitSync();  // or commitAsync()
```

**Why?** Prevents data loss if consumer crashes.

### ✅ Handle Rebalancing Gracefully

```java
consumer.subscribe(topics, new ConsumerRebalanceListener() {
    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        // Commit offsets before partitions are reassigned
        consumer.commitSync();
        logger.info("Partitions revoked: {}", partitions);
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        logger.info("Partitions assigned: {}", partitions);
    }
});
```

### ✅ Set Appropriate Timeouts

```java
// Session timeout - how long before considered dead
props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 30000);  // 30s

// Max poll interval - max time between polls
props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);  // 5min

// Heartbeat interval
props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3000);  // 3s
```

**Rule**: `heartbeat.interval.ms < session.timeout.ms < max.poll.interval.ms`

### ✅ Limit Records per Poll

```java
// Prevent long processing times
props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
```

### ✅ Use Consumer Groups for Parallelism

```java
// Multiple consumers in same group = parallel processing
props.put(ConsumerConfig.GROUP_ID_CONFIG, "order-processors");

// Ensure: consumers <= partitions for optimal parallelism
```

### ✅ Implement Retry Logic with Backoff

```java
while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

    for (ConsumerRecord<String, String> record : records) {
        int retries = 0;
        while (retries < MAX_RETRIES) {
            try {
                processRecord(record);
                break;  // Success
            } catch (RetriableException e) {
                retries++;
                Thread.sleep(Math.pow(2, retries) * 100);  // Exponential backoff
            } catch (NonRetriableException e) {
                sendToDLQ(record);
                break;
            }
        }
    }

    consumer.commitSync();
}
```

### ✅ Use Dead Letter Queues

```java
private void handleFailedMessage(ConsumerRecord<String, String> record, Exception e) {
    logger.error("Processing failed for record: {}", record, e);

    // Send to DLQ with metadata
    ProducerRecord<String, String> dlqRecord = new ProducerRecord<>(
        "failed-topic",
        record.key(),
        new FailedMessage(record.value(), e.getMessage(), System.currentTimeMillis())
    );

    dlqProducer.send(dlqRecord);
}
```

---

## Topic Design

### ✅ Naming Conventions

```
<domain>.<entity>.<event-type>

Good:
  - ecommerce.orders.created
  - payment.transactions.completed
  - user.profile.updated

Avoid:
  - myTopic (unclear)
  - test123 (temporary)
  - data (too generic)
```

### ✅ Partition Count

```bash
# Calculate based on throughput
desired_throughput_mb_s=100
partition_throughput_mb_s=10
partitions = desired_throughput_mb_s / partition_throughput_mb_s
# = 10 partitions

# Or based on consumer count
partitions >= expected_consumers
```

**Recommendations:**
- Low volume: 3-6 partitions
- Medium volume: 10-20 partitions
- High volume: 30-50+ partitions

### ✅ Replication Factor

```bash
# Production: Always 3
--replication-factor 3

# Staging: 2
--replication-factor 2

# Development: 1
--replication-factor 1
```

### ✅ Retention Policy

```bash
# Time-based retention
--config retention.ms=604800000  # 7 days
--config retention.ms=2592000000  # 30 days

# Size-based retention
--config retention.bytes=10737418240  # 10GB

# Log compaction for state
--config cleanup.policy=compact
```

### ✅ min.insync.replicas

```bash
# For critical data
--config min.insync.replicas=2

# With replication factor 3
# Can tolerate 1 broker failure
```

**Formula**: `replication.factor >= min.insync.replicas + 1`

---

## Performance Tuning

### Producer Performance

```java
Properties props = new Properties();

// High Throughput Configuration
props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
props.put(ProducerConfig.BATCH_SIZE_CONFIG, 65536);  // 64KB
props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 67108864);  // 64MB

// Low Latency Configuration
props.put(ProducerConfig.LINGER_MS_CONFIG, 0);
props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);  // 16KB
props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");  // Fast compression
```

### Consumer Performance

```java
Properties props = new Properties();

// High Throughput
props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1048576);  // 1MB
props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);
props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);

// Low Latency
props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1);
props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 10);
props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
```

### Broker Configuration

```properties
# Network threads
num.network.threads=8

# I/O threads
num.io.threads=8

# Socket buffer sizes
socket.send.buffer.bytes=1048576    # 1MB
socket.receive.buffer.bytes=1048576 # 1MB

# Log flush (let OS handle)
log.flush.interval.messages=10000000
log.flush.interval.ms=300000

# Replication
replica.fetch.max.bytes=1048576
replica.lag.time.max.ms=10000
```

---

## Monitoring & Alerting

### Key Metrics to Monitor

#### Broker Metrics

```yaml
# Under-replicated partitions (CRITICAL)
kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions
Alert: > 0

# Offline partitions (CRITICAL)
kafka.controller:type=KafkaController,name=OfflinePartitionsCount
Alert: > 0

# Active controller count (CRITICAL)
kafka.controller:type=KafkaController,name=ActiveControllerCount
Alert: != 1

# Request latency
kafka.network:type=RequestMetrics,name=TotalTimeMs
Alert: p99 > 1000ms

# Bytes in/out
kafka.server:type=BrokerTopicMetrics,name=BytesInPerSec
kafka.server:type=BrokerTopicMetrics,name=BytesOutPerSec
```

#### Producer Metrics

```yaml
# Record error rate
kafka.producer:type=producer-metrics,client-id=*,name=record-error-rate
Alert: > 0.01

# Batch size
kafka.producer:type=producer-metrics,client-id=*,name=batch-size-avg

# Request latency
kafka.producer:type=producer-metrics,client-id=*,name=request-latency-avg
Alert: p99 > 500ms
```

#### Consumer Metrics

```yaml
# Consumer lag (CRITICAL)
kafka.consumer:type=consumer-fetch-manager-metrics,client-id=*,name=records-lag-max
Alert: > 10000

# Fetch latency
kafka.consumer:type=consumer-fetch-manager-metrics,client-id=*,name=fetch-latency-avg

# Rebalance rate
kafka.consumer:type=consumer-coordinator-metrics,client-id=*,name=rebalance-rate-per-hour
Alert: > 10/hour
```

### Grafana Dashboard Example

```json
{
  "dashboard": {
    "title": "Kafka Cluster Overview",
    "panels": [
      {
        "title": "Messages In/Out",
        "targets": [
          {
            "expr": "rate(kafka_server_brokertopicmetrics_messagesin_total[5m])"
          }
        ]
      },
      {
        "title": "Consumer Lag",
        "targets": [
          {
            "expr": "kafka_consumergroup_lag"
          }
        ]
      }
    ]
  }
}
```

---

## Security

### ✅ Enable Authentication

```properties
# SASL/SCRAM
listeners=SASL_SSL://0.0.0.0:9093
security.inter.broker.protocol=SASL_SSL
sasl.mechanism.inter.broker.protocol=SCRAM-SHA-512
sasl.enabled.mechanisms=SCRAM-SHA-512
```

### ✅ Enable Encryption

```properties
# SSL/TLS
ssl.keystore.location=/path/to/keystore.jks
ssl.keystore.password=password
ssl.key.password=password
ssl.truststore.location=/path/to/truststore.jks
ssl.truststore.password=password
```

### ✅ Enable Authorization (ACLs)

```bash
# Create ACL for topic
kafka-acls --add \
  --allow-principal User:alice \
  --operation Read \
  --operation Write \
  --topic orders

# Create ACL for consumer group
kafka-acls --add \
  --allow-principal User:bob \
  --operation Read \
  --group order-processors
```

---

## Operations

### ✅ Capacity Planning

```
Storage calculation:
messages_per_day * avg_message_size * retention_days * replication_factor

Example:
10M msgs/day * 1KB * 7 days * 3 = 210 GB

Add 30% buffer: 273 GB per broker
With 3 brokers: 819 GB total
```

### ✅ Backup Strategy

```bash
# Use MirrorMaker 2 for replication
# Or Kafka Connect S3 sink

kafka-mirror-maker \
  --consumer.config consumer.properties \
  --producer.config producer.properties \
  --whitelist=".*"
```

### ✅ Disaster Recovery

```yaml
RTO (Recovery Time Objective): < 1 hour
RPO (Recovery Point Objective): < 5 minutes

Strategy:
  - Multi-AZ deployment
  - Cross-region replication (MirrorMaker 2)
  - Regular backup testing
  - Documented runbooks
```

---

## Troubleshooting

### Consumer Lag

**Symptom**: Consumer group lag increasing

**Diagnosis**:
```bash
kafka-consumer-groups --describe --group my-group
```

**Solutions**:
1. Add more consumers (up to partition count)
2. Optimize consumer processing logic
3. Increase `max.poll.records`
4. Check for rebalancing storms

### Rebalancing Storms

**Symptom**: Frequent consumer rebalances

**Diagnosis**:
```bash
# Check logs for "Revoking partitions"
grep "Revoking" consumer.log
```

**Solutions**:
```java
// Increase max poll interval
props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 600000);

// Reduce max poll records
props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);
```

### Under-Replicated Partitions

**Symptom**: URPs > 0

**Diagnosis**:
```bash
kafka-topics --describe --under-replicated-partitions
```

**Solutions**:
1. Check broker health
2. Check network connectivity
3. Check disk I/O
4. Increase `replica.lag.time.max.ms` (temporary)

---

## Quick Reference Cheat Sheet

### Producer Configs

```
enable.idempotence=true
acks=all
retries=Integer.MAX_VALUE
compression.type=lz4
batch.size=32768
linger.ms=10
```

### Consumer Configs

```
enable.auto.commit=false
max.poll.records=100
session.timeout.ms=30000
max.poll.interval.ms=300000
heartbeat.interval.ms=3000
```

### Topic Configs

```
replication.factor=3
min.insync.replicas=2
retention.ms=604800000
compression.type=lz4
```

### Kafka Commands

```bash
# Create topic
kafka-topics --create --topic my-topic --partitions 5 --replication-factor 3

# List topics
kafka-topics --list

# Describe topic
kafka-topics --describe --topic my-topic

# Consumer groups
kafka-consumer-groups --list
kafka-consumer-groups --describe --group my-group

# Delete topic
kafka-topics --delete --topic my-topic
```

---

## Key Takeaways

✅ **Always** use idempotent producers in production
✅ **Always** use manual offset commits for reliability
✅ **Always** set `replication.factor=3` and `min.insync.replicas=2`
✅ **Monitor** consumer lag, under-replicated partitions, and request latency
✅ **Plan** for failures with retry logic and dead letter queues
✅ **Test** disaster recovery procedures regularly
✅ **Document** your Kafka architecture and runbooks

---

**Next**: [Troubleshooting Guide →](./docs/troubleshooting.md)
