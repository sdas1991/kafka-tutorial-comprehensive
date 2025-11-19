# 1.2 Topics, Partitions, and Offsets 📊

## What You'll Learn
- Deep understanding of topics and naming conventions
- How partitions enable scalability and parallelism
- Offset mechanics and their importance
- Hands-on topic management

---

## 📁 Kafka Topics Explained

### What is a Topic?

A **topic** is a category or feed name to which records are published. Think of it as a table in a database or a folder in a file system.

```
Kafka Cluster
├── orders
├── payments
├── user-activity
├── inventory-updates
└── notifications
```

### Topic Characteristics

1. **Multi-Producer**: Multiple producers can write to the same topic
2. **Multi-Subscriber**: Multiple consumers can read from the same topic
3. **Durable**: Messages are persisted to disk
4. **Ordered**: Messages within a partition are strictly ordered

---

## 🗂️ Partitions: The Key to Scalability

### Why Partitions?

**Problem**: A single server can't handle unlimited data or traffic.

**Solution**: Split the topic into **partitions** distributed across multiple brokers.

```
Topic: orders (3 partitions)

Partition 0 (Broker 1): [order1, order4, order7, order10, ...]
Partition 1 (Broker 2): [order2, order5, order8, order11, ...]
Partition 2 (Broker 3): [order3, order6, order9, order12, ...]
```

### Partition Benefits

1. **Scalability**
   - Each partition can be on a different broker
   - Distribute load across cluster

2. **Parallelism**
   - Multiple consumers can read different partitions simultaneously
   - Throughput = sum of all partition throughputs

3. **Ordering**
   - Total ordering within a partition
   - No ordering guarantee across partitions

4. **Fault Tolerance**
   - Partitions are replicated across brokers
   - If one broker fails, others have replicas

---

## 🎯 How Messages Get Assigned to Partitions

### Partition Assignment Strategies

#### 1. **Key-Based Partitioning** (Recommended for ordering)

```java
// Messages with same key go to same partition
ProducerRecord<String, String> record =
    new ProducerRecord<>(
        "orders",           // topic
        "user-123",         // key
        orderJson           // value
    );

// Partition = hash(key) % num_partitions
// "user-123" → always goes to same partition
```

**Use case**: All events for a specific user/customer/session go to the same partition, maintaining order.

#### 2. **Round-Robin** (Max throughput)

```java
// No key specified
ProducerRecord<String, String> record =
    new ProducerRecord<>(
        "orders",    // topic
        null,        // no key
        orderJson    // value
    );

// Messages distributed evenly across all partitions
```

**Use case**: When ordering doesn't matter, maximize throughput.

#### 3. **Custom Partitioner** (Advanced control)

```java
public class CustomPartitioner implements Partitioner {
    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                        Object value, byte[] valueBytes, Cluster cluster) {
        // Custom logic
        if (key.toString().startsWith("VIP-")) {
            return 0;  // VIP customers to partition 0
        }
        return hash(key) % (numPartitions - 1) + 1;
    }
}
```

---

## 🔢 Offsets: Tracking Message Position

### What is an Offset?

An **offset** is a unique sequential ID assigned to each message within a partition.

```
Partition 0:
Offset: 0     1     2     3     4     5     6     7     8     9
Msg:   [A]   [B]   [C]   [D]   [E]   [F]   [G]   [H]   [I]   [J]
                          ▲
                          Current consumer position
```

### Key Offset Concepts

#### 1. **Offsets are Per-Partition**
```
Topic: orders

Partition 0: Offset 0, 1, 2, 3, ...
Partition 1: Offset 0, 1, 2, 3, ...  (independent!)
Partition 2: Offset 0, 1, 2, 3, ...  (independent!)
```

#### 2. **Offset Commit**
Consumers track which messages they've processed by committing offsets.

```java
// Automatic commit (default)
props.put("enable.auto.commit", "true");
props.put("auto.commit.interval.ms", "5000");  // Every 5 seconds

// Manual commit (recommended for reliability)
props.put("enable.auto.commit", "false");
consumer.poll(Duration.ofMillis(100));
// ... process records ...
consumer.commitSync();  // Commit offsets
```

#### 3. **Special Offset Values**

```java
// Start from earliest available message
consumer.seekToBeginning(partitions);

// Start from latest (only new messages)
consumer.seekToEnd(partitions);

// Seek to specific offset
consumer.seek(partition, 100);  // Start at offset 100

// Rewind 10 messages
consumer.seek(partition, currentOffset - 10);
```

---

## 📏 Choosing the Right Number of Partitions

### Factors to Consider

#### 1. **Throughput Requirements**

```
Target throughput: 100 MB/s
Per-partition throughput: 10 MB/s
Minimum partitions needed: 100/10 = 10 partitions
```

#### 2. **Consumer Parallelism**

```
Number of consumers in group: 12
Minimum partitions for full utilization: 12 partitions
```

**Rule**: Consumers ≤ Partitions for optimal parallelism

```
Good:
Topic (6 partitions)
Consumer Group (6 consumers)
├── Consumer 1 → Partition 0
├── Consumer 2 → Partition 1
├── Consumer 3 → Partition 2
├── Consumer 4 → Partition 3
├── Consumer 5 → Partition 4
└── Consumer 6 → Partition 5

Suboptimal:
Topic (4 partitions)
Consumer Group (8 consumers)
├── Consumer 1 → Partition 0
├── Consumer 2 → Partition 1
├── Consumer 3 → Partition 2
├── Consumer 4 → Partition 3
├── Consumer 5 → (idle)
├── Consumer 6 → (idle)
├── Consumer 7 → (idle)
└── Consumer 8 → (idle)
```

#### 3. **Ordering Requirements**

- Need strict ordering? → **Few partitions** or **partition by key**
- Don't need ordering? → **Many partitions** for throughput

#### 4. **Cluster Resources**

Each partition has memory and file handle overhead:
- Partition replicas consume disk space
- Each partition = file handles on disk

### Partition Count Guidelines

| Scenario | Recommended Partitions |
|----------|------------------------|
| **Low-volume topic** | 3-6 partitions |
| **Medium-volume** | 10-20 partitions |
| **High-volume** | 30-100+ partitions |
| **Very high-volume** | Calculate based on throughput |

**Formula**:
```
partitions = max(
    target_throughput / partition_throughput,
    expected_consumer_count
)
```

**Important**: Start with fewer partitions. You can increase, but **decreasing is complex**!

---

## 🏷️ Topic Naming Conventions

### Best Practices

```
✅ Good:
- orders
- user.clicks
- payment.transactions
- inventory.stock.updates
- analytics_events

❌ Avoid:
- My-Topic (mixed case)
- temp123 (unclear purpose)
- test (too generic)
- data (too vague)
```

### Recommended Pattern

```
<domain>.<entity>.<event-type>

Examples:
- ecommerce.orders.created
- ecommerce.orders.updated
- ecommerce.orders.cancelled
- payment.transactions.processed
- inventory.products.stock-adjusted
```

### Environment Prefixes

```
dev.orders
staging.orders
prod.orders
```

---

## 🧪 Hands-On Lab: Topic & Partition Management

### Lab 1: Create Topics with Different Configurations

```bash
# Topic with 1 partition (strict ordering)
docker exec kafka-tutorial kafka-topics \
    --bootstrap-server localhost:9092 \
    --create \
    --topic single-partition-topic \
    --partitions 1 \
    --replication-factor 1

# Topic with 5 partitions (higher throughput)
docker exec kafka-tutorial kafka-topics \
    --bootstrap-server localhost:9092 \
    --create \
    --topic multi-partition-topic \
    --partitions 5 \
    --replication-factor 1

# Topic with custom configuration
docker exec kafka-tutorial kafka-topics \
    --bootstrap-server localhost:9092 \
    --create \
    --topic configured-topic \
    --partitions 3 \
    --replication-factor 1 \
    --config retention.ms=604800000 \
    --config compression.type=snappy \
    --config min.insync.replicas=1
```

### Lab 2: List and Describe Topics

```bash
# List all topics
docker exec kafka-tutorial kafka-topics \
    --bootstrap-server localhost:9092 \
    --list

# Describe specific topic
docker exec kafka-tutorial kafka-topics \
    --bootstrap-server localhost:9092 \
    --describe \
    --topic multi-partition-topic

# Describe all topics
docker exec kafka-tutorial kafka-topics \
    --bootstrap-server localhost:9092 \
    --describe
```

### Lab 3: Observe Partition Assignment

**Terminal 1 - Producer with Keys:**
```bash
docker exec -it kafka-tutorial kafka-console-producer \
    --bootstrap-server localhost:9092 \
    --topic multi-partition-topic \
    --property "parse.key=true" \
    --property "key.separator=:"

# Type these messages:
userA:Message 1 from user A
userB:Message 1 from user B
userA:Message 2 from user A
userC:Message 1 from user C
userA:Message 3 from user A
userB:Message 2 from user B
```

**Terminal 2 - Consumer with Partition Info:**
```bash
docker exec -it kafka-tutorial kafka-console-consumer \
    --bootstrap-server localhost:9092 \
    --topic multi-partition-topic \
    --from-beginning \
    --property print.key=true \
    --property print.partition=true \
    --property print.offset=true \
    --property key.separator=" : "
```

**Expected output:**
```
Partition:0 Offset:0 userA : Message 1 from user A
Partition:0 Offset:1 userA : Message 2 from user A
Partition:0 Offset:2 userA : Message 3 from user A
Partition:2 Offset:0 userB : Message 1 from user B
Partition:2 Offset:1 userB : Message 2 from user B
Partition:4 Offset:0 userC : Message 1 from user C
```

**Observation**: All messages from same user (same key) go to same partition!

### Lab 4: Increase Partition Count

```bash
# Check current partition count
docker exec kafka-tutorial kafka-topics \
    --bootstrap-server localhost:9092 \
    --describe \
    --topic multi-partition-topic

# Increase partitions (from 5 to 10)
docker exec kafka-tutorial kafka-topics \
    --bootstrap-server localhost:9092 \
    --alter \
    --topic multi-partition-topic \
    --partitions 10

# Verify change
docker exec kafka-tutorial kafka-topics \
    --bootstrap-server localhost:9092 \
    --describe \
    --topic multi-partition-topic
```

⚠️ **Warning**: You can increase partitions but **cannot decrease** them!

### Lab 5: Offset Exploration

```bash
# Get earliest offset for each partition
docker exec kafka-tutorial kafka-run-class kafka.tools.GetOffsetShell \
    --broker-list localhost:9092 \
    --topic multi-partition-topic \
    --time -2

# Get latest offset for each partition
docker exec kafka-tutorial kafka-run-class kafka.tools.GetOffsetShell \
    --broker-list localhost:9092 \
    --topic multi-partition-topic \
    --time -1
```

### Lab 6: Consumer Group Offsets

```bash
# Create a consumer group
docker exec kafka-tutorial kafka-console-consumer \
    --bootstrap-server localhost:9092 \
    --topic multi-partition-topic \
    --group my-consumer-group \
    --from-beginning \
    --max-messages 10

# Check consumer group offsets
docker exec kafka-tutorial kafka-consumer-groups \
    --bootstrap-server localhost:9092 \
    --describe \
    --group my-consumer-group
```

**Expected output:**
```
GROUP           TOPIC                PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
my-consumer-group multi-partition-topic 0          3              3              0
my-consumer-group multi-partition-topic 1          2              2              0
my-consumer-group multi-partition-topic 2          2              2              0
```

---

## 🎯 Real-World Scenarios

### Scenario 1: E-Commerce Order Processing

**Requirement**: Process orders maintaining order for each customer.

**Solution**:
```
Topic: orders
Partitions: 20
Key: customer_id
Retention: 30 days

Producer:
record = ProducerRecord("orders", customerId, orderJson)
```

**Result**: All orders from a customer go to same partition, maintaining order.

### Scenario 2: IoT Sensor Data

**Requirement**: Collect data from 10,000 sensors, high throughput, ordering not critical.

**Solution**:
```
Topic: sensor-data
Partitions: 50
Key: null (round-robin)
Retention: 7 days
Compression: snappy

Producer:
record = ProducerRecord("sensor-data", sensorJson)
```

**Result**: Even distribution across partitions, maximum throughput.

### Scenario 3: User Activity Tracking

**Requirement**: Track user clicks, maintain session order.

**Solution**:
```
Topic: user-clicks
Partitions: 30
Key: session_id
Retention: 90 days

Producer:
record = ProducerRecord("user-clicks", sessionId, clickJson)
```

**Result**: All clicks in a session are ordered, can reconstruct user journey.

---

## 🎓 Knowledge Check

1. **What happens if you don't specify a key when producing?**
   <details>
   <summary>Answer</summary>
   Messages are distributed using round-robin across partitions
   </details>

2. **Can you have more consumers than partitions in a consumer group?**
   <details>
   <summary>Answer</summary>
   Yes, but extra consumers will be idle. Maximum parallelism = number of partitions
   </details>

3. **Are offsets global across all partitions?**
   <details>
   <summary>Answer</summary>
   No! Offsets are per-partition. Each partition has its own offset sequence starting at 0
   </details>

4. **Can you decrease the number of partitions?**
   <details>
   <summary>Answer</summary>
   No! You can only increase partitions, not decrease them (without deleting and recreating the topic)
   </details>

---

## 📊 Partition Strategy Decision Tree

```
Start
  │
  ├─ Need strict ordering across all messages?
  │    ├─ YES → Use 1 partition
  │    └─ NO → Continue
  │
  ├─ Need ordering within a group (user, session, customer)?
  │    ├─ YES → Multiple partitions with key-based partitioning
  │    └─ NO → Continue
  │
  ├─ High throughput requirement?
  │    ├─ YES → Many partitions (30+), round-robin
  │    └─ NO → Moderate partitions (3-10)
  │
  └─ Expected consumer count?
       └─ Partitions ≥ Consumers for full parallelism
```

---

## 📚 Key Takeaways

- ✅ **Topics** are logical categories; **partitions** are physical storage units
- ✅ Partitions enable **scalability** and **parallelism**
- ✅ Messages with the **same key** go to the **same partition**
- ✅ **Offsets** are sequential IDs per partition, starting at 0
- ✅ Maximum consumer parallelism = number of partitions
- ✅ You can **increase** partitions but **not decrease** them
- ✅ Choose partition count based on **throughput**, **parallelism**, and **ordering** needs

---

## 🚀 Next Steps

You now understand topics, partitions, and offsets! Next, we'll explore **replication and fault tolerance**.

**Continue to [Lesson 1.3: Replication and Fault Tolerance](./03-replication.md)** →

---

## 📖 Additional Resources

- [Kafka Documentation: Topics](https://kafka.apache.org/documentation/#intro_topics)
- [Confluent: Kafka Partitioning](https://www.confluent.io/blog/apache-kafka-producer-improvements-sticky-partitioner/)
- [Choosing the Number of Partitions](https://www.confluent.io/blog/how-choose-number-topics-partitions-kafka-cluster/)
