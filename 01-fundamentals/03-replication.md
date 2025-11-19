# 1.3 Replication and Fault Tolerance 🛡️

## What You'll Learn
- How Kafka achieves high availability through replication
- Leader and follower replica mechanics
- In-Sync Replicas (ISR) and why they matter
- Configuring fault tolerance parameters
- Handling broker failures

---

## 🔄 Why Replication?

### The Problem

Without replication:
```
Single Broker with Topic Data
    ├── Partition 0
    ├── Partition 1
    └── Partition 2

❌ Broker fails → ALL DATA LOST! ❌
```

### The Solution

With replication:
```
Broker 1 (Leader)          Broker 2 (Follower)       Broker 3 (Follower)
├── Partition 0            ├── Partition 0           ├── Partition 0
├── Partition 1            ├── Partition 1           ├── Partition 1
└── Partition 2            └── Partition 2           └── Partition 2

✅ Broker 1 fails → Broker 2 or 3 takes over! ✅
```

**Replication** ensures that if a broker fails, data is not lost and the system continues operating.

---

## 🎭 Leader and Follower Replicas

### Replica Roles

Each partition has **one leader** and **multiple followers**.

```
Topic: orders, Partition 0, Replication Factor: 3

┌─────────────┐       ┌─────────────┐       ┌─────────────┐
│  Broker 1   │       │  Broker 2   │       │  Broker 3   │
│             │       │             │       │             │
│   LEADER    │◄──────│  FOLLOWER   │       │  FOLLOWER   │
│  Part 0     │       │   Part 0    │       │   Part 0    │
│             │       │  (fetches)  │       │  (fetches)  │
└─────────────┘       └─────────────┘       └─────────────┘
      ▲
      │
  Producers
   write here

      │
      ▼
  Consumers
   read here
```

### Leader Responsibilities

1. **Handles all reads and writes** for the partition
2. Maintains the **log** (sequence of messages)
3. Tracks which followers are **in-sync**
4. Coordinates with **followers**

### Follower Responsibilities

1. **Fetch messages** from the leader
2. **Replicate** messages to local disk
3. Stay **in-sync** with the leader
4. **Ready to become leader** if current leader fails

---

## 📋 In-Sync Replicas (ISR)

### What is ISR?

**ISR** = Set of replicas that are fully caught up with the leader.

```
Time T1:
Leader: [msg0, msg1, msg2, msg3, msg4]
Follower 1: [msg0, msg1, msg2, msg3, msg4] ✅ IN-SYNC
Follower 2: [msg0, msg1, msg2, msg3]       ❌ OUT-OF-SYNC (lagging)

ISR = {Leader, Follower 1}
```

### How Followers Stay In-Sync

```
1. Leader receives new message (msg5)
   Leader: [msg0, msg1, msg2, msg3, msg4, msg5]

2. Followers fetch from leader
   Follower fetch request → Leader

3. Leader sends msg5 to followers
   Leader → Follower 1: msg5
   Leader → Follower 2: msg4, msg5 (catching up)

4. Followers write to their log
   Follower 1: [msg0, msg1, msg2, msg3, msg4, msg5] ✅
   Follower 2: [msg0, msg1, msg2, msg3, msg4, msg5] ✅

5. Both followers are now in ISR
   ISR = {Leader, Follower 1, Follower 2}
```

### ISR Membership Conditions

A replica is in the ISR if:
1. It can communicate with ZooKeeper/Controller (heartbeat)
2. It has fetched messages from the leader recently (within `replica.lag.time.max.ms`)
3. It has caught up with the leader's log

**Default**: `replica.lag.time.max.ms = 10000` (10 seconds)

---

## ⚙️ Replication Factor Configuration

### Setting Replication Factor

```bash
# Create topic with replication factor 3
docker exec kafka-tutorial kafka-topics \
    --bootstrap-server localhost:9092 \
    --create \
    --topic replicated-topic \
    --partitions 3 \
    --replication-factor 3
```

### Replication Factor Guidelines

| Environment | Replication Factor | Rationale |
|-------------|-------------------|-----------|
| **Development** | 1 | No redundancy needed |
| **Staging** | 2 | Some redundancy |
| **Production** | 3 | High availability |
| **Critical Production** | 3-5 | Maximum durability |

**Recommendation**: **Always use RF=3 in production**

### Trade-offs

**Higher Replication Factor:**
- ✅ Better fault tolerance
- ✅ Higher availability
- ❌ More storage required (RF × data size)
- ❌ More network traffic
- ❌ Slightly higher latency

**Lower Replication Factor:**
- ✅ Less storage
- ✅ Lower network overhead
- ❌ Lower fault tolerance
- ❌ Risk of data loss

---

## 🎯 Producer Acknowledgment (acks)

Producers can configure how many replicas must acknowledge a write.

### acks=0 (Fire and Forget)

```java
props.put("acks", "0");
```

```
Producer → Leader (no wait for acknowledgment)
           ↓
         [msg stored]

✅ Lowest latency
❌ No durability guarantee
❌ Can lose data
```

**Use case**: Metrics, logs where some loss is acceptable

### acks=1 (Leader Acknowledgment)

```java
props.put("acks", "1");
```

```
Producer → Leader writes to log → ACK to Producer
           ↓
         Followers fetch asynchronously

✅ Balance of latency and durability
❌ Can lose data if leader fails before replication
```

**Use case**: Many production scenarios

### acks=all (or -1) (All In-Sync Replicas)

```java
props.put("acks", "all");
```

```
Producer → Leader writes to log
           ↓
         Followers fetch and write
           ↓
         All ISR acknowledge
           ↓
         ACK to Producer

✅ Strongest durability guarantee
❌ Higher latency
```

**Use case**: Financial transactions, critical data

---

## 🔧 min.insync.replicas

### The Problem with acks=all

```
Scenario:
Replication Factor: 3
ISR: {Leader} (followers are down!)
acks: all

Producer → Leader (only 1 replica!)
           ↓
         ACK sent (data only on 1 broker!)
```

❌ **Data at risk** despite acks=all!

### The Solution

```
Topic Configuration:
min.insync.replicas = 2

If ISR.size < 2:
  Producer write → REJECTED with NotEnoughReplicasException

✅ Ensures data is on at least 2 brokers
```

### Recommended Configuration

```bash
# Topic level
docker exec kafka-tutorial kafka-configs \
    --bootstrap-server localhost:9092 \
    --entity-type topics \
    --entity-name critical-topic \
    --alter \
    --add-config min.insync.replicas=2

# Producer configuration
props.put("acks", "all");
props.put("retries", Integer.MAX_VALUE);
props.put("max.in.flight.requests.per.connection", 5);
props.put("enable.idempotence", true);
```

### Best Practice Formula

```
Replication Factor ≥ min.insync.replicas + 1

Example:
RF = 3
min.insync.replicas = 2

Allows 1 broker to fail while still accepting writes
```

---

## 💥 Failure Scenarios and Recovery

### Scenario 1: Follower Failure

```
Before:
Broker 1 (Leader)    Broker 2 (Follower)    Broker 3 (Follower)
    Part 0                Part 0                 Part 0
    ISR: {1, 2, 3}

Broker 3 FAILS ❌

After:
Broker 1 (Leader)    Broker 2 (Follower)    [Broker 3 DOWN]
    Part 0                Part 0
    ISR: {1, 2}

✅ System continues normally
✅ No leadership change
✅ Broker 3 removed from ISR
```

**Recovery**: When Broker 3 comes back:
1. Fetches missing messages from leader
2. Catches up with the log
3. Rejoins ISR

### Scenario 2: Leader Failure

```
Before:
Broker 1 (Leader)    Broker 2 (Follower)    Broker 3 (Follower)
    Part 0                Part 0                 Part 0
    ISR: {1, 2, 3}

Broker 1 FAILS ❌

During Election:
[Broker 1 DOWN]      Broker 2               Broker 3
                     (Candidate)            (Candidate)

After:
[Broker 1 DOWN]      Broker 2 (NEW LEADER)  Broker 3 (Follower)
                         Part 0                 Part 0
                     ISR: {2, 3}

✅ New leader elected from ISR
✅ Producers/consumers switch to new leader
✅ Zero data loss (if acks=all and min.insync.replicas configured)
```

**Recovery**: When Broker 1 comes back:
1. Truncates its log to match new leader
2. Becomes a follower
3. Rejoins ISR after catching up

### Scenario 3: All Replicas Fail (Rare)

```
ALL Brokers for Partition 0 are DOWN ❌

Option 1 (unclean.leader.election.enable = false):
  → Partition remains offline until ISR member returns
  ✅ No data loss
  ❌ Partition unavailable

Option 2 (unclean.leader.election.enable = true):
  → First replica that comes back becomes leader
  ❌ Potential data loss
  ✅ Partition available sooner
```

**Recommendation**: Keep `unclean.leader.election.enable = false` for critical data

---

## 🧪 Hands-On Lab: Replication in Action

### Lab 1: Create Replicated Topic (Multi-Broker Setup)

For this lab, we'll simulate multi-broker behavior:

```bash
# Create topic with replication factor 3
# Note: Our tutorial uses single broker, so we'll use RF=1
# In production with 3+ brokers, use RF=3

docker exec kafka-tutorial kafka-topics \
    --bootstrap-server localhost:9092 \
    --create \
    --topic ha-topic \
    --partitions 3 \
    --replication-factor 1 \
    --config min.insync.replicas=1
```

### Lab 2: Inspect Replica Assignment

```bash
# Describe topic to see replica assignment
docker exec kafka-tutorial kafka-topics \
    --bootstrap-server localhost:9092 \
    --describe \
    --topic ha-topic
```

**Output explanation:**
```
Topic: ha-topic    PartitionCount: 3    ReplicationFactor: 1
    Topic: ha-topic    Partition: 0    Leader: 1    Replicas: 1    Isr: 1
    Topic: ha-topic    Partition: 1    Leader: 1    Replicas: 1    Isr: 1
    Topic: ha-topic    Partition: 2    Leader: 1    Replicas: 1    Isr: 1

Leader: Which broker is the leader
Replicas: All brokers that have a copy
Isr: Brokers that are in-sync
```

### Lab 3: Producer with Different acks Settings

**acks=1 (default):**
```bash
docker exec -it kafka-tutorial kafka-console-producer \
    --bootstrap-server localhost:9092 \
    --topic ha-topic \
    --producer-property acks=1

# Type messages and observe latency
```

**acks=all:**
```bash
docker exec -it kafka-tutorial kafka-console-producer \
    --bootstrap-server localhost:9092 \
    --topic ha-topic \
    --producer-property acks=all

# Type messages - may have slightly higher latency
```

### Lab 4: Test min.insync.replicas

```bash
# Create topic with min.insync.replicas=2
docker exec kafka-tutorial kafka-topics \
    --bootstrap-server localhost:9092 \
    --create \
    --topic strict-topic \
    --partitions 1 \
    --replication-factor 1 \
    --config min.insync.replicas=2

# Try to produce with acks=all
# (Will fail with single broker, demonstrating the safety mechanism)
docker exec -it kafka-tutorial kafka-console-producer \
    --bootstrap-server localhost:9092 \
    --topic strict-topic \
    --producer-property acks=all
```

Expected error: `Not enough in-sync replicas`

---

## 🎯 Production Configuration Examples

### High Durability (Financial, Healthcare)

```properties
# Topic Configuration
replication.factor=3
min.insync.replicas=2

# Producer Configuration
acks=all
retries=Integer.MAX_VALUE
enable.idempotence=true
max.in.flight.requests.per.connection=5
```

**Guarantees:**
- ✅ No data loss
- ✅ No duplicates (idempotence)
- ✅ Can tolerate 1 broker failure

### Balanced (Most Applications)

```properties
# Topic Configuration
replication.factor=3
min.insync.replicas=2

# Producer Configuration
acks=1
retries=10
enable.idempotence=false
```

**Guarantees:**
- ✅ Good durability
- ⚠️ Possible data loss on leader failure
- ✅ Lower latency

### High Throughput (Logs, Metrics)

```properties
# Topic Configuration
replication.factor=2
min.insync.replicas=1

# Producer Configuration
acks=0 or 1
retries=0
compression.type=lz4
batch.size=65536
linger.ms=10
```

**Guarantees:**
- ⚠️ Some data loss acceptable
- ✅ Maximum throughput
- ✅ Lowest latency

---

## 🎓 Knowledge Check

1. **What is the minimum number of brokers needed for RF=3?**
   <details>
   <summary>Answer</summary>
   3 brokers minimum. Each replica must be on a different broker.
   </details>

2. **With RF=3 and min.insync.replicas=2, how many broker failures can you tolerate?**
   <details>
   <summary>Answer</summary>
   1 broker failure. You'll still have 2 in-sync replicas (leader + 1 follower).
   </details>

3. **What happens if a producer uses acks=all but min.insync.replicas is not set?**
   <details>
   <summary>Answer</summary>
   If all followers go down, the producer will still get an ACK from just the leader, risking data loss.
   </details>

4. **Can consumers read from followers?**
   <details>
   <summary>Answer</summary>
   By default, no. Consumers read from the leader. However, Kafka 2.4+ supports follower fetching for consumers in the same datacenter as the follower.
   </details>

---

## 📊 Durability vs Latency vs Throughput

```
┌──────────────────────────────────────────────────────────┐
│                    Trade-off Triangle                    │
│                                                          │
│                      Durability                          │
│                          ▲                               │
│                          │                               │
│                    acks=all                              │
│                  min.insync.replicas=2                   │
│                          │                               │
│                          │                               │
│        High Latency ◄────┼────► Low Latency              │
│        RF=5              │              RF=1             │
│                          │                               │
│                          │                               │
│                          ▼                               │
│                  Throughput/Latency                      │
│                                                          │
└──────────────────────────────────────────────────────────┘

Choose based on your use case!
```

---

## 📚 Key Takeaways

- ✅ **Replication** provides fault tolerance and high availability
- ✅ Each partition has **one leader** and **N-1 followers**
- ✅ **ISR** tracks replicas that are caught up with the leader
- ✅ **acks** controls producer durability guarantees
- ✅ **min.insync.replicas** prevents data loss scenarios
- ✅ **Best practice**: RF=3, min.insync.replicas=2, acks=all for production
- ✅ Kafka automatically handles leader election during failures

---

## 🚀 Next Steps

You now understand replication and fault tolerance! Next, we'll explore **ZooKeeper vs KRaft mode**.

**Continue to [Lesson 1.4: ZooKeeper vs KRaft Mode](./04-kraft-mode.md)** →

---

## 📖 Additional Resources

- [Kafka Replication Design](https://kafka.apache.org/documentation/#replication)
- [Kafka's Protocol for Leader Election](https://kafka.apache.org/documentation/#design_replicatedlog)
- [Confluent: Kafka Replication](https://www.confluent.io/blog/hands-free-kafka-replication-a-lesson-in-operational-simplicity/)
