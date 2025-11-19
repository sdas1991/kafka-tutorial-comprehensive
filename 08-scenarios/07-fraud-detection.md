# Scenario 7: Real-Time Fraud Detection System 🔍

## Problem Statement

Build a real-time fraud detection system for a payment platform processing **10 million transactions/day** with:
- Sub-10ms fraud scoring
- Machine learning model integration
- Rule-based and ML-based detection
- Real-time risk profiling
- Compliance reporting

### Business Requirements
- ✅ Detect fraud in real-time (<10ms)
- ✅ Process 10M+ transactions/day
- ✅ <0.1% false positive rate
- ✅ Block suspicious transactions immediately
- ✅ Adapt to new fraud patterns
- ✅ Maintain audit trail for 7 years

---

## Architecture

### System Design

```
┌─────────────────┐
│   Payment API   │
└────────┬────────┘
         │
         ▼
┌────────────────────────────────────────────┐
│         Kafka Streams Topology             │
├────────────────────────────────────────────┤
│                                            │
│  Stream: transactions.raw                  │
│         │                                  │
│         ├──► Enrichment (user profile)    │
│         │                                  │
│         ├──► Rule Engine                   │
│         │    ├─ Velocity checks            │
│         │    ├─ Amount thresholds          │
│         │    ├─ Geo-location anomaly       │
│         │    └─ Device fingerprint         │
│         │                                  │
│         ├──► ML Model Scoring              │
│         │    └─ XGBoost fraud score        │
│         │                                  │
│         └──► Risk Aggregation              │
│              └─ Combine rule + ML scores   │
│                                            │
│  Output: fraud.scores                      │
│  Output: blocked.transactions              │
│  Output: review.queue                      │
│                                            │
└────────────────────────────────────────────┘
         │              │              │
         ▼              ▼              ▼
┌──────────────┐ ┌──────────────┐ ┌──────────────┐
│  Alert Svc   │ │  Review Svc  │ │Analytics Svc │
└──────────────┘ └──────────────┘ └──────────────┘
```

### Data Flow

```
Transaction → Enrich → Rules → ML Model → Decision → Action

Example:
{
  "transactionId": "txn-123",
  "amount": 999.99,
  "userId": "user-456"
}
    ↓ Enrich with user profile
{
  "transactionId": "txn-123",
  "amount": 999.99,
  "userId": "user-456",
  "userAge": 45,
  "accountAge": 730,
  "avgTransaction": 150.00,
  "location": "US-CA"
}
    ↓ Apply Rules
{
  "ruleScores": {
    "velocityCheck": 0.8,      // Too many txns
    "amountCheck": 0.6,         // High amount
    "geoCheck": 0.2             // Normal location
  }
}
    ↓ ML Scoring
{
  "mlScore": 0.75,              // High fraud probability
  "finalScore": 0.72,           // Weighted combination
  "decision": "BLOCK"
}
```

---

## Kafka Topic Design

```bash
# Raw transaction stream
kafka-topics --create \
  --topic transactions.raw \
  --partitions 50 \
  --replication-factor 3 \
  --config retention.ms=86400000 \        # 1 day
  --config min.insync.replicas=2 \
  --config compression.type=lz4

# User profile data (KTable)
kafka-topics --create \
  --topic user.profiles \
  --partitions 50 \
  --replication-factor 3 \
  --config cleanup.policy=compact \        # Log compaction
  --config min.cleanable.dirty.ratio=0.01

# Device fingerprints (KTable)
kafka-topics --create \
  --topic device.fingerprints \
  --partitions 20 \
  --replication-factor 3 \
  --config cleanup.policy=compact

# Fraud scores output
kafka-topics --create \
  --topic fraud.scores \
  --partitions 50 \
  --replication-factor 3 \
  --config retention.ms=604800000 \        # 7 days
  --config min.insync.replicas=2

# Blocked transactions
kafka-topics --create \
  --topic blocked.transactions \
  --partitions 10 \
  --replication-factor 3 \
  --config retention.ms=220903200000       # 7 years (compliance)

# Transactions needing review
kafka-topics --create \
  --topic review.queue \
  --partitions 5 \
  --replication-factor 3
```

---

## Implementation: Kafka Streams

### Fraud Detection Topology (Java)

```java
package com.fintech.fraud;

import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.common.serialization.Serdes;
import java.time.Duration;
import java.util.Properties;

public class FraudDetectionStream {

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "fraud-detection-v1");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        // Performance optimizations
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 4);
        props.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG, 10 * 1024 * 1024); // 10MB

        StreamsBuilder builder = new StreamsBuilder();

        // 1. Read transaction stream
        KStream<String, Transaction> transactions = builder
            .stream("transactions.raw", Consumed.with(Serdes.String(), transactionSerde()))
            .selectKey((key, txn) -> txn.getUserId()); // Re-key by userId

        // 2. Load user profiles (KTable)
        KTable<String, UserProfile> userProfiles = builder
            .table("user.profiles", Consumed.with(Serdes.String(), userProfileSerde()));

        // 3. Enrich transactions with user profile
        KStream<String, EnrichedTransaction> enriched = transactions
            .leftJoin(userProfiles,
                (txn, profile) -> new EnrichedTransaction(txn, profile));

        // 4. Apply rule-based checks
        KStream<String, EnrichedTransaction> withRuleScores = enriched
            .mapValues(FraudDetectionStream::applyRules);

        // 5. Velocity check (count transactions per user in 5-minute window)
        KTable<Windowed<String>, Long> txnVelocity = transactions
            .groupByKey()
            .windowedBy(TimeWindows.of(Duration.ofMinutes(5)))
            .count();

        // 6. Join with velocity data
        KStream<String, EnrichedTransaction> withVelocity = withRuleScores
            .leftJoin(txnVelocity,
                (enrichedTxn, count) -> {
                    enrichedTxn.setTransactionCount(count != null ? count : 0L);
                    return enrichedTxn;
                },
                JoinWindows.of(Duration.ofMinutes(5)));

        // 7. ML Model Scoring
        KStream<String, ScoredTransaction> scored = withVelocity
            .mapValues(FraudDetectionStream::applyMLModel);

        // 8. Make decision
        KStream<String, ScoredTransaction> withDecision = scored
            .mapValues(FraudDetectionStream::makeDecision);

        // 9. Branch based on decision
        Map<String, KStream<String, ScoredTransaction>> branches = withDecision
            .split(Named.as("decision-"))
            .branch((key, txn) -> txn.getDecision() == Decision.BLOCK,
                Branched.as("blocked"))
            .branch((key, txn) -> txn.getDecision() == Decision.REVIEW,
                Branched.as("review"))
            .branch((key, txn) -> txn.getDecision() == Decision.APPROVE,
                Branched.as("approved"))
            .noDefaultBranch();

        // 10. Output to respective topics
        branches.get("decision-blocked")
            .to("blocked.transactions", Produced.with(Serdes.String(), scoredTxnSerde()));

        branches.get("decision-review")
            .to("review.queue", Produced.with(Serdes.String(), scoredTxnSerde()));

        // All scores to analytics
        withDecision.to("fraud.scores", Produced.with(Serdes.String(), scoredTxnSerde()));

        // Build and start topology
        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();

        // Graceful shutdown
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }

    /**
     * Apply rule-based fraud checks
     */
    private static EnrichedTransaction applyRules(EnrichedTransaction txn) {
        Map<String, Double> ruleScores = new HashMap<>();

        // Rule 1: Amount threshold
        if (txn.getAmount() > 1000) {
            ruleScores.put("highAmount", 0.7);
        }

        // Rule 2: First transaction
        if (txn.getUserProfile().getTransactionCount() == 0) {
            ruleScores.put("firstTransaction", 0.5);
        }

        // Rule 3: Geo-location anomaly
        String currentCountry = txn.getLocation().getCountry();
        String userCountry = txn.getUserProfile().getPrimaryCountry();
        if (!currentCountry.equals(userCountry)) {
            ruleScores.put("geoAnomaly", 0.8);
        }

        // Rule 4: Unusual time
        int hour = txn.getTimestamp().getHour();
        if (hour >= 2 && hour <= 5) {
            ruleScores.put("unusualTime", 0.4);
        }

        txn.setRuleScores(ruleScores);
        return txn;
    }

    /**
     * Apply ML model for fraud scoring
     */
    private static ScoredTransaction applyMLModel(EnrichedTransaction txn) {
        // Feature extraction
        double[] features = extractFeatures(txn);

        // Load model (in production, use model server or embedded model)
        double mlScore = MLModel.predict(features);

        // Combine rule scores and ML score
        double ruleScore = txn.getRuleScores().values().stream()
            .mapToDouble(Double::doubleValue)
            .average()
            .orElse(0.0);

        // Weighted combination (70% ML, 30% rules)
        double finalScore = (mlScore * 0.7) + (ruleScore * 0.3);

        return new ScoredTransaction(txn, mlScore, ruleScore, finalScore);
    }

    /**
     * Make fraud decision based on score
     */
    private static ScoredTransaction makeDecision(ScoredTransaction txn) {
        if (txn.getFinalScore() > 0.8) {
            txn.setDecision(Decision.BLOCK);
        } else if (txn.getFinalScore() > 0.5) {
            txn.setDecision(Decision.REVIEW);
        } else {
            txn.setDecision(Decision.APPROVE);
        }
        return txn;
    }

    /**
     * Extract ML features from enriched transaction
     */
    private static double[] extractFeatures(EnrichedTransaction txn) {
        return new double[] {
            txn.getAmount(),
            txn.getUserProfile().getAccountAgeDays(),
            txn.getUserProfile().getAvgTransactionAmount(),
            txn.getTransactionCount(),
            txn.getLocation().equals(txn.getUserProfile().getPrimaryLocation()) ? 1 : 0,
            // ... more features
        };
    }
}

/**
 * Simple ML Model wrapper (use TensorFlow/ONNX in production)
 */
class MLModel {
    private static XGBoostModel model;

    static {
        // Load pre-trained model
        model = loadModel("fraud-model-v1.xgb");
    }

    public static double predict(double[] features) {
        return model.predict(features)[0];
    }

    private static XGBoostModel loadModel(String path) {
        // Implementation to load model
        return null;
    }
}
```

### Real-Time Feature Store (Python)

```python
from kafka import KafkaConsumer, KafkaProducer
from collections import defaultdict
import json
import redis
import time

class FeatureStore:
    """
    Real-time feature store for fraud detection
    Maintains user behavior features in Redis
    """

    def __init__(self):
        self.redis_client = redis.Redis(host='localhost', port=6379, db=0)

        self.consumer = KafkaConsumer(
            'transactions.raw',
            bootstrap_servers=['localhost:9092'],
            group_id='feature-store-updater',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )

        self.producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )

    def update_features(self):
        """
        Update real-time features based on transaction stream
        """
        for message in self.consumer:
            txn = message.value
            user_id = txn['userId']

            # Update velocity features
            self.update_velocity(user_id, txn)

            # Update amount statistics
            self.update_amount_stats(user_id, txn)

            # Update location history
            self.update_location_history(user_id, txn)

    def update_velocity(self, user_id, txn):
        """
        Track transaction velocity (count in time windows)
        """
        current_time = int(time.time())

        # 5-minute window
        key_5min = f"velocity:5min:{user_id}"
        self.redis_client.zadd(key_5min, {txn['transactionId']: current_time})
        self.redis_client.zremrangebyscore(key_5min, 0, current_time - 300)
        self.redis_client.expire(key_5min, 300)

        count_5min = self.redis_client.zcard(key_5min)

        # 1-hour window
        key_1hr = f"velocity:1hr:{user_id}"
        self.redis_client.zadd(key_1hr, {txn['transactionId']: current_time})
        self.redis_client.zremrangebyscore(key_1hr, 0, current_time - 3600)
        self.redis_client.expire(key_1hr, 3600)

        count_1hr = self.redis_client.zcard(key_1hr)

        # Publish updated features
        self.producer.send('user.features', value={
            'userId': user_id,
            'velocity_5min': count_5min,
            'velocity_1hr': count_1hr,
            'timestamp': current_time
        })

    def update_amount_stats(self, user_id, txn):
        """
        Track running statistics of transaction amounts
        """
        key = f"amount_stats:{user_id}"

        # Get current stats
        stats = self.redis_client.hgetall(key)

        if stats:
            count = int(stats.get(b'count', 0))
            sum_amt = float(stats.get(b'sum', 0))
            sum_sq = float(stats.get(b'sum_sq', 0))
        else:
            count, sum_amt, sum_sq = 0, 0.0, 0.0

        # Update stats
        amount = txn['amount']
        count += 1
        sum_amt += amount
        sum_sq += amount ** 2

        avg = sum_amt / count
        variance = (sum_sq / count) - (avg ** 2)
        stddev = variance ** 0.5

        # Store updated stats
        self.redis_client.hset(key, mapping={
            'count': count,
            'sum': sum_amt,
            'sum_sq': sum_sq,
            'avg': avg,
            'stddev': stddev
        })
        self.redis_client.expire(key, 86400 * 90)  # 90 days

    def update_location_history(self, user_id, txn):
        """
        Track user's location history
        """
        key = f"locations:{user_id}"
        location = txn.get('location', {}).get('country', 'UNKNOWN')

        # Add to sorted set with timestamp
        self.redis_client.zadd(key, {location: time.time()})

        # Keep only last 100 locations
        self.redis_client.zremrangebyrank(key, 0, -101)

        self.redis_client.expire(key, 86400 * 365)  # 1 year

if __name__ == '__main__':
    feature_store = FeatureStore()
    feature_store.update_features()
```

---

## Performance Optimization

### Latency Optimization

```java
// Kafka Streams optimizations for low latency
props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100);
props.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG, 0); // Disable caching
props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, Runtime.getRuntime().availableProcessors());

// Producer optimizations
props.put(ProducerConfig.LINGER_MS_CONFIG, 0);  // No batching
props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");  // Fast compression
props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);

// Consumer optimizations
props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1);
props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 10);
```

### Throughput vs Latency

```
Configuration Profile: Ultra-Low Latency
- Partitions: 50
- Replication: 3
- min.insync.replicas: 2
- Compression: lz4
- Batching: Minimal
- Result: p99 latency < 10ms, 100K txn/sec

Configuration Profile: High Throughput
- Partitions: 100
- Compression: zstd
- Batching: Aggressive
- Result: p99 latency < 100ms, 1M txn/sec
```

---

## Monitoring Dashboard

### Key Metrics

```yaml
# Fraud Detection Metrics
fraud.detection.latency.p99: < 10ms
fraud.detection.throughput: > 100,000/sec
fraud.block.rate: 0.5% - 2%
fraud.review.rate: 3% - 5%
fraud.false_positive.rate: < 0.1%

# Kafka Streams Metrics
kafka.streams.commit.latency: < 100ms
kafka.streams.process.latency: < 5ms
kafka.streams.records.lag: < 1000

# ML Model Metrics
ml.model.latency: < 3ms
ml.model.accuracy: > 95%
ml.model.precision: > 90%
ml.model.recall: > 85%
```

### Prometheus Queries

```promql
# Fraud detection rate
rate(fraud_detections_total{decision="BLOCK"}[5m])

# Processing latency
histogram_quantile(0.99, rate(fraud_processing_duration_seconds_bucket[5m]))

# False positive rate
fraud_false_positives_total / fraud_decisions_total{decision="BLOCK"}

# Consumer lag
kafka_consumer_lag{topic="transactions.raw"}
```

---

## ML Model Training Pipeline

```python
from pyspark.sql import SparkSession
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.feature import VectorAssembler

# Read training data from Kafka
spark = SparkSession.builder.appName("FraudModelTraining").getOrCreate()

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "fraud.labeled_data") \
    .load()

# Feature engineering
feature_cols = [
    'amount', 'account_age_days', 'avg_txn_amount',
    'velocity_5min', 'velocity_1hr', 'geo_distance'
]

assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
df_features = assembler.transform(df)

# Train model
gbt = GBTClassifier(labelCol="is_fraud", featuresCol="features", maxIter=100)
model = gbt.fit(df_features)

# Export model
model.write().overwrite().save("s3://models/fraud-detection/v2")

# Deploy to Kafka Streams
# (model will be loaded in Kafka Streams app)
```

---

## Testing

### Load Test

```bash
# Generate 1M test transactions
kafka-producer-perf-test \
  --topic transactions.raw \
  --num-records 1000000 \
  --record-size 512 \
  --throughput 100000 \
  --producer-props bootstrap.servers=localhost:9092 \
                     compression.type=lz4 \
                     linger.ms=1
```

### Chaos Engineering

```python
# Simulate broker failure
import chaoslib

experiment = {
    "title": "Kafka Broker Failure",
    "steady-state-hypothesis": {
        "title": "System processes transactions",
        "probes": [{
            "type": "probe",
            "name": "check-transaction-processing",
            "tolerance": {"type": "range", "range": [95, 100]},
            "provider": {
                "type": "python",
                "module": "metrics",
                "func": "get_processing_rate"
            }
        }]
    },
    "method": [{
        "type": "action",
        "name": "stop-kafka-broker",
        "provider": {
            "type": "python",
            "module": "kafka_chaos",
            "func": "stop_broker",
            "arguments": {"broker_id": 1}
        }
    }]
}
```

---

## Cost Optimization

```
Monthly Cost for 10M txn/day:

Kafka Cluster (5 x r5.2xlarge):
  - Compute: $2,520/month
  - Storage: 10TB EBS: $800/month

Kafka Streams Apps (10 x c5.xlarge):
  - Compute: $1,460/month

Redis Cluster (3 x r5.large):
  - Compute: $438/month

Data Transfer: $500/month

Total: ~$5,718/month
Unit Cost: $0.019 per 1K transactions
```

---

## Key Takeaways

1. **Kafka Streams** ideal for real-time ML inference
2. **State stores** enable windowed aggregations
3. **KTables** for user profiles and lookups
4. **Low latency** achievable with proper configuration
5. **Exactly-once** semantics prevent duplicate processing
6. **Monitoring** critical for detecting model drift

---

**Next**: [Trading Platform Event Bus →](./08-trading-platform.md)
