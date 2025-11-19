# Scenario 1: E-Commerce Order Processing Pipeline 🛒

## Problem Statement

Design a scalable, fault-tolerant order processing system for an e-commerce platform handling **100,000 orders/day** with:
- Order validation
- Payment processing
- Inventory reservation
- Shipping coordination
- Email notifications
- Analytics tracking

### Business Requirements
- ✅ Process orders within 5 seconds
- ✅ Exactly-once order processing (no duplicates)
- ✅ Maintain order state consistency
- ✅ Support order cancellation and refunds
- ✅ Audit trail for all order events
- ✅ Real-time order tracking for customers

---

## Architecture

### System Design

```
┌──────────────┐
│   Frontend   │
│   (Web/App)  │
└──────┬───────┘
       │ HTTP POST /orders
       ▼
┌──────────────────────┐
│   API Gateway        │
│   (Order Service)    │
└──────┬───────────────┘
       │ Produce
       ▼
╔══════════════════════════════════════════════════╗
║              KAFKA CLUSTER                       ║
╠══════════════════════════════════════════════════╣
║                                                  ║
║  Topic: orders.created (5 partitions, RF=3)      ║
║         ▼                                        ║
║  Topic: orders.validated                         ║
║         ▼                                        ║
║  Topic: payments.requested                       ║
║         ▼                                        ║
║  Topic: payments.completed                       ║
║         ▼                                        ║
║  Topic: inventory.reserved                       ║
║         ▼                                        ║
║  Topic: shipping.requested                       ║
║         ▼                                        ║
║  Topic: orders.completed                         ║
║                                                  ║
╚══════════════════════════════════════════════════╝
       │              │              │
       ▼              ▼              ▼
┌─────────────┐ ┌──────────────┐ ┌──────────────┐
│ Validation  │ │   Payment    │ │  Inventory   │
│  Service    │ │   Service    │ │   Service    │
└─────────────┘ └──────────────┘ └──────────────┘
       │              │              │
       ▼              ▼              ▼
┌─────────────┐ ┌──────────────┐ ┌──────────────┐
│  Shipping   │ │ Notification │ │  Analytics   │
│  Service    │ │   Service    │ │   Service    │
└─────────────┘ └──────────────┘ └──────────────┘
```

---

## Kafka Topic Design

### Topic Configuration

```bash
# 1. Order Created Events
kafka-topics --create \
  --topic orders.created \
  --partitions 5 \
  --replication-factor 3 \
  --config retention.ms=2592000000 \       # 30 days
  --config min.insync.replicas=2 \
  --config compression.type=lz4

# 2. Order Validated Events
kafka-topics --create \
  --topic orders.validated \
  --partitions 5 \
  --replication-factor 3 \
  --config retention.ms=2592000000 \
  --config min.insync.replicas=2

# 3. Payment Events
kafka-topics --create \
  --topic payments.requested \
  --partitions 5 \
  --replication-factor 3 \
  --config retention.ms=7776000000 \       # 90 days (compliance)
  --config min.insync.replicas=2

kafka-topics --create \
  --topic payments.completed \
  --partitions 5 \
  --replication-factor 3 \
  --config retention.ms=7776000000

# 4. Inventory Events
kafka-topics --create \
  --topic inventory.reserved \
  --partitions 10 \                        # More partitions for high volume
  --replication-factor 3 \
  --config retention.ms=604800000          # 7 days

# 5. Shipping Events
kafka-topics --create \
  --topic shipping.requested \
  --partitions 5 \
  --replication-factor 3

# 6. Order Completion Events
kafka-topics --create \
  --topic orders.completed \
  --partitions 5 \
  --replication-factor 3 \
  --config retention.ms=2592000000
```

### Message Schema (Avro)

```json
{
  "namespace": "com.ecommerce.orders",
  "type": "record",
  "name": "OrderCreated",
  "fields": [
    {"name": "orderId", "type": "string"},
    {"name": "customerId", "type": "string"},
    {"name": "orderTimestamp", "type": "long", "logicalType": "timestamp-millis"},
    {"name": "items", "type": {
      "type": "array",
      "items": {
        "type": "record",
        "name": "OrderItem",
        "fields": [
          {"name": "productId", "type": "string"},
          {"name": "quantity", "type": "int"},
          {"name": "pricePerUnit", "type": "double"}
        ]
      }
    }},
    {"name": "totalAmount", "type": "double"},
    {"name": "shippingAddress", "type": {
      "type": "record",
      "name": "Address",
      "fields": [
        {"name": "street", "type": "string"},
        {"name": "city", "type": "string"},
        {"name": "state", "type": "string"},
        {"name": "zipCode", "type": "string"},
        {"name": "country", "type": "string"}
      ]
    }},
    {"name": "paymentMethod", "type": "string"},
    {"name": "status", "type": "string", "default": "CREATED"}
  ]
}
```

---

## Implementation

### Producer: Order Service (Java)

```java
package com.ecommerce.orders;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

public class OrderProducer {

    private static final Logger logger = LoggerFactory.getLogger(OrderProducer.class);
    private final KafkaProducer<String, OrderCreated> producer;
    private static final String TOPIC = "orders.created";

    public OrderProducer(String bootstrapServers, String schemaRegistryUrl) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put("schema.registry.url", schemaRegistryUrl);

        // Exactly-once semantics
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        // Performance
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);

        this.producer = new KafkaProducer<>(props);
    }

    public String createOrder(OrderRequest request) throws ExecutionException, InterruptedException {
        String orderId = UUID.randomUUID().toString();

        // Build Avro message
        OrderCreated order = OrderCreated.newBuilder()
            .setOrderId(orderId)
            .setCustomerId(request.getCustomerId())
            .setOrderTimestamp(System.currentTimeMillis())
            .setItems(request.getItems())
            .setTotalAmount(calculateTotal(request.getItems()))
            .setShippingAddress(request.getShippingAddress())
            .setPaymentMethod(request.getPaymentMethod())
            .setStatus("CREATED")
            .build();

        // Use orderId as key for ordering guarantee
        ProducerRecord<String, OrderCreated> record =
            new ProducerRecord<>(TOPIC, orderId, order);

        // Synchronous send for immediate feedback
        RecordMetadata metadata = producer.send(record).get();

        logger.info("Order created: orderId={}, partition={}, offset={}",
            orderId, metadata.partition(), metadata.offset());

        return orderId;
    }

    private double calculateTotal(List<OrderItem> items) {
        return items.stream()
            .mapToDouble(item -> item.getQuantity() * item.getPricePerUnit())
            .sum();
    }

    public void close() {
        producer.close();
    }
}
```

### Consumer: Validation Service (Python)

```python
from confluent_kafka import Consumer, KafkaError
from confluent_kafka.avro import AvroConsumer
from confluent_kafka.avro.serializer import SerializerError
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class OrderValidationConsumer:
    def __init__(self, bootstrap_servers, schema_registry_url, group_id):
        self.consumer = AvroConsumer({
            'bootstrap.servers': bootstrap_servers,
            'schema.registry.url': schema_registry_url,
            'group.id': group_id,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False,  # Manual commit for reliability
            'max.poll.interval.ms': 300000,
        })

        self.consumer.subscribe(['orders.created'])

    def validate_order(self, order):
        """
        Validate order business rules
        """
        validations = {
            'has_items': len(order['items']) > 0,
            'valid_amount': order['totalAmount'] > 0,
            'has_address': order['shippingAddress'] is not None,
            'valid_payment': order['paymentMethod'] in ['CREDIT_CARD', 'PAYPAL', 'BANK_TRANSFER']
        }

        is_valid = all(validations.values())

        if not is_valid:
            logger.warning(f"Order validation failed: {order['orderId']}, {validations}")

        return is_valid, validations

    def process_messages(self):
        try:
            while True:
                msg = self.consumer.poll(timeout=1.0)

                if msg is None:
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        logger.error(f"Consumer error: {msg.error()}")
                        break

                order = msg.value()
                order_id = msg.key()

                logger.info(f"Processing order: {order_id}")

                # Validate order
                is_valid, validations = self.validate_order(order)

                if is_valid:
                    # Produce to orders.validated topic
                    self.produce_validated_order(order)
                else:
                    # Produce to orders.validation_failed topic
                    self.produce_failed_validation(order, validations)

                # Commit offset after processing
                self.consumer.commit(asynchronous=False)

        except KeyboardInterrupt:
            logger.info("Shutting down consumer...")
        finally:
            self.consumer.close()

    def produce_validated_order(self, order):
        # Implementation to produce to validated topic
        pass

    def produce_failed_validation(self, order, validations):
        # Implementation to produce to failed validation topic
        pass

if __name__ == '__main__':
    consumer = OrderValidationConsumer(
        bootstrap_servers='localhost:9092',
        schema_registry_url='http://localhost:8081',
        group_id='order-validation-service'
    )
    consumer.process_messages()
```

### Consumer: Payment Service (Node.js)

```javascript
const { Kafka } = require('kafkajs');
const { SchemaRegistry } = require('@kafkajs/confluent-schema-registry');

class PaymentProcessor {
  constructor(config) {
    this.kafka = new Kafka({
      clientId: 'payment-service',
      brokers: config.brokers,
    });

    this.registry = new SchemaRegistry({
      host: config.schemaRegistryUrl,
    });

    this.consumer = this.kafka.consumer({
      groupId: 'payment-processing-service',
      sessionTimeout: 30000,
      heartbeatInterval: 3000,
    });

    this.producer = this.kafka.producer({
      idempotent: true,
      maxInFlightRequests: 5,
      transactionalId: 'payment-service-txn',
    });
  }

  async start() {
    await this.consumer.connect();
    await this.producer.connect();

    await this.consumer.subscribe({
      topic: 'payments.requested',
      fromBeginning: false,
    });

    await this.consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          // Deserialize Avro message
          const order = await this.registry.decode(message.value);
          const orderId = message.key.toString();

          console.log(`Processing payment for order: ${orderId}`);

          // Process payment (external API call)
          const paymentResult = await this.processPayment(order);

          // Produce payment result within transaction
          const transaction = await this.producer.transaction();

          try {
            await transaction.send({
              topic: 'payments.completed',
              messages: [{
                key: orderId,
                value: await this.registry.encode(order.schemaId, {
                  orderId: orderId,
                  status: paymentResult.success ? 'COMPLETED' : 'FAILED',
                  transactionId: paymentResult.transactionId,
                  timestamp: Date.now(),
                }),
              }],
            });

            // Commit offset within transaction
            await transaction.sendOffsets({
              consumerGroupId: 'payment-processing-service',
              topics: [{
                topic: topic,
                partitions: [{
                  partition: partition,
                  offset: (parseInt(message.offset) + 1).toString(),
                }],
              }],
            });

            await transaction.commit();

            console.log(`Payment processed: ${orderId} - ${paymentResult.success}`);
          } catch (error) {
            await transaction.abort();
            throw error;
          }

        } catch (error) {
          console.error('Error processing payment:', error);
          // Implement DLQ logic here
        }
      },
    });
  }

  async processPayment(order) {
    // Simulate payment processing
    // In production, call payment gateway API
    return new Promise((resolve) => {
      setTimeout(() => {
        resolve({
          success: Math.random() > 0.05, // 95% success rate
          transactionId: `txn-${Date.now()}`,
        });
      }, 100);
    });
  }
}

const processor = new PaymentProcessor({
  brokers: ['localhost:9092'],
  schemaRegistryUrl: 'http://localhost:8081',
});

processor.start().catch(console.error);
```

---

## Scaling Considerations

### Throughput Scaling

| Load | Partitions | Consumer Instances | Broker Count |
|------|------------|-------------------|--------------|
| 10K orders/day | 3 | 3 | 3 |
| 100K orders/day | 5 | 5 | 3 |
| 1M orders/day | 10 | 10 | 5 |
| 10M orders/day | 20 | 20 | 10 |

### Resource Requirements

```yaml
# Kafka Broker
CPU: 8 cores
Memory: 32GB
Disk: 1TB SSD (RAID 10)
Network: 10Gbps

# Consumer Service
CPU: 2 cores
Memory: 4GB
Instances: Auto-scale based on lag
```

---

## Monitoring & Alerts

### Key Metrics

```yaml
Metrics to Monitor:
  - order.processing.latency (p50, p95, p99)
  - order.validation.failure_rate
  - payment.processing.success_rate
  - consumer.lag (all consumer groups)
  - kafka.broker.under_replicated_partitions

Alerts:
  - Consumer lag > 1000 messages
  - Processing latency > 5 seconds
  - Payment failure rate > 10%
  - Any partition offline
```

### Grafana Dashboard

```json
{
  "dashboard": {
    "title": "Order Processing Pipeline",
    "panels": [
      {
        "title": "Orders Created/sec",
        "type": "graph",
        "targets": [
          {
            "expr": "rate(orders_created_total[5m])"
          }
        ]
      },
      {
        "title": "Consumer Lag",
        "type": "graph",
        "targets": [
          {
            "expr": "kafka_consumergroup_lag{topic='orders.created'}"
          }
        ]
      }
    ]
  }
}
```

---

## Failure Scenarios & Solutions

### 1. Payment Service Down

**Problem**: Payment requests pile up
**Solution**:
- Consumer lag increases but messages are preserved
- Auto-scale payment service instances
- Alert on-call engineer if lag > threshold

### 2. Kafka Broker Failure

**Problem**: One broker goes down
**Solution**:
- Replication factor 3 ensures data safety
- ISR mechanism maintains availability
- New leader elected automatically

### 3. Duplicate Orders

**Problem**: User clicks "Place Order" twice
**Solution**:
- Idempotent producer prevents duplicates
- Deduplication at application level using orderId

### 4. Schema Evolution

**Problem**: Need to add new field to order
**Solution**:
- Use Avro with backward compatibility
- Schema Registry manages versions
- Old consumers continue working

---

## Testing Strategy

### Unit Tests
```python
def test_order_validation():
    validator = OrderValidator()
    order = create_test_order()
    assert validator.validate(order) == True

def test_invalid_order():
    validator = OrderValidator()
    order = create_test_order(items=[])
    assert validator.validate(order) == False
```

### Integration Tests
```java
@Test
public void testOrderProcessingPipeline() {
    // Produce order
    String orderId = orderProducer.createOrder(testOrder);

    // Wait for processing
    Thread.sleep(5000);

    // Verify order completed
    Order completedOrder = orderRepository.findById(orderId);
    assertEquals("COMPLETED", completedOrder.getStatus());
}
```

### Load Tests
```bash
# Using kafka-producer-perf-test
kafka-producer-perf-test \
  --topic orders.created \
  --num-records 100000 \
  --record-size 1024 \
  --throughput 1000 \
  --producer-props bootstrap.servers=localhost:9092
```

---

## Best Practices Applied

✅ **Exactly-once semantics** via idempotent producer
✅ **Partition by orderId** for ordering guarantee
✅ **Avro schemas** with Schema Registry
✅ **Replication factor 3** for durability
✅ **min.insync.replicas=2** prevents data loss
✅ **Manual offset commits** for reliability
✅ **Transactions** for atomic multi-topic writes
✅ **Dead letter queues** for failed messages
✅ **Monitoring** and alerting
✅ **Graceful degradation** on failures

---

## Cost Estimation (AWS)

```
Assumptions: 100K orders/day, 30-day retention

Kafka Cluster (3 x m5.2xlarge):
  - Compute: $1,008/month
  - Storage: 3TB EBS GP3: $240/month

Consumer Services (10 x t3.medium):
  - Compute: $304/month

Data Transfer: ~$100/month

Total: ~$1,652/month for 100K orders/day
```

---

## Key Takeaways

1. **Event-driven architecture** decouples services
2. **Kafka provides durability** and reliability
3. **Partitioning enables** horizontal scaling
4. **Exactly-once semantics** prevents duplicates
5. **Schema Registry** manages schema evolution
6. **Monitoring is critical** for production systems

---

**Next Scenario**: [Inventory Management System →](./02-inventory-management.md)
