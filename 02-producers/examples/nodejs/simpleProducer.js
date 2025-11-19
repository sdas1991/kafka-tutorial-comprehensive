/**
 * Kafka Producer Examples in Node.js using KafkaJS
 *
 * Demonstrates:
 * 1. Simple producer
 * 2. Producer with transactions
 * 3. Batch producer
 * 4. Producer with compression
 * 5. Production-ready producer class
 *
 * Install: npm install kafkajs
 */

const { Kafka, CompressionTypes, logLevel } = require('kafkajs');

const BOOTSTRAP_SERVERS = ['localhost:9092'];
const CLIENT_ID = 'nodejs-producer';
const TOPIC_NAME = 'user-events';

// ===================================
// Example 1: Simple Producer
// ===================================
async function simpleProducer() {
  console.log('=== Simple Producer ===');

  const kafka = new Kafka({
    clientId: CLIENT_ID,
    brokers: BOOTSTRAP_SERVERS,
  });

  const producer = kafka.producer();

  try {
    await producer.connect();
    console.log('Producer connected');

    for (let i = 0; i < 10; i++) {
      const message = {
        key: `user-${i}`,
        value: JSON.stringify({
          userId: `user-${i}`,
          action: 'click',
          timestamp: Date.now(),
        }),
      };

      const metadata = await producer.send({
        topic: TOPIC_NAME,
        messages: [message],
      });

      console.log(`Sent message ${i}:`, {
        partition: metadata[0].partition,
        offset: metadata[0].baseOffset,
      });
    }
  } catch (error) {
    console.error('Error:', error);
  } finally {
    await producer.disconnect();
  }
}

// ===================================
// Example 2: Batch Producer (High Throughput)
// ===================================
async function batchProducer() {
  console.log('=== Batch Producer ===');

  const kafka = new Kafka({
    clientId: CLIENT_ID,
    brokers: BOOTSTRAP_SERVERS,
    logLevel: logLevel.INFO,
  });

  const producer = kafka.producer({
    // Performance optimizations
    allowAutoTopicCreation: false,
    transactionTimeout: 30000,
    compression: CompressionTypes.GZIP,
  });

  try {
    await producer.connect();

    // Prepare batch of messages
    const messages = [];
    for (let i = 0; i < 100; i++) {
      messages.push({
        key: `user-${i % 10}`,
        value: JSON.stringify({
          eventId: i,
          eventType: 'page_view',
          timestamp: Date.now(),
        }),
      });
    }

    // Send batch
    const startTime = Date.now();
    const metadata = await producer.send({
      topic: TOPIC_NAME,
      messages: messages,
    });
    const duration = Date.now() - startTime;

    console.log(`Sent ${messages.length} messages in ${duration}ms`);
    console.log(`Throughput: ${(messages.length / duration * 1000).toFixed(2)} msg/sec`);
  } catch (error) {
    console.error('Error:', error);
  } finally {
    await producer.disconnect();
  }
}

// ===================================
// Example 3: Producer with Partitioning
// ===================================
async function producerWithPartitioning() {
  console.log('=== Producer with Custom Partitioning ===');

  const kafka = new Kafka({
    clientId: CLIENT_ID,
    brokers: BOOTSTRAP_SERVERS,
  });

  const producer = kafka.producer({
    // Custom partitioner
    createPartitioner: () => {
      return ({ topic, partitionMetadata, message }) => {
        // VIP users to partition 0
        if (message.key && message.key.toString().startsWith('VIP-')) {
          return 0;
        }
        // Others round-robin
        const numPartitions = partitionMetadata.length;
        return Math.floor(Math.random() * numPartitions);
      };
    },
  });

  try {
    await producer.connect();

    const users = ['user-1', 'VIP-alice', 'user-2', 'VIP-bob', 'user-3'];

    for (const userId of users) {
      const metadata = await producer.send({
        topic: 'orders',
        messages: [{
          key: userId,
          value: JSON.stringify({
            userId,
            action: 'purchase',
            amount: 99.99,
          }),
        }],
      });

      console.log(`${userId} -> Partition ${metadata[0].partition}`);
    }
  } catch (error) {
    console.error('Error:', error);
  } finally {
    await producer.disconnect();
  }
}

// ===================================
// Example 4: Transactional Producer (Exactly-Once)
// ===================================
async function transactionalProducer() {
  console.log('=== Transactional Producer (Exactly-Once) ===');

  const kafka = new Kafka({
    clientId: CLIENT_ID,
    brokers: BOOTSTRAP_SERVERS,
  });

  const producer = kafka.producer({
    transactionalId: 'my-transactional-producer',
    maxInFlightRequests: 1,
    idempotent: true,
  });

  try {
    await producer.connect();

    // Start transaction
    const transaction = await producer.transaction();

    try {
      // Send messages within transaction
      await transaction.send({
        topic: 'orders',
        messages: [
          {
            key: 'order-1',
            value: JSON.stringify({ orderId: 'order-1', status: 'created' }),
          },
          {
            key: 'order-2',
            value: JSON.stringify({ orderId: 'order-2', status: 'created' }),
          },
        ],
      });

      await transaction.send({
        topic: 'inventory',
        messages: [
          {
            key: 'product-1',
            value: JSON.stringify({ productId: 'product-1', quantity: -1 }),
          },
        ],
      });

      // Commit transaction
      await transaction.commit();
      console.log('Transaction committed successfully');
    } catch (error) {
      // Abort transaction on error
      await transaction.abort();
      console.error('Transaction aborted:', error);
    }
  } catch (error) {
    console.error('Error:', error);
  } finally {
    await producer.disconnect();
  }
}

// ===================================
// Example 5: Production-Ready Producer Class
// ===================================
class ProductionKafkaProducer {
  constructor(config = {}) {
    this.kafka = new Kafka({
      clientId: config.clientId || CLIENT_ID,
      brokers: config.brokers || BOOTSTRAP_SERVERS,
      retry: {
        initialRetryTime: 100,
        retries: 8,
      },
    });

    this.producer = this.kafka.producer({
      allowAutoTopicCreation: false,
      transactionTimeout: 30000,
      compression: CompressionTypes.LZ4,
      idempotent: true,
      maxInFlightRequests: 5,
    });

    this.topic = config.topic || TOPIC_NAME;
    this.connected = false;

    // Metrics
    this.metrics = {
      messagesSent: 0,
      messagesFaild: 0,
      bytesProduced: 0,
    };
  }

  async connect() {
    if (!this.connected) {
      await this.producer.connect();
      this.connected = true;
      console.log('Producer connected');
    }
  }

  async send(key, value) {
    try {
      await this.connect();

      const message = {
        key: key,
        value: typeof value === 'string' ? value : JSON.stringify(value),
      };

      const metadata = await this.producer.send({
        topic: this.topic,
        messages: [message],
      });

      this.metrics.messagesSent++;
      this.metrics.bytesProduced += Buffer.byteLength(message.value);

      return metadata;
    } catch (error) {
      this.metrics.messagesFailed++;
      console.error('Send error:', error);
      throw error;
    }
  }

  async sendBatch(messages) {
    try {
      await this.connect();

      const formattedMessages = messages.map(msg => ({
        key: msg.key,
        value: typeof msg.value === 'string' ? msg.value : JSON.stringify(msg.value),
      }));

      const metadata = await this.producer.send({
        topic: this.topic,
        messages: formattedMessages,
      });

      this.metrics.messagesSent += messages.length;

      return metadata;
    } catch (error) {
      this.metrics.messagesFailed += messages.length;
      console.error('Batch send error:', error);
      throw error;
    }
  }

  getMetrics() {
    return { ...this.metrics };
  }

  async disconnect() {
    if (this.connected) {
      await this.producer.disconnect();
      this.connected = false;
      console.log('Producer disconnected');
      console.log('Final metrics:', this.metrics);
    }
  }
}

// ===================================
// Example 6: Producer with Error Handling
// ===================================
async function producerWithErrorHandling() {
  console.log('=== Producer with Error Handling ===');

  const kafka = new Kafka({
    clientId: CLIENT_ID,
    brokers: BOOTSTRAP_SERVERS,
    retry: {
      initialRetryTime: 300,
      retries: 10,
      multiplier: 2,
      maxRetryTime: 30000,
    },
  });

  const producer = kafka.producer();

  // Error handlers
  producer.on('producer.connect', () => {
    console.log('Producer connected event');
  });

  producer.on('producer.disconnect', () => {
    console.log('Producer disconnected event');
  });

  producer.on('producer.network.request_timeout', payload => {
    console.error('Request timeout:', payload);
  });

  try {
    await producer.connect();

    for (let i = 0; i < 20; i++) {
      try {
        await producer.send({
          topic: TOPIC_NAME,
          messages: [{
            key: `key-${i}`,
            value: JSON.stringify({ index: i, data: 'test' }),
          }],
          timeout: 30000,
        });
        console.log(`Message ${i} sent successfully`);
      } catch (error) {
        console.error(`Failed to send message ${i}:`, error.message);
        // Implement DLQ (Dead Letter Queue) logic here
      }
    }
  } catch (error) {
    console.error('Producer error:', error);
  } finally {
    await producer.disconnect();
  }
}

// ===================================
// Main Demo
// ===================================
async function main() {
  console.log('\n' + '='.repeat(60));
  console.log('KAFKA PRODUCER EXAMPLES IN NODE.JS');
  console.log('='.repeat(60) + '\n');

  // Run examples
  await simpleProducer();
  console.log('\n');

  await batchProducer();
  console.log('\n');

  await producerWithPartitioning();
  console.log('\n');

  // Production-ready example
  console.log('=== Production-Ready Producer ===');
  const producer = new ProductionKafkaProducer({
    topic: 'user-events',
  });

  try {
    for (let i = 0; i < 50; i++) {
      await producer.send(`user-${i % 10}`, {
        userId: `user-${i % 10}`,
        action: 'purchase',
        amount: 100 + i,
        timestamp: Date.now(),
      });
    }

    console.log('Metrics:', producer.getMetrics());
  } finally {
    await producer.disconnect();
  }

  console.log('\n' + '='.repeat(60));
  console.log('All examples completed!');
  console.log('='.repeat(60));
}

// Run if called directly
if (require.main === module) {
  main().catch(console.error);
}

module.exports = {
  simpleProducer,
  batchProducer,
  ProductionKafkaProducer,
};
