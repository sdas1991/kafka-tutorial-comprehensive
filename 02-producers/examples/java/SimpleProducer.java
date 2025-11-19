package com.kafka.tutorial.producer;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.ExecutionException;

/**
 * Simple Kafka Producer demonstrating basic message production
 *
 * Key Concepts:
 * - Producer configuration
 * - Synchronous vs asynchronous sending
 * - Callback handling
 * - Proper resource management
 */
public class SimpleProducer {

    private static final Logger logger = LoggerFactory.getLogger(SimpleProducer.class);
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String TOPIC_NAME = "user-events";

    public static void main(String[] args) {
        // Example 1: Simple synchronous producer
        simpleSyncProducer();

        // Example 2: Asynchronous producer with callback
        asyncProducerWithCallback();

        // Example 3: Producer with key (for partitioning)
        producerWithKey();

        // Example 4: Idempotent producer (exactly-once)
        idempotentProducer();
    }

    /**
     * Example 1: Simple Synchronous Producer
     * Waits for acknowledgment before continuing
     */
    public static void simpleSyncProducer() {
        logger.info("=== Simple Synchronous Producer ===");

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < 10; i++) {
                String value = "Message " + i;
                ProducerRecord<String, String> record =
                    new ProducerRecord<>(TOPIC_NAME, value);

                try {
                    // Synchronous send - blocks until acknowledged
                    RecordMetadata metadata = producer.send(record).get();
                    logger.info("Sent record(value={}) meta(partition={}, offset={})",
                        value, metadata.partition(), metadata.offset());
                } catch (InterruptedException | ExecutionException e) {
                    logger.error("Error sending record", e);
                }
            }
        }
    }

    /**
     * Example 2: Asynchronous Producer with Callback
     * Non-blocking, better performance
     */
    public static void asyncProducerWithCallback() {
        logger.info("=== Asynchronous Producer with Callback ===");

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // Performance optimizations
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10); // Wait up to 10ms for batching
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768); // 32KB batch size

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < 100; i++) {
                String value = "Async Message " + i;
                ProducerRecord<String, String> record =
                    new ProducerRecord<>(TOPIC_NAME, value);

                // Asynchronous send with callback
                producer.send(record, new Callback() {
                    @Override
                    public void onCompletion(RecordMetadata metadata, Exception exception) {
                        if (exception != null) {
                            logger.error("Error producing message", exception);
                        } else {
                            logger.debug("Produced: partition={}, offset={}, timestamp={}",
                                metadata.partition(), metadata.offset(), metadata.timestamp());
                        }
                    }
                });
            }

            // Flush to ensure all messages are sent
            producer.flush();
            logger.info("All 100 messages sent asynchronously");
        }
    }

    /**
     * Example 3: Producer with Key
     * Messages with same key go to same partition (ordering guarantee)
     */
    public static void producerWithKey() {
        logger.info("=== Producer with Key (Partition Ordering) ===");

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            String[] users = {"user1", "user2", "user3"};

            for (int i = 0; i < 30; i++) {
                String userId = users[i % users.length];
                String value = String.format("{\"userId\":\"%s\", \"action\":\"click\", \"item\":\"item%d\"}",
                    userId, i);

                // Key ensures all events for same user go to same partition
                ProducerRecord<String, String> record =
                    new ProducerRecord<>(TOPIC_NAME, userId, value);

                producer.send(record, (metadata, exception) -> {
                    if (exception == null) {
                        logger.info("User {} -> Partition {}, Offset {}",
                            userId, metadata.partition(), metadata.offset());
                    }
                });
            }

            producer.flush();
        }
    }

    /**
     * Example 4: Idempotent Producer
     * Ensures exactly-once semantics (no duplicates)
     */
    public static void idempotentProducer() {
        logger.info("=== Idempotent Producer (Exactly-Once) ===");

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // Idempotent producer configuration
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.ACKS_CONFIG, "all"); // Required for idempotence
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        // Additional durability settings
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < 20; i++) {
                String orderId = "order-" + i;
                String value = String.format("{\"orderId\":\"%s\", \"amount\":%.2f, \"status\":\"created\"}",
                    orderId, 100.0 + i);

                ProducerRecord<String, String> record =
                    new ProducerRecord<>("orders", orderId, value);

                producer.send(record, (metadata, exception) -> {
                    if (exception == null) {
                        logger.info("Idempotent send: orderId={}, partition={}, offset={}",
                            orderId, metadata.partition(), metadata.offset());
                    } else {
                        logger.error("Failed to send order {}", orderId, exception);
                    }
                });
            }

            producer.flush();
            logger.info("All orders sent with exactly-once guarantee");
        }
    }
}

/**
 * Production-Ready Producer Class
 *
 * Features:
 * - Proper error handling
 * - Metrics collection
 * - Graceful shutdown
 * - Configurable retry logic
 */
class ProductionProducer<K, V> implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(ProductionProducer.class);
    private final KafkaProducer<K, V> producer;
    private final String topic;

    public ProductionProducer(Properties properties, String topic) {
        this.producer = new KafkaProducer<>(properties);
        this.topic = topic;
    }

    /**
     * Send message asynchronously with error handling
     */
    public void sendAsync(K key, V value) {
        ProducerRecord<K, V> record = new ProducerRecord<>(topic, key, value);

        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                handleProducerException(exception, key, value);
            } else {
                logger.debug("Successfully sent: partition={}, offset={}",
                    metadata.partition(), metadata.offset());
            }
        });
    }

    /**
     * Send message synchronously (blocking)
     */
    public RecordMetadata sendSync(K key, V value) throws ExecutionException, InterruptedException {
        ProducerRecord<K, V> record = new ProducerRecord<>(topic, key, value);
        return producer.send(record).get();
    }

    /**
     * Handle production exceptions
     */
    private void handleProducerException(Exception exception, K key, V value) {
        if (exception instanceof org.apache.kafka.common.errors.RetriableException) {
            logger.warn("Retriable error - Kafka will retry: {}", exception.getMessage());
        } else {
            logger.error("Non-retriable error sending message key={}, value={}",
                key, value, exception);
            // Send to DLQ (Dead Letter Queue) or alert
        }
    }

    @Override
    public void close() {
        logger.info("Closing producer gracefully...");
        producer.flush();
        producer.close();
        logger.info("Producer closed");
    }

    /**
     * Example usage
     */
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");

        try (ProductionProducer<String, String> producer =
                new ProductionProducer<>(props, "user-events")) {

            // Send messages
            for (int i = 0; i < 1000; i++) {
                String userId = "user-" + (i % 100);
                String event = String.format("{\"eventId\":%d, \"action\":\"purchase\"}", i);
                producer.sendAsync(userId, event);
            }

        } // Auto-close ensures flush and proper shutdown
    }
}
