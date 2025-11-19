# Scenario 21: Saga Pattern Implementation 🔄

## Problem Statement

Implement distributed transactions across microservices for a travel booking system using the Saga pattern:
- Book flight
- Reserve hotel
- Book rental car
- Process payment

All must succeed or all must rollback (compensating transactions).

### Business Requirements
- ✅ Atomic cross-service operations
- ✅ Handle partial failures gracefully
- ✅ Maintain data consistency
- ✅ Provide visibility into saga state
- ✅ Support both orchestration and choreography patterns

---

## Architecture: Orchestration-Based Saga

```
┌──────────────────┐
│  API Gateway     │
└────────┬─────────┘
         │
         ▼
┌──────────────────────┐
│  Saga Orchestrator   │ ◄─── Manages saga state
└───┬──────────────┬───┘
    │              │
    ▼              ▼
╔═══════════════════════════════════════╗
║         KAFKA EVENT BUS               ║
╠═══════════════════════════════════════╣
║                                       ║
║  commands.flight.book                 ║
║  events.flight.booked                 ║
║  commands.flight.cancel               ║
║                                       ║
║  commands.hotel.reserve               ║
║  events.hotel.reserved                ║
║  commands.hotel.cancel                ║
║                                       ║
║  commands.car.book                    ║
║  events.car.booked                    ║
║  commands.car.cancel                  ║
║                                       ║
║  commands.payment.charge              ║
║  events.payment.completed             ║
║  commands.payment.refund              ║
║                                       ║
╚═══════════════════════════════════════╝
    │      │      │      │
    ▼      ▼      ▼      ▼
┌────┐  ┌────┐  ┌────┐  ┌────┐
│Flight│ │Hotel│ │ Car │ │Pay │
│ Svc  │ │ Svc │ │ Svc │ │Svc │
└────┘  └────┘  └────┘  └────┘
```

### Saga States

```
STARTED → FLIGHT_BOOKED → HOTEL_RESERVED → CAR_BOOKED → PAYMENT_COMPLETED → SUCCESS

         ↓ (failure)    ↓ (failure)       ↓ (failure)   ↓ (failure)
         COMPENSATING ← COMPENSATING ←─── COMPENSATING ← COMPENSATING
         ↓
         CANCELLED
```

---

## Kafka Topic Design

```bash
# Saga state store (compacted)
kafka-topics --create \
  --topic saga.states \
  --partitions 10 \
  --replication-factor 3 \
  --config cleanup.policy=compact \
  --config min.insync.replicas=2

# Command topics
kafka-topics --create \
  --topic commands.flight.book \
  --partitions 5 \
  --replication-factor 3

kafka-topics --create \
  --topic commands.hotel.reserve \
  --partitions 5 \
  --replication-factor 3

# Event topics
kafka-topics --create \
  --topic events.flight.booked \
  --partitions 5 \
  --replication-factor 3

kafka-topics --create \
  --topic events.hotel.reserved \
  --partitions 5 \
  --replication-factor 3

# Compensation command topics
kafka-topics --create \
  --topic commands.flight.cancel \
  --partitions 5 \
  --replication-factor 3
```

---

## Implementation: Saga Orchestrator

### Orchestrator (Java)

```java
package com.travel.saga;

import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.*;
import java.util.*;

public class TravelBookingSagaOrchestrator {

    private static final String SAGA_STATE_STORE = "saga-state-store";

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "saga-orchestrator");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

        // Enable exactly-once processing
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG,
            StreamsConfig.EXACTLY_ONCE_V2);

        StreamsBuilder builder = new StreamsBuilder();

        // Create state store for saga instances
        StoreBuilder<KeyValueStore<String, SagaState>> stateStore =
            Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(SAGA_STATE_STORE),
                Serdes.String(),
                sagaStateSerde()
            );
        builder.addStateStore(stateStore);

        // Process saga initiation
        builder.stream("saga.start", Consumed.with(Serdes.String(), sagaSerde()))
            .transformValues(() -> new SagaInitiator(), SAGA_STATE_STORE)
            .to("commands.flight.book");

        // Process flight booking response
        builder.stream("events.flight.booked", Consumed.with(Serdes.String(), eventSerde()))
            .transformValues(() -> new FlightBookedHandler(), SAGA_STATE_STORE)
            .to("commands.hotel.reserve");

        // Process hotel reservation response
        builder.stream("events.hotel.reserved", Consumed.with(Serdes.String(), eventSerde()))
            .transformValues(() -> new HotelReservedHandler(), SAGA_STATE_STORE)
            .to("commands.car.book");

        // Process car booking response
        builder.stream("events.car.booked", Consumed.with(Serdes.String(), eventSerde()))
            .transformValues(() -> new CarBookedHandler(), SAGA_STATE_STORE)
            .to("commands.payment.charge");

        // Process payment response
        builder.stream("events.payment.completed", Consumed.with(Serdes.String(), eventSerde()))
            .transformValues(() -> new PaymentCompletedHandler(), SAGA_STATE_STORE)
            .to("saga.completed");

        // Handle failures and trigger compensations
        builder.stream("events.flight.failed", Consumed.with(Serdes.String(), eventSerde()))
            .transformValues(() -> new FailureHandler(), SAGA_STATE_STORE)
            .to("saga.failed");

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }

    /**
     * Saga State Machine
     */
    static class SagaState {
        private String sagaId;
        private SagaStatus status;
        private Map<String, Object> data;
        private List<String> completedSteps;
        private long timestamp;

        public SagaState() {
            this.completedSteps = new ArrayList<>();
            this.data = new HashMap<>();
            this.status = SagaStatus.STARTED;
        }

        // Getters and setters...

        public void addCompletedStep(String step) {
            completedSteps.add(step);
        }

        public boolean canProceedToNext() {
            return status == SagaStatus.IN_PROGRESS;
        }
    }

    enum SagaStatus {
        STARTED, IN_PROGRESS, COMPENSATING, COMPLETED, FAILED
    }

    /**
     * Flight Booked Handler
     */
    static class FlightBookedHandler implements ValueTransformer<Event, Command> {
        private KeyValueStore<String, SagaState> stateStore;

        @Override
        public void init(ProcessorContext context) {
            this.stateStore = (KeyValueStore<String, SagaState>)
                context.getStateStore(SAGA_STATE_STORE);
        }

        @Override
        public Command transform(Event event) {
            String sagaId = event.getSagaId();
            SagaState state = stateStore.get(sagaId);

            if (state == null) {
                return null; // Saga not found
            }

            if (event.isSuccess()) {
                // Update saga state
                state.addCompletedStep("FLIGHT_BOOKED");
                state.setStatus(SagaStatus.IN_PROGRESS);
                state.getData().put("flightBookingId", event.getData().get("bookingId"));
                stateStore.put(sagaId, state);

                // Create next command (hotel reservation)
                return HotelReserveCommand.builder()
                    .sagaId(sagaId)
                    .checkIn(state.getData().get("checkIn"))
                    .checkOut(state.getData().get("checkOut"))
                    .build();
            } else {
                // Trigger compensation (no flight to cancel yet)
                state.setStatus(SagaStatus.FAILED);
                stateStore.put(sagaId, state);
                return null;
            }
        }

        @Override
        public void close() {}
    }

    /**
     * Failure Handler - Triggers Compensation
     */
    static class FailureHandler implements ValueTransformer<Event, List<Command>> {
        private KeyValueStore<String, SagaState> stateStore;

        @Override
        public void init(ProcessorContext context) {
            this.stateStore = (KeyValueStore<String, SagaState>)
                context.getStateStore(SAGA_STATE_STORE);
        }

        @Override
        public List<Command> transform(Event failureEvent) {
            String sagaId = failureEvent.getSagaId();
            SagaState state = stateStore.get(sagaId);

            if (state == null) {
                return Collections.emptyList();
            }

            // Mark as compensating
            state.setStatus(SagaStatus.COMPENSATING);
            stateStore.put(sagaId, state);

            // Generate compensation commands in reverse order
            List<Command> compensations = new ArrayList<>();

            if (state.getCompletedSteps().contains("PAYMENT_COMPLETED")) {
                compensations.add(createRefundCommand(state));
            }
            if (state.getCompletedSteps().contains("CAR_BOOKED")) {
                compensations.add(createCancelCarCommand(state));
            }
            if (state.getCompletedSteps().contains("HOTEL_RESERVED")) {
                compensations.add(createCancelHotelCommand(state));
            }
            if (state.getCompletedSteps().contains("FLIGHT_BOOKED")) {
                compensations.add(createCancelFlightCommand(state));
            }

            return compensations;
        }

        private Command createCancelFlightCommand(SagaState state) {
            return CancelFlightCommand.builder()
                .sagaId(state.getSagaId())
                .bookingId(state.getData().get("flightBookingId"))
                .build();
        }

        // Similar methods for other compensations...

        @Override
        public void close() {}
    }
}
```

### Service: Flight Service (Python)

```python
from confluent_kafka import Consumer, Producer
import json
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class FlightService:
    """
    Flight booking microservice
    Handles book and cancel commands
    """

    def __init__(self):
        self.consumer = Consumer({
            'bootstrap.servers': 'localhost:9092',
            'group.id': 'flight-service',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False
        })

        self.producer = Producer({
            'bootstrap.servers': 'localhost:9092',
            'enable.idempotence': True,
            'acks': 'all'
        })

        self.consumer.subscribe(['commands.flight.book', 'commands.flight.cancel'])

        # In-memory booking storage (use DB in production)
        self.bookings = {}

    def run(self):
        try:
            while True:
                msg = self.consumer.poll(timeout=1.0)

                if msg is None:
                    continue

                if msg.error():
                    logger.error(f"Consumer error: {msg.error()}")
                    continue

                topic = msg.topic()
                command = json.loads(msg.value().decode('utf-8'))

                if topic == 'commands.flight.book':
                    self.handle_book_command(command)
                elif topic == 'commands.flight.cancel':
                    self.handle_cancel_command(command)

                # Commit offset after processing
                self.consumer.commit(asynchronous=False)

        except KeyboardInterrupt:
            pass
        finally:
            self.consumer.close()

    def handle_book_command(self, command):
        """
        Handle flight booking command
        """
        saga_id = command['sagaId']
        logger.info(f"Booking flight for saga: {saga_id}")

        try:
            # Simulate flight booking
            booking_id = self.book_flight(command)

            # Store booking
            self.bookings[booking_id] = {
                'sagaId': saga_id,
                'status': 'BOOKED',
                'details': command
            }

            # Publish success event
            event = {
                'sagaId': saga_id,
                'bookingId': booking_id,
                'success': True,
                'timestamp': int(time.time() * 1000)
            }

            self.producer.produce(
                'events.flight.booked',
                key=saga_id,
                value=json.dumps(event)
            )
            self.producer.flush()

            logger.info(f"Flight booked: {booking_id}")

        except Exception as e:
            logger.error(f"Flight booking failed: {e}")

            # Publish failure event
            event = {
                'sagaId': saga_id,
                'success': False,
                'error': str(e),
                'timestamp': int(time.time() * 1000)
            }

            self.producer.produce(
                'events.flight.failed',
                key=saga_id,
                value=json.dumps(event)
            )
            self.producer.flush()

    def handle_cancel_command(self, command):
        """
        Handle flight cancellation (compensation)
        """
        saga_id = command['sagaId']
        booking_id = command['bookingId']

        logger.info(f"Cancelling flight booking: {booking_id}")

        try:
            # Cancel the booking
            if booking_id in self.bookings:
                self.bookings[booking_id]['status'] = 'CANCELLED'

                # Publish cancellation event
                event = {
                    'sagaId': saga_id,
                    'bookingId': booking_id,
                    'success': True,
                    'timestamp': int(time.time() * 1000)
                }

                self.producer.produce(
                    'events.flight.cancelled',
                    key=saga_id,
                    value=json.dumps(event)
                )
                self.producer.flush()

                logger.info(f"Flight booking cancelled: {booking_id}")

        except Exception as e:
            logger.error(f"Cancellation failed: {e}")

    def book_flight(self, command):
        """
        Simulate flight booking (call external API in production)
        """
        import uuid
        import random

        # Simulate occasional failures
        if random.random() < 0.05:  # 5% failure rate
            raise Exception("Flight booking unavailable")

        return str(uuid.uuid4())

if __name__ == '__main__':
    service = FlightService()
    service.run()
```

---

## Choreography-Based Saga (Alternative)

### Event-Driven Approach

```
No central orchestrator - services react to events

Flight Service:
  Listen: saga.start
  Produce: flight.booked OR flight.failed

Hotel Service:
  Listen: flight.booked
  Produce: hotel.reserved OR hotel.failed
  If hotel.failed → Produce: flight.cancel

Car Service:
  Listen: hotel.reserved
  Produce: car.booked OR car.failed
  If car.failed → Produce: hotel.cancel, flight.cancel

Payment Service:
  Listen: car.booked
  Produce: payment.completed OR payment.failed
  If payment.failed → Produce: car.cancel, hotel.cancel, flight.cancel
```

---

## Saga Monitoring

### Saga State Dashboard

```python
from kafka import KafkaConsumer
from flask import Flask, jsonify
import json

app = Flask(__name__)

# In-memory saga state (use Redis in production)
saga_states = {}

def consume_saga_states():
    """
    Background thread to consume saga state updates
    """
    consumer = KafkaConsumer(
        'saga.states',
        bootstrap_servers=['localhost:9092'],
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )

    for message in consumer:
        saga_id = message.key.decode('utf-8')
        state = message.value
        saga_states[saga_id] = state

@app.route('/saga/<saga_id>')
def get_saga_state(saga_id):
    """
    Get current state of a saga
    """
    if saga_id in saga_states:
        return jsonify(saga_states[saga_id])
    else:
        return jsonify({'error': 'Saga not found'}), 404

@app.route('/sagas/in-progress')
def get_in_progress_sagas():
    """
    Get all in-progress sagas
    """
    in_progress = {
        saga_id: state
        for saga_id, state in saga_states.items()
        if state['status'] == 'IN_PROGRESS'
    }
    return jsonify(in_progress)

@app.route('/sagas/failed')
def get_failed_sagas():
    """
    Get all failed sagas
    """
    failed = {
        saga_id: state
        for saga_id, state in saga_states.items()
        if state['status'] == 'FAILED'
    }
    return jsonify(failed)
```

---

## Testing Saga Failures

```python
import pytest
from saga_orchestrator import TravelBookingSaga

def test_successful_saga():
    """Test complete saga success"""
    saga = TravelBookingSaga()
    result = saga.execute({
        'flightDetails': {...},
        'hotelDetails': {...},
        'carDetails': {...}
    })
    assert result.status == 'COMPLETED'
    assert len(result.completedSteps) == 4

def test_hotel_failure_triggers_compensation():
    """Test compensation when hotel reservation fails"""
    saga = TravelBookingSaga()

    # Mock hotel service to fail
    with mock.patch('hotel_service.reserve', side_effect=Exception('No availability')):
        result = saga.execute({...})

    assert result.status == 'FAILED'
    assert 'FLIGHT_BOOKED' in result.completedSteps
    assert 'FLIGHT_CANCELLED' in result.compensationSteps

def test_timeout_handling():
    """Test saga timeout"""
    saga = TravelBookingSaga(timeout_seconds=5)

    # Mock slow service
    with mock.patch('car_service.book', side_effect=lambda x: time.sleep(10)):
        result = saga.execute({...})

    assert result.status == 'TIMEOUT'
    assert result.compensationTriggered == True
```

---

## Best Practices

### 1. Idempotency
```java
// Ensure compensation operations are idempotent
public void cancelFlight(String bookingId) {
    FlightBooking booking = repository.findById(bookingId);

    // Check if already cancelled
    if (booking.getStatus() == BookingStatus.CANCELLED) {
        logger.info("Flight already cancelled: {}", bookingId);
        return; // Idempotent - no-op
    }

    // Proceed with cancellation
    booking.setStatus(BookingStatus.CANCELLED);
    repository.save(booking);
}
```

### 2. Saga Timeout
```java
// Implement timeout mechanism
SagaState state = stateStore.get(sagaId);

if (System.currentTimeMillis() - state.getStartTime() > TIMEOUT_MS) {
    // Trigger compensation
    triggerCompensation(state);
}
```

### 3. Compensation Order
```
Compensate in REVERSE order of execution:
✅ Refund payment
✅ Cancel car
✅ Cancel hotel
✅ Cancel flight
```

---

## Key Takeaways

1. **Saga pattern** enables distributed transactions
2. **Orchestration** provides centralized control
3. **Choreography** is more decoupled but complex
4. **Compensation** is critical for rollback
5. **Idempotency** prevents duplicate compensation
6. **Monitoring** essential for debugging sagas

---

**Next**: [CQRS with Event Sourcing →](./22-cqrs-event-sourcing.md)
