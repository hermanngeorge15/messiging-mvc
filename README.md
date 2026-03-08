# Messaging Broker Benchmark -- Spring Boot MVC (Blocking)

A hands-on **learning project** that benchmarks **four production-grade message brokers** --
Apache Kafka, RabbitMQ, ActiveMQ Artemis, and Apache Pulsar -- using **Spring Boot 4.0.2**
with the traditional **Spring MVC (servlet/blocking)** stack and **Kotlin**.

The goal is not to crown a winner. Every broker was designed for a different sweet spot.
The goal is to understand **how each broker works, what trade-offs it makes, and how Spring
integrates with it**, by running the same workload against all four and comparing results.

---

## Table of Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Quick Start](#quick-start)
- [Message Brokers -- Deep Comparison](#message-brokers----deep-comparison)
  - [Apache Kafka](#apache-kafka)
  - [RabbitMQ](#rabbitmq)
  - [ActiveMQ Artemis](#activemq-artemis)
  - [Apache Pulsar](#apache-pulsar)
  - [Side-by-Side Comparison Table](#side-by-side-comparison-table)
- [Benchmark Scenarios](#benchmark-scenarios)
  - [1. throughput](#1-throughput----raw-message-passing-speed)
  - [2. pipeline](#2-pipeline----full-real-world-pipeline)
  - [3. ordering](#3-ordering----per-customer-message-ordering)
  - [4. fanout](#4-fanout----one-message-to-many-consumers)
  - [5. streams](#5-streams----kafka-streams-vs-manual-sql-aggregation)
- [API Reference](#api-reference)
- [MVC-Specific Patterns](#mvc-specific-patterns)
- [Key Files Reference](#key-files-reference)
- [Docker Services](#docker-services)
- [Tech Stack](#tech-stack)

---

## Project Overview

This is a **multi-module Gradle project** with three modules:

```
messiging-mvc/
├── common/          Shared models, constants, and utilities
├── producer/        Spring Boot app (port 8080) -- sends messages & orchestrates benchmarks
├── consumer/        Spring Boot app (port 8081) -- receives messages, writes to DB, tracks metrics
├── docker-compose.yml   All infrastructure: 4 brokers + PostgreSQL + Redis + Prometheus + Grafana
├── init.sql             Database schema (tables for orders, benchmark results, outbox, etc.)
├── prometheus.yml       Prometheus scrape config for both Spring apps + RabbitMQ + Pulsar
└── build.gradle.kts     Root build: Kotlin 2.2.21, Java 24, Spring Boot 4.0.2
```

### Module Details

| Module | Purpose | Key Dependencies |
|--------|---------|-----------------|
| **common** | Data classes (`OrderEvent`, `BenchmarkResult`, `BenchmarkStatus`, `BrokerType`), messaging constants (topic/queue names), and utilities (`MessageGenerator`, `LatencyCalculator`) | `kotlin-reflect`, `jackson-module-kotlin` |
| **producer** | REST API to trigger benchmarks, producer services for all 4 brokers, orchestrator that polls consumer for completion | `spring-boot-starter-webmvc`, `spring-boot-starter-kafka`, `spring-boot-starter-amqp`, `spring-boot-starter-artemis`, `spring-boot-starter-pulsar`, `spring-boot-starter-actuator` |
| **consumer** | Message listeners for all 4 brokers (all scenarios), JPA repositories, Redis idempotency guard, Kafka Streams topology, benchmark tracking | All producer deps + `spring-boot-starter-data-jpa`, `spring-boot-starter-data-redis`, `kafka-streams`, `spring-boot-starter-flyway`, `postgresql` |

---

## Architecture

```
                          +-----------+
                          |  curl /   |
                          |  client   |
                          +-----+-----+
                                |
                         POST /api/benchmark/{scenario}/{broker}
                                |
                    +-----------v-----------+
                    |                       |
                    |   PRODUCER (:8080)    |
                    |                       |
                    |  BenchmarkController  |
                    |         |             |
                    |  BenchmarkOrchestrator|
                    |   |    |    |    |    |
                    |  Kafka Rabbit Art. Pul|
                    |  Prod  Prod  Prod Prod|
                    +----|----|----|----|----|
                         |    |    |    |
               +---------v----v----v----v---------+
               |     MESSAGE BROKERS              |
               |  +-------+ +--------+ +-------+ |
               |  | Kafka | |RabbitMQ| |Artemis| |
               |  +-------+ +--------+ +-------+ |
               |  +-------+                       |
               |  |Pulsar |                       |
               |  +-------+                       |
               +---------+----+----+----+---------+
                         |    |    |    |
                    +----v----v----v----v----+
                    |                       |
                    |   CONSUMER (:8081)    |
                    |                       |
                    |  Kafka/Rabbit/Artemis/|
                    |  Pulsar Listeners     |
                    |         |             |
                    |  +------v-------+     |
                    |  |BenchmarkTrack|     |
                    |  |  (latency,   |     |
                    |  |   counts)    |     |
                    |  +--------------+     |
                    |         |             |
                    |  +------v-------+     |     +----------+
                    |  |Idempotency   |-----|---->|  Redis   |
                    |  |Guard (SETNX) |     |     +----------+
                    |  +--------------+     |
                    |         |             |
                    |  +------v-------+     |     +------------+
                    |  |JPA Repository|-----|---->| PostgreSQL |
                    |  |(OrderEntity) |     |     +------------+
                    |  +--------------+     |
                    |                       |
                    +----+------------------+
                         |
                    GET /api/benchmark/status/{runId}
                         |
                    +----v------------------+
                    |   PRODUCER (:8080)    |
                    |   (polls until done)  |
                    +-----------------------+
```

### The Benchmark Flow (step by step)

1. **You** send `POST /api/benchmark/throughput/KAFKA?messageCount=1000&concurrency=10` to the producer.
2. The `BenchmarkOrchestratorService` generates N `OrderEvent` messages using `MessageGenerator`.
3. It creates a thread pool (`Executors.newFixedThreadPool(concurrency)`), chunks the messages, and sends them concurrently via the appropriate producer service (e.g., `KafkaProducerService`).
4. Each producer service serializes the event to JSON and sends it synchronously:
   - **Kafka**: `kafkaTemplate.send(topic, event.customerId, json).get()` -- the `.get()` blocks until the broker acknowledges.
   - **RabbitMQ**: `rabbitTemplate.send(exchange, routingKey, message)` -- synchronous by default in MVC.
   - **Artemis**: `jmsTemplate.send(queue) { session -> session.createTextMessage(json) }` -- blocking JMS send.
   - **Pulsar**: `pulsarTemplate.send(topic, json)` -- synchronous send.
5. On the consumer side, the appropriate `@KafkaListener` / `@RabbitListener` / `@JmsListener` / `@PulsarListener` receives each message and:
   - Deserializes the JSON into an `OrderEvent`
   - Records the latency (`System.currentTimeMillis() - event.producedAt`) in `BenchmarkTracker`
   - Acknowledges the message (manual ack for all brokers)
   - For the **pipeline** scenario: also runs an idempotency check via Redis and writes to PostgreSQL
6. Meanwhile, the producer **polls** `GET /api/benchmark/status/{runId}` on the consumer every 500ms.
7. When `consumedCount >= messageCount`, the orchestrator computes the final `BenchmarkResult` (throughput, p50/p95/p99 latencies) and returns it to the caller.
8. The result is also persisted to PostgreSQL via `POST /api/benchmark/results` on the consumer.

---

## Quick Start

### Prerequisites

- **Docker** and **Docker Compose** (for infrastructure)
- **JDK 24+** (the project targets Java 24 toolchain)
- **Gradle** (wrapper included)

### 1. Start the infrastructure

```bash
docker compose up -d
```

This starts Kafka, RabbitMQ, Artemis, Pulsar, PostgreSQL, Redis, Prometheus, and Grafana.
Wait about 30-60 seconds for all health checks to pass:

```bash
docker compose ps   # all services should show "healthy"
```

### 2. Build the project

```bash
./gradlew build
```

### 3. Start both applications

In **two separate terminals**:

```bash
# Terminal 1 -- Consumer (must start first so listeners are ready)
./gradlew :consumer:bootRun

# Terminal 2 -- Producer
./gradlew :producer:bootRun
```

### 4. Run a benchmark

```bash
# Simple throughput test with Kafka, 1000 messages, 10 concurrent threads
curl -X POST "http://localhost:8080/api/benchmark/throughput/KAFKA?messageCount=1000&concurrency=10"

# Full pipeline test with RabbitMQ
curl -X POST "http://localhost:8080/api/benchmark/pipeline/RABBITMQ?messageCount=500&concurrency=5"

# Ordering test with Artemis
curl -X POST "http://localhost:8080/api/benchmark/ordering/ARTEMIS?messageCount=1000"

# Fanout test with Pulsar
curl -X POST "http://localhost:8080/api/benchmark/fanout/PULSAR?messageCount=1000"
```

### 5. View results

```bash
# All results
curl "http://localhost:8080/api/benchmark/results"

# Filter by scenario and broker
curl "http://localhost:8080/api/benchmark/results?scenario=throughput&broker=KAFKA"
```

### 6. Management UIs

| Service | URL | Credentials |
|---------|-----|-------------|
| Kafka UI | http://localhost:8090 | -- |
| RabbitMQ Management | http://localhost:15672 | guest / guest |
| Artemis Console | http://localhost:8161 | admin / admin |
| Grafana | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | -- |

---

## Message Brokers -- Deep Comparison

### Apache Kafka

#### What It Is

Apache Kafka is a **distributed commit log** (also called an event streaming platform). Unlike traditional message queues where messages are removed after consumption, Kafka **persists messages to disk** in an append-only log and retains them for a configurable period (default: 7 days in this project via `KAFKA_LOG_RETENTION_HOURS: 168`).

Key concepts:
- **Topic**: A named feed of messages (like a category). Example: `benchmark.throughput`.
- **Partition**: Each topic is split into one or more partitions. A partition is an ordered, immutable sequence of records. Partitions enable parallelism -- different consumers can read different partitions simultaneously.
- **Offset**: Each record in a partition has a sequential ID called an offset. Consumers track their position by committing offsets.
- **Consumer Group**: A group of consumers that cooperate to consume from a topic. Each partition is assigned to exactly one consumer in the group, ensuring each message is processed once.
- **Broker**: A Kafka server. In production, you run a cluster of brokers for fault tolerance.

#### How It Works Internally

```
Producer sends to Topic "orders" with key="customer-42"
        |
        v
  +-----------+     +-----------+     +-----------+
  |Partition 0|     |Partition 1|     |Partition 2|
  | offset 0  |     | offset 0  |     | offset 0  |
  | offset 1  |     | offset 1  |     | offset 1  |
  | offset 2  |     |    ...    |     |    ...    |
  |    ...    |     |           |     |           |
  +-----------+     +-----------+     +-----------+
        |                 |                 |
        v                 v                 v
  Consumer A        Consumer B        Consumer C
  (group: "g1")     (group: "g1")     (group: "g1")
```

1. **Partitioning**: When a producer sends a message with a key (e.g., `customerId`), Kafka hashes the key to determine which partition it goes to. All messages with the **same key go to the same partition**, guaranteeing order per key.
2. **Replication**: Each partition is replicated across multiple brokers. One broker is the **leader**, others are **followers** (ISR = In-Sync Replicas). With `acks=all`, the producer waits for all ISR replicas to acknowledge.
3. **Consumer Group Rebalancing**: When consumers join or leave a group, Kafka redistributes partitions among the remaining consumers. This is called a **rebalance**. During rebalance, consumption briefly pauses.
4. **Offset Management**: In this project, we disable auto-commit (`enable-auto-commit: false`) and use `MANUAL_IMMEDIATE` ack mode. The consumer explicitly calls `ack.acknowledge()` after processing each message.

#### Spring Integration

**Producer** (`KafkaProducerService.kt`):
```kotlin
@Service
class KafkaProducerService(
    private val kafkaTemplate: KafkaTemplate<String, String>,
    private val objectMapper: ObjectMapper
) {
    fun send(topic: String, event: OrderEvent) {
        val json = objectMapper.writeValueAsString(event)
        // .get() blocks until Kafka acknowledges the write
        kafkaTemplate.send(topic, event.customerId, json).get()
    }
}
```
- `KafkaTemplate` is Spring's abstraction over Kafka's native `KafkaProducer`.
- The key (`event.customerId`) determines the target partition, ensuring per-customer ordering.
- `.get()` makes the send synchronous (MVC style). In production, you might use the `CompletableFuture` for async sends.

**Consumer** (`KafkaThroughputListener.kt`):
```kotlin
@KafkaListener(
    topics = [MessagingConstants.KAFKA_THROUGHPUT_TOPIC],
    groupId = "mvc-throughput-group",
    containerFactory = "kafkaListenerContainerFactory"
)
fun listen(record: ConsumerRecord<String, String>, ack: Acknowledgment) {
    val event = objectMapper.readValue(record.value(), OrderEvent::class.java)
    tracker.recordLatency(event.benchmarkRunId, event.producedAt)
    ack.acknowledge()  // Manual acknowledgment
}
```
- `@KafkaListener` creates a message-driven POJO. Spring manages the underlying `KafkaConsumer` poll loop.
- `Acknowledgment.acknowledge()` commits the offset for this record, telling Kafka "I have processed this message."
- The `containerFactory` bean configures `AckMode.MANUAL_IMMEDIATE` and `concurrency=3` (3 threads polling from 3 partitions).

**Configuration** (`KafkaProducerConfig.kt`):
```kotlin
val props = mapOf(
    ProducerConfig.ACKS_CONFIG to "all",              // Wait for all replicas
    ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG to true,  // Exactly-once per partition
    ProducerConfig.RETRIES_CONFIG to 3,
    ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION to 5
)
```

#### When to Use Kafka

- **High-throughput event streaming**: Millions of events/sec across partitions
- **Event sourcing**: The commit log IS the source of truth; replay from any offset
- **Log aggregation**: Collect logs from many services into a central topic
- **Stream processing**: Kafka Streams or ksqlDB for real-time transformations
- **Decoupling microservices**: Events are retained; consumers can catch up after downtime
- **Audit trails**: Immutable log with configurable retention

#### When NOT to Use Kafka

- **Low-latency point-to-point messaging**: Kafka's batching and partition model add latency compared to RabbitMQ's push model
- **Simple task queues**: Overkill if you just need a work queue with round-robin dispatch
- **Complex routing**: Kafka has no built-in exchange/routing key mechanism like RabbitMQ
- **Small deployments**: Kafka's operational complexity (brokers, ZooKeeper/KRaft, topic management) may not be justified for simple use cases

---

### RabbitMQ

#### What It Is

RabbitMQ is a **traditional message broker** implementing the **AMQP 0-9-1** protocol (Advanced Message Queuing Protocol). Unlike Kafka's log-based model, RabbitMQ follows a **smart broker / dumb consumer** pattern: the broker decides which consumer gets which message, using a sophisticated routing system of **exchanges**, **queues**, and **bindings**.

Key concepts:
- **Exchange**: Receives messages from producers and routes them to queues based on rules. Producers never send directly to queues.
- **Queue**: A buffer that stores messages until a consumer acknowledges them. Once acknowledged, the message is deleted.
- **Binding**: A rule that links an exchange to a queue, optionally with a **routing key** pattern.
- **Virtual Host (vhost)**: Logical grouping for multi-tenancy within a single RabbitMQ instance.

#### How It Works Internally

```
Producer --> Exchange --> Binding Rules --> Queue(s) --> Consumer(s)
```

**Exchange types** (all four are used in this project):

| Exchange Type | Routing Logic | This Project Uses It For |
|---------------|---------------|-------------------------|
| **Direct** | Routes to queues whose binding key exactly matches the message's routing key | `throughput`, `pipeline`, `ordering` scenarios |
| **Fanout** | Routes to ALL bound queues, ignoring the routing key | `fanout` scenario (3 queues) |
| **Topic** | Routes based on wildcard pattern matching (`*` = one word, `#` = zero or more words) | `routing` exchange (`order.#`, `order.payment.*`, `*.*.failed`) |
| **Headers** | Routes based on message header attributes (not used in this project) | -- |

**Message lifecycle**:
1. Producer publishes a message to an exchange with a routing key.
2. The exchange evaluates its bindings and copies the message to matching queues.
3. RabbitMQ pushes the message to a consumer (round-robin if multiple consumers on one queue).
4. The consumer processes the message and sends an **ack** (acknowledgment).
5. RabbitMQ **removes** the message from the queue.

If the consumer **nacks** (negative acknowledgment) or disconnects without acking, RabbitMQ can requeue or dead-letter the message.

#### Spring Integration

**Producer** (`RabbitProducerService.kt`):
```kotlin
@Service
class RabbitProducerService(
    private val rabbitTemplate: RabbitTemplate,
    private val objectMapper: ObjectMapper
) {
    fun send(exchange: String, routingKey: String, event: OrderEvent) {
        val json = objectMapper.writeValueAsString(event)
        val properties = MessageProperties().apply {
            contentType = "application/json"
        }
        val message = Message(json.toByteArray(Charsets.UTF_8), properties)
        rabbitTemplate.send(exchange, routingKey, message)
    }
}
```
- `RabbitTemplate` is Spring's abstraction over AMQP channel operations.
- You specify the **exchange** and **routing key** -- the broker figures out the rest.

**Consumer** (`RabbitThroughputListener.kt`):
```kotlin
@RabbitListener(queues = [MessagingConstants.RABBIT_THROUGHPUT_QUEUE])
fun listen(message: Message, channel: Channel) {
    val event = objectMapper.readValue(message.body, OrderEvent::class.java)
    tracker.recordLatency(event.benchmarkRunId, event.producedAt)
    channel.basicAck(message.messageProperties.deliveryTag, false)
}
```
- `@RabbitListener` manages the consumer lifecycle. Spring opens a channel, declares consumers, and dispatches messages.
- `channel.basicAck(deliveryTag, false)` acknowledges a single message. The `false` means "don't batch-ack."
- `channel.basicNack(deliveryTag, false, false)` negatively acknowledges (the second `false` means "don't requeue" -- send to DLQ or discard).

**Queue/Exchange Declaration** (`RabbitQueueConfig.kt` / `RabbitFanoutConfig.kt`):
```kotlin
// Direct exchange for point-to-point scenarios
@Bean fun throughputExchange() = DirectExchange("benchmark.throughput")
@Bean fun throughputQueue() = Queue("benchmark.throughput.queue", true)  // durable
@Bean fun throughputBinding(queue: Queue, exchange: DirectExchange) =
    BindingBuilder.bind(queue).to(exchange).with("throughput")

// Fanout exchange for broadcast scenarios
@Bean fun fanoutExchange() = FanoutExchange("benchmark.fanout")
@Bean fun fanoutQueueA() = Queue("benchmark.fanout.a", true)
@Bean fun fanoutBindingA(queue: Queue, exchange: FanoutExchange) =
    BindingBuilder.bind(queue).to(exchange)  // no routing key needed
```

**Key configuration** (`application.yaml`):
```yaml
spring:
  rabbitmq:
    listener:
      simple:
        acknowledge-mode: manual   # We ack/nack explicitly
        prefetch: 50               # Consumer receives up to 50 unacked messages at a time
```
- **Prefetch** controls how many messages RabbitMQ sends to a consumer before waiting for acks. Higher prefetch = better throughput but more memory usage and potential message loss risk.

#### When to Use RabbitMQ

- **Task distribution**: Round-robin work queue pattern where you need fair dispatch to workers
- **Request-reply (RPC)**: Built-in support for reply queues and correlation IDs
- **Complex routing**: Topic exchanges with wildcards, headers-based routing, plugin ecosystem
- **Dead letter queues**: First-class support for DLQ/DLX for failed message handling
- **Lightweight deployments**: Single-node RabbitMQ is easy to run and operate
- **Plugin ecosystem**: Delayed messages, Shovel (cross-datacenter), Federation, MQTT/STOMP adapters

#### When NOT to Use RabbitMQ

- **Massive throughput at scale**: Kafka handles orders of magnitude more events per second with its partition model
- **Event replay**: Once a message is acked, it is gone. RabbitMQ is not a log -- you cannot replay from an offset
- **Long-term message retention**: RabbitMQ is designed to have empty queues; large backlogs degrade performance
- **Distributed streaming**: No native partition concept for parallel processing at Kafka scale

---

### ActiveMQ Artemis

#### What It Is

Apache ActiveMQ Artemis is a **high-performance JMS (Java Message Service) broker** and the successor to ActiveMQ "Classic." It was originally developed as HornetQ by JBoss/Red Hat, then donated to the Apache Foundation and merged with the ActiveMQ project. It supports multiple protocols: **AMQP 1.0**, **OpenWire**, **STOMP**, **MQTT**, and the **Artemis Core** protocol.

Key concepts:
- **Queue**: A point-to-point destination. Each message is delivered to exactly one consumer.
- **Topic**: A publish-subscribe destination. Each message is delivered to all subscribers. In Artemis, topics are implemented as **multicast addresses** internally.
- **Address**: Artemis unifies queues and topics under the concept of an **address** with **routing types** (ANYCAST = queue, MULTICAST = topic).
- **JMS**: The Java EE standard API for messaging. `JmsTemplate` and `@JmsListener` are Spring's JMS abstractions.
- **JMSXGroupID**: A JMS header that ensures all messages with the same group ID are delivered to the same consumer, providing per-group ordering.

#### How It Works Internally

```
Address: "benchmark.ordering" (ANYCAST)
    |
    +---> Queue: "benchmark.ordering"
              |
              +--> Consumer 1 (gets messages for group "customer-1", "customer-4", ...)
              +--> Consumer 2 (gets messages for group "customer-2", "customer-5", ...)
              +--> Consumer 3 (gets messages for group "customer-3", "customer-6", ...)
```

- **Journal-based persistence**: Artemis uses an append-only journal for persistence, written in either NIO (Java NIO) or AIO (Linux Asynchronous I/O) mode. This provides very fast writes.
- **Paging**: When queues grow beyond a threshold, Artemis pages messages to disk, preventing OutOfMemoryError.
- **Message grouping via JMSXGroupID**: When you set `JMSXGroupID` on a message, Artemis guarantees that all messages with the same group ID are delivered to the same consumer, in order. This is Artemis's answer to Kafka's partition-based ordering.

#### Spring Integration

**Producer** (`ArtemisProducerService.kt`):
```kotlin
@Service
class ArtemisProducerService(
    private val jmsTemplate: JmsTemplate,
    private val objectMapper: ObjectMapper
) {
    fun send(queue: String, event: OrderEvent) {
        val json = objectMapper.writeValueAsString(event)
        jmsTemplate.send(queue) { session ->
            session.createTextMessage(json).apply {
                // JMSXGroupID ensures per-customer ordering
                setStringProperty("JMSXGroupID", event.customerId)
            }
        }
    }
}
```
- `JmsTemplate` is Spring's abstraction over JMS `Session` and `MessageProducer`.
- `JMSXGroupID` is set to `customerId`, ensuring all messages for the same customer are delivered to the same consumer thread, maintaining order.

**Consumer** (`ArtemisThroughputListener.kt`):
```kotlin
@JmsListener(
    destination = MessagingConstants.ARTEMIS_THROUGHPUT_QUEUE,
    containerFactory = "jmsListenerContainerFactory"
)
fun listen(message: TextMessage) {
    val event = objectMapper.readValue(message.text, OrderEvent::class.java)
    tracker.recordLatency(event.benchmarkRunId, event.producedAt)
    message.acknowledge()  // CLIENT_ACKNOWLEDGE mode
}
```
- `@JmsListener` creates a message-driven consumer. Spring manages the JMS connection and session.
- `message.acknowledge()` is JMS `CLIENT_ACKNOWLEDGE` mode: the client explicitly acks messages.

**JMS Configuration** (`JmsConfig.kt`):
```kotlin
@Bean
fun jmsListenerContainerFactory(connectionFactory: ConnectionFactory): DefaultJmsListenerContainerFactory {
    val factory = DefaultJmsListenerContainerFactory()
    factory.setConnectionFactory(connectionFactory)
    factory.setSessionAcknowledgeMode(Session.CLIENT_ACKNOWLEDGE)
    factory.setConcurrency("3-10")  // Min 3, max 10 consumer threads
    return factory
}
```

**Fanout via JMS Topics** (`ArtemisFanoutListenerA.kt`):
```kotlin
@JmsListener(
    destination = MessagingConstants.ARTEMIS_FANOUT_TOPIC,
    containerFactory = "jmsListenerContainerFactory",
    subscription = "fanout-a"  // Durable subscription name
)
fun listen(message: TextMessage) { ... }
```
- Artemis uses JMS `Topic` (multicast address) for fan-out. Each listener declares a named `subscription`, so each receives its own copy of every message.

#### When to Use ActiveMQ Artemis

- **JMS compliance required**: Enterprise Java environments that mandate the JMS API
- **Multi-protocol support**: Need AMQP 1.0, MQTT, STOMP, and OpenWire on the same broker
- **Message grouping**: `JMSXGroupID` provides elegant per-group ordering without partitions
- **Simple queue patterns**: When you need reliable queues without Kafka's operational complexity
- **Embedded broker**: Artemis can run embedded within your Java application for testing or lightweight deployments
- **Migration from ActiveMQ Classic**: Artemis is the recommended upgrade path

#### When NOT to Use ActiveMQ Artemis

- **Massive distributed systems**: No native partition/consumer group model like Kafka
- **Event replay**: Like RabbitMQ, messages are removed after acknowledgment
- **Cloud-native deployments**: Fewer managed cloud offerings compared to Kafka and RabbitMQ
- **Large-scale stream processing**: No built-in stream processing framework

---

### Apache Pulsar

#### What It Is

Apache Pulsar is a **multi-tenant, cloud-native** messaging and streaming platform originally developed at Yahoo. Its defining architectural innovation is the **separation of compute and storage**: brokers handle message routing (compute), while Apache BookKeeper handles persistent storage. This allows brokers and storage to scale independently.

Key concepts:
- **Tenant / Namespace / Topic**: Pulsar uses a hierarchical naming scheme: `persistent://tenant/namespace/topic-name`. This enables multi-tenancy at the broker level.
- **Subscription**: How consumers attach to topics. Unlike Kafka's consumer groups, Pulsar supports multiple subscription types:
  - **Exclusive**: Only one consumer per subscription (like a single-partition Kafka consumer)
  - **Shared**: Messages are round-robin distributed across consumers (like a work queue)
  - **Failover**: Active-standby; one consumer is active, others are backup
  - **Key_Shared**: Messages with the same key go to the same consumer (similar to Kafka's partition key)
- **BookKeeper**: Apache BookKeeper is a distributed log storage system. Pulsar writes messages to BookKeeper **ledgers**, which are replicated across **bookies** (storage nodes).
- **Cursor**: Pulsar tracks each subscription's position using a cursor, similar to Kafka offsets.

#### How It Works Internally

```
Producer --> Pulsar Broker (stateless) --> BookKeeper (persistent storage)
                    |
                    v
            Topic: persistent://public/default/benchmark-throughput
                    |
    +---------------+---------------+
    |               |               |
Subscription    Subscription    Subscription
"mvc-thr-sub"   "mvc-fan-a"    "mvc-fan-b"
(exclusive)     (shared)        (shared)
    |               |               |
Consumer A     Consumer B      Consumer C
```

**Segment-based storage**: Unlike Kafka where partitions are tied to specific brokers, Pulsar stores data in BookKeeper segments. When a segment fills up, a new one is created -- potentially on a different bookie. This means:
- **No partition rebalancing needed** when adding brokers
- **Storage and compute scale independently**
- **Tiered storage**: Old segments can be offloaded to S3/GCS/Azure Blob
- **Instant topic creation**: No need to pre-plan partition counts

#### Spring Integration

**Producer** (`PulsarProducerService.kt`):
```kotlin
@Service
class PulsarProducerService(
    private val pulsarTemplate: PulsarTemplate<String>,
    private val objectMapper: ObjectMapper
) {
    fun send(topic: String, event: OrderEvent) {
        val json = objectMapper.writeValueAsString(event)
        pulsarTemplate.send(topic, json)
    }
}
```
- `PulsarTemplate` is Spring for Apache Pulsar's template abstraction.
- Topic names use the full namespace path: `persistent://public/default/benchmark-throughput`.

**Consumer** (`PulsarThroughputListener.kt`):
```kotlin
@PulsarListener(
    topics = [MessagingConstants.PULSAR_THROUGHPUT_TOPIC],
    subscriptionName = "mvc-throughput-sub"
)
fun listen(@Payload json: String) {
    val event = objectMapper.readValue(json, OrderEvent::class.java)
    tracker.recordLatency(event.benchmarkRunId, event.producedAt)
}
```
- `@PulsarListener` creates a message-driven consumer with Spring managing the Pulsar consumer lifecycle.
- `subscriptionName` defines the subscription. Multiple listeners with the same subscription name share the messages (shared mode).
- Each `@PulsarListener` with a **different** subscription name gets its own copy of every message (used for fan-out).

**Configuration** (`application.yaml`):
```yaml
spring:
  pulsar:
    client:
      service-url: pulsar://localhost:6650
```

#### When to Use Pulsar

- **Multi-tenancy**: Built-in tenant/namespace isolation at the broker level
- **Geo-replication**: Native cross-datacenter replication with configurable replication policies
- **Separate scaling**: Scale brokers (compute) and bookies (storage) independently
- **Tiered storage**: Automatically offload old data to object storage (S3, GCS) to reduce costs
- **Unified messaging and streaming**: Use the same system for both queuing and streaming patterns
- **Large-scale deployments**: Designed from the ground up for cloud-native, multi-region architectures
- **Schema Registry**: Built-in schema evolution and enforcement

#### When NOT to Use Pulsar

- **Simple setups**: The architecture (brokers + BookKeeper + ZooKeeper) is more complex to operate than a single RabbitMQ instance or even a small Kafka cluster
- **Smaller teams**: Operational expertise for Pulsar is less widespread than Kafka or RabbitMQ
- **Ecosystem maturity**: Fewer client libraries, connectors, and third-party integrations compared to Kafka
- **Community size**: Smaller community means fewer Stack Overflow answers, blog posts, and open-source tooling

---

### Side-by-Side Comparison Table

| Feature | Apache Kafka | RabbitMQ | ActiveMQ Artemis | Apache Pulsar |
|---------|-------------|----------|-----------------|---------------|
| **Protocol** | Kafka Protocol (binary) | AMQP 0-9-1 | AMQP 1.0, OpenWire, STOMP, MQTT, Core | Pulsar Protocol (binary), WebSocket |
| **Model** | Distributed commit log | Message broker (smart broker) | JMS message broker | Segment-based log + broker |
| **Ordering** | Per-partition (use message key) | Per-queue (single consumer) | Per-queue + JMSXGroupID | Per-subscription or Key_Shared |
| **Persistence** | Disk (append-only log, replicated) | Disk + RAM (configurable) | Journal-based (NIO/AIO) | BookKeeper (distributed ledger) |
| **Throughput** | Very High (millions/sec) | High (tens of thousands/sec) | High (tens of thousands/sec) | Very High (millions/sec) |
| **Latency** | Low-Medium (batching) | Very Low (push-based) | Low (direct push) | Low-Medium (BookKeeper roundtrip) |
| **Message Replay** | Yes (seek to any offset) | No (deleted after ack) | No (deleted after ack) | Yes (cursor-based, seek) |
| **Routing** | Topics only (no exchanges) | Exchanges: direct, fanout, topic, headers | Addresses: anycast, multicast | Topics + subscription types |
| **Consumer Scaling** | Partitions (1 consumer per partition per group) | Competing consumers on same queue | Competing consumers on same queue | Shared subscriptions (dynamic) |
| **Storage Scaling** | Tied to brokers (partition = broker disk) | Broker-local | Broker-local (journal) | Independent (BookKeeper bookies) |
| **Stream Processing** | Kafka Streams, ksqlDB (native) | No built-in | No built-in | Pulsar Functions (lightweight) |
| **Dead Letter Queue** | Manual (retry topic pattern) | Built-in DLX/DLQ | Built-in DLQ | Built-in DLQ + retry topic |
| **Multi-Tenancy** | Topic-level ACLs | Virtual hosts | Security domains | Native (tenant/namespace) |
| **Geo-Replication** | MirrorMaker 2 (operational setup) | Shovel / Federation plugins | Network bridges | Native geo-replication |
| **Ecosystem Maturity** | Extensive (Confluent, 10+ years) | Extensive (VMware/Broadcom, 17+ years) | Moderate (Apache, JBoss heritage) | Growing (StreamNative, ~7 years) |
| **Cloud Managed** | Confluent Cloud, AWS MSK, Aiven | CloudAMQP, AWS AmazonMQ, Aiven | AWS AmazonMQ | StreamNative Cloud |
| **Community Size** | Very Large | Very Large | Medium | Medium-Growing |
| **Spring Boot Starter** | `spring-boot-starter-kafka` | `spring-boot-starter-amqp` | `spring-boot-starter-artemis` | `spring-boot-starter-pulsar` |
| **Spring Template** | `KafkaTemplate` | `RabbitTemplate` | `JmsTemplate` | `PulsarTemplate` |
| **Spring Listener** | `@KafkaListener` | `@RabbitListener` | `@JmsListener` | `@PulsarListener` |
| **Ack Mechanism (this project)** | `Acknowledgment.acknowledge()` | `Channel.basicAck()` | `TextMessage.acknowledge()` | Automatic (managed by Spring) |

---

## Benchmark Scenarios

### 1. `throughput` -- Raw Message Passing Speed

**What it tests**: Pure broker throughput with no database writes, no idempotency checks, no side effects. Each message is received, deserialized, latency is recorded, and then acknowledged. This isolates the broker's raw message-passing performance.

**Flow**:
```
Producer --> Broker --> Consumer (deserialize + ack, nothing else)
```

**Message generation**: `MessageGenerator.generateBatch(count, runId)` creates N `OrderEvent` objects with random customer IDs, amounts, and event types.

**What to look for**:
- **Messages per second (throughput)**: How many messages can the broker deliver end-to-end per second?
- **Latency percentiles (p50, p95, p99)**: What is the distribution of `consumer_receive_time - producer_send_time`?
- **Error count**: Did any messages fail?

**Example**:
```bash
curl -X POST "http://localhost:8080/api/benchmark/throughput/KAFKA?messageCount=10000&concurrency=10"
```

---

### 2. `pipeline` -- Full Real-World Pipeline

**What it tests**: A realistic workload that mirrors production usage: receive a message, check for duplicates, write to a database, then acknowledge. This tests how the broker performs when the consumer has real I/O-bound work to do.

**Flow**:
```
Producer --> Broker --> Consumer:
                         1. Deserialize JSON to OrderEvent
                         2. IdempotencyGuard.check(eventId) -- Redis SETNX with 1h TTL
                         3. If not duplicate: OrderRepository.save(entity) -- PostgreSQL INSERT
                         4. Acknowledge message
                         5. Record latency
```

**Idempotency implementation** (`IdempotencyGuard.kt`):
```kotlin
fun check(eventId: String): Boolean {
    // Redis SETNX: returns true if the key was set (first time), false if it already exists
    return redisTemplate.opsForValue()
        .setIfAbsent("idem:$eventId", "1", Duration.ofHours(1)) ?: false
}
```
This uses Redis `SET key value NX EX 3600` -- an atomic "set if not exists" with a 1-hour TTL. If two consumers receive the same message (e.g., after a rebalance), only the first one processes it.

**What to look for**:
- **Throughput drop**: How much slower is the pipeline vs. raw throughput? This shows the I/O bottleneck.
- **Database write latency**: PostgreSQL INSERT performance under concurrent load.
- **Idempotency effectiveness**: Are duplicates correctly rejected?

**Example**:
```bash
curl -X POST "http://localhost:8080/api/benchmark/pipeline/RABBITMQ?messageCount=5000&concurrency=5"
```

---

### 3. `ordering` -- Per-Customer Message Ordering

**What it tests**: Whether each broker preserves the order of messages for a given customer. The producer generates messages for **20 customers** with sequential `sequenceNumber` values per customer. The consumer records the order in which it receives them and checks if the sequences are monotonically increasing.

**Flow**:
```
Producer generates:
  customer-1: seq=1, seq=2, seq=3, ..., seq=50
  customer-2: seq=1, seq=2, seq=3, ..., seq=50
  ...
  customer-20: seq=1, seq=2, seq=3, ..., seq=50

Consumer records sequences and verifies ordering per customer.
```

**How each broker handles ordering**:

| Broker | Ordering Mechanism | How It Works |
|--------|--------------------|-------------|
| **Kafka** | Partition key = `customerId` | All messages for the same customer go to the same partition. Partitions are ordered. With 3 partitions and 20 customers, each partition handles ~7 customers. |
| **RabbitMQ** | Single queue + single consumer | With `prefetch=50` and a single consumer, messages are delivered in FIFO order. With multiple consumers, ordering is NOT guaranteed across consumers. |
| **Artemis** | `JMSXGroupID` = `customerId` | Artemis routes all messages with the same group ID to the same consumer thread. Different groups can go to different threads. |
| **Pulsar** | Subscription + ordering key | With exclusive subscription, ordering is per-topic. With Key_Shared subscription, ordering is per-key. |

**Ordering tracker** (`OrderingTracker.kt`):
```kotlin
fun getOrderingAccuracy(runId: String): Double {
    // For each customer, check if their sequences are in ascending order
    customerMap.forEach { (_, sequenceList) ->
        val isOrdered = sequenceList.zipWithNext().all { (a, b) -> a <= b }
        if (isOrdered) orderedCustomers++
    }
    return orderedCustomers.toDouble() / totalCustomers.toDouble()
}
```
- Returns `1.0` (100%) if all customers' messages arrived in order, `0.0` if none did.

**Example**:
```bash
curl -X POST "http://localhost:8080/api/benchmark/ordering/ARTEMIS?messageCount=1000"
# messageCount will be adjusted to be divisible by 20 (customerCount)
```

---

### 4. `fanout` -- One Message to Many Consumers

**What it tests**: Broadcasting a single message to **3 independent consumers** simultaneously. This is a common pattern for event notification systems where multiple services need to react to the same event.

**How each broker implements fan-out**:

| Broker | Fan-Out Mechanism | Implementation |
|--------|-------------------|----------------|
| **Kafka** | Consumer groups | 3 listeners with different `groupId` values (`mvc-fanout-a`, `mvc-fanout-b`, `mvc-fanout-c`) on the same topic. Each group gets all messages. |
| **RabbitMQ** | Fanout exchange | A `FanoutExchange` bound to 3 queues (`benchmark.fanout.a`, `.b`, `.c`). The exchange copies each message to all queues. |
| **Artemis** | JMS topic | A multicast address (`benchmark.fanout.topic`) with 3 durable subscriptions (`fanout-a`, `fanout-b`, `fanout-c`). Each subscription gets all messages. |
| **Pulsar** | Separate subscriptions | 3 `@PulsarListener` instances with different `subscriptionName` values on the same topic. Each subscription independently receives all messages. |

**RabbitMQ fan-out config** (`RabbitFanoutConfig.kt`):
```kotlin
@Bean fun fanoutExchange() = FanoutExchange("benchmark.fanout")
@Bean fun fanoutQueueA() = Queue("benchmark.fanout.a", true)
@Bean fun fanoutQueueB() = Queue("benchmark.fanout.b", true)
@Bean fun fanoutQueueC() = Queue("benchmark.fanout.c", true)
@Bean fun fanoutBindingA(q: Queue, ex: FanoutExchange) = BindingBuilder.bind(q).to(ex)
// ... same for B and C
```

**What to look for**:
- **All 3 consumers received all messages**: Each should have `consumedCount == messageCount`.
- **Throughput overhead**: How much does broadcasting to 3 consumers cost compared to single-consumer throughput?
- **Latency fairness**: Are all 3 consumers receiving messages at similar latencies?

**Example**:
```bash
curl -X POST "http://localhost:8080/api/benchmark/fanout/KAFKA?messageCount=1000"
```

---

### 5. `streams` -- Kafka Streams vs. Manual SQL Aggregation

**What it tests**: Two approaches to computing **per-customer revenue aggregation over time windows**:

1. **Kafka Streams** (real-time, in-memory): A Kafka Streams topology that reads from the `benchmark.streams.input` topic, windows by 5-minute intervals, and aggregates `totalAmount` per customer key. Results are stored in a local Kafka Streams state store.

2. **Manual SQL** (batch, PostgreSQL): A standard `@KafkaListener` that inserts each event into `order_events_raw` table, then a REST endpoint runs a `GROUP BY` SQL query.

**Kafka Streams topology** (`RevenueStreamTopology.kt`):
```kotlin
stream
    .mapValues { json ->
        objectMapper.readValue(json, OrderEvent::class.java).totalAmount.toPlainString()
    }
    .groupByKey()
    .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(5)))
    .aggregate(
        { "0.0" },    // initializer
        { _, value, aggregate -> (aggregate.toDouble() + value.toDouble()).toString() },
        Materialized.`as`<...>(MessagingConstants.KAFKA_STREAMS_STORE_NAME)
    )
```

**Query endpoints**:
```bash
# Kafka Streams (real-time, from in-memory state store)
curl "http://localhost:8081/api/revenue/customer-42"

# Manual SQL (from PostgreSQL)
curl "http://localhost:8081/api/manual-revenue/customer-42"
```

**What to compare**:
- **Query latency**: Kafka Streams queries its local RocksDB state store (microseconds) vs. PostgreSQL aggregate query (milliseconds)
- **Data freshness**: Kafka Streams updates the aggregation in near real-time as each message arrives. SQL is eventually consistent (depends on consumer lag).
- **Operational complexity**: Kafka Streams requires state store management, changelog topics, and RocksDB tuning. SQL just needs a database.

---

## API Reference

All endpoints are on the **producer** (port 8080) unless noted otherwise.

### Run a Benchmark

```
POST /api/benchmark/{scenario}/{broker}
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `scenario` | path | required | One of: `throughput`, `pipeline`, `ordering`, `fanout`, `streams` |
| `broker` | path | required | One of: `KAFKA`, `RABBITMQ`, `ARTEMIS`, `PULSAR` |
| `messageCount` | query | `10000` | Number of messages to send |
| `concurrency` | query | `10` | Number of concurrent sender threads |
| `timeoutMs` | query | `60000` | Max time (ms) to wait for consumer to finish |

**Response** (`BenchmarkResult`):
```json
{
  "id": "uuid",
  "brokerType": "KAFKA",
  "scenario": "throughput",
  "messageCount": 10000,
  "durationMs": 5432,
  "throughputMps": 1840.88,
  "avgLatencyMs": 12.5,
  "p50LatencyMs": 8.0,
  "p95LatencyMs": 35.0,
  "p99LatencyMs": 78.0,
  "errorCount": 0,
  "metadata": {
    "runId": "uuid",
    "concurrency": 10,
    "sendDurationMs": 3200,
    "consumerConsumedCount": 10000
  },
  "createdAt": "2025-02-15T10:30:00Z"
}
```

### Get Benchmark Results

```
GET /api/benchmark/results?scenario=throughput&broker=KAFKA
```
Both `scenario` and `broker` are optional. Returns a list of `BenchmarkResultEntity` from PostgreSQL.

### Get Consumer Status (consumer, port 8081)

```
GET /api/benchmark/status/{runId}
```
Returns the current consumption progress for a given run.

### Reset Consumer Tracking (consumer, port 8081)

```
POST /api/benchmark/reset
```
Clears all in-memory tracking data (latencies, counts, ordering sequences).

### Kafka Streams Revenue Query (consumer, port 8081)

```
GET /api/revenue/{customerId}
```
Returns windowed revenue aggregation from Kafka Streams state store.

### Manual SQL Revenue Query (consumer, port 8081)

```
GET /api/manual-revenue/{customerId}
```
Returns revenue aggregation from PostgreSQL `GROUP BY` query.

---

## MVC-Specific Patterns

This project deliberately uses **Spring MVC (servlet/blocking)** patterns to contrast with a potential reactive (WebFlux) implementation. Here are the key blocking patterns:

### 1. Blocking HTTP Client: `RestTemplate`

```kotlin
// RestClientConfig.kt
@Bean
fun restTemplate(): RestTemplate {
    val factory = SimpleClientHttpRequestFactory().apply {
        setConnectTimeout(5000)
        setReadTimeout(5000)
    }
    return RestTemplate(factory)
}
```
- `RestTemplate` is Spring's synchronous HTTP client. Each call blocks the calling thread until a response is received.
- Used by the orchestrator to poll the consumer's status endpoint.

### 2. Thread Pool for Concurrent Sends

```kotlin
// BenchmarkOrchestratorService.kt
val executor = Executors.newFixedThreadPool(concurrency)
val futures = events.chunked(chunkSize).map { chunk ->
    executor.submit(Callable {
        for (event in chunk) {
            sendEvent(brokerType, destination, event)
        }
    })
}
for (future in futures) {
    future.get()  // Block until all chunks are sent
}
executor.shutdown()
```
- A fixed thread pool splits messages into chunks and sends them concurrently.
- `future.get()` blocks the main thread until all sends complete.
- This is the classic Java concurrent pattern -- each thread is a platform/OS thread.

### 3. Synchronous Broker Sends

```kotlin
// Kafka: .get() blocks until broker ack
kafkaTemplate.send(topic, event.customerId, json).get()

// RabbitMQ: send() is synchronous by default
rabbitTemplate.send(exchange, routingKey, message)

// Artemis: JmsTemplate.send() is synchronous
jmsTemplate.send(queue) { session -> session.createTextMessage(json) }

// Pulsar: send() blocks until broker ack
pulsarTemplate.send(topic, json)
```

### 4. JPA + Hibernate for Database Access

```kotlin
// OrderRepository.kt
interface OrderRepository : JpaRepository<OrderEventEntity, UUID>

// Used in pipeline listeners:
orderRepository.save(entity)  // Blocking JDBC call
```
- `JpaRepository.save()` executes a blocking JDBC `INSERT` statement.
- Hibernate manages the entity lifecycle, dirty checking, and SQL generation.

### 5. `StringRedisTemplate` for Idempotency

```kotlin
// IdempotencyGuard.kt
redisTemplate.opsForValue()
    .setIfAbsent("idem:$eventId", "1", Duration.ofHours(1))
```
- `StringRedisTemplate` is Spring's synchronous Redis client.
- `setIfAbsent` maps to Redis `SET key value NX EX ttl` -- an atomic check-and-set.

### 6. Synchronous Listener Processing

All message listeners (`@KafkaListener`, `@RabbitListener`, `@JmsListener`, `@PulsarListener`) run on **servlet container threads** (or listener container threads). Each listener invocation blocks its thread for the duration of processing:
1. Deserialize JSON
2. (Pipeline) Redis call -- blocks
3. (Pipeline) PostgreSQL write -- blocks
4. Acknowledge message

---

## Key Files Reference

### Root

| File | Purpose |
|------|---------|
| `build.gradle.kts` | Root build script. Defines Kotlin 2.2.21, Spring Boot 4.0.2, Java 24 toolchain. Applies plugins to all subprojects. |
| `settings.gradle.kts` | Declares the 3 modules: `common`, `producer`, `consumer`. |
| `docker-compose.yml` | All infrastructure: Kafka, RabbitMQ, Artemis, Pulsar, PostgreSQL, Redis, Prometheus, Grafana. |
| `init.sql` | PostgreSQL schema: `orders`, `benchmark_results`, `processed_messages`, `outbox_events`, `order_events_raw` tables. |
| `prometheus.yml` | Prometheus scrape config for Spring Actuator endpoints and broker metrics. |
| `rabbitmq-enabled-plugins` | Enables `rabbitmq_management`, `rabbitmq_prometheus`, `rabbitmq_delayed_message_exchange` plugins. |

### Common Module

| File | Purpose |
|------|---------|
| `common/src/.../model/OrderEvent.kt` | Core message data class: `eventId`, `orderId`, `customerId`, `totalAmount`, `eventType`, `producedAt`, `sequenceNumber`, `benchmarkRunId`. |
| `common/src/.../model/BenchmarkResult.kt` | Result data class with throughput, latency percentiles, error count, metadata. |
| `common/src/.../model/BenchmarkStatus.kt` | Live status of a running benchmark: `consumedCount`, `errorCount`, latencies. |
| `common/src/.../model/BrokerType.kt` | Enum: `KAFKA`, `RABBITMQ`, `ARTEMIS`, `PULSAR`. |
| `common/src/.../config/MessagingConstants.kt` | All topic, queue, exchange, and routing key names. Single source of truth for destination names. |
| `common/src/.../util/MessageGenerator.kt` | Generates random `OrderEvent` batches (general) and ordered batches (20 customers x N events). |
| `common/src/.../util/LatencyCalculator.kt` | Computes avg, p50, p95, p99 from a list of latency values. |

### Producer Module

| File | Purpose |
|------|---------|
| `producer/src/.../controller/BenchmarkController.kt` | REST endpoint: `POST /api/benchmark/{scenario}/{broker}` and `GET /api/benchmark/results`. |
| `producer/src/.../service/BenchmarkOrchestratorService.kt` | Core orchestration: generate messages, send concurrently, poll consumer, compute results. |
| `producer/src/.../service/KafkaProducerService.kt` | Sends to Kafka via `KafkaTemplate.send(topic, key, json).get()`. |
| `producer/src/.../service/RabbitProducerService.kt` | Sends to RabbitMQ via `RabbitTemplate.send(exchange, routingKey, message)`. |
| `producer/src/.../service/ArtemisProducerService.kt` | Sends to Artemis via `JmsTemplate.send()` with `JMSXGroupID`. |
| `producer/src/.../service/PulsarProducerService.kt` | Sends to Pulsar via `PulsarTemplate.send(topic, json)`. |
| `producer/src/.../config/KafkaProducerConfig.kt` | Kafka producer config: `acks=all`, idempotence enabled, retries=3. |
| `producer/src/.../config/RabbitExchangeConfig.kt` | Declares RabbitMQ exchanges: Direct (throughput, pipeline, ordering), Fanout, Topic (routing). |
| `producer/src/.../config/RestClientConfig.kt` | `RestTemplate` bean with 5-second connect/read timeouts. |
| `producer/src/main/resources/application.yaml` | Port 8080, all broker connection settings, consumer URL. |

### Consumer Module -- Listeners

| File | Purpose |
|------|---------|
| `consumer/src/.../listener/kafka/KafkaThroughputListener.kt` | Kafka throughput: deserialize + ack. |
| `consumer/src/.../listener/kafka/KafkaPipelineListener.kt` | Kafka pipeline: idempotency check + DB write + ack. |
| `consumer/src/.../listener/kafka/KafkaOrderingListener.kt` | Kafka ordering: records sequence number per customer. `concurrency="3"`. |
| `consumer/src/.../listener/kafka/KafkaFanoutListenerA.kt` | Kafka fanout listener A (`groupId="mvc-fanout-a"`). Also B and C. |
| `consumer/src/.../listener/rabbit/RabbitThroughputListener.kt` | RabbitMQ throughput: `channel.basicAck()`. |
| `consumer/src/.../listener/rabbit/RabbitPipelineListener.kt` | RabbitMQ pipeline: idempotency + DB + `channel.basicAck()`. |
| `consumer/src/.../listener/rabbit/RabbitOrderingListener.kt` | RabbitMQ ordering: records sequence. |
| `consumer/src/.../listener/rabbit/RabbitFanoutListenerA.kt` | RabbitMQ fanout from fanout queue A. Also B and C. |
| `consumer/src/.../listener/artemis/ArtemisThroughputListener.kt` | Artemis throughput: `message.acknowledge()`. |
| `consumer/src/.../listener/artemis/ArtemisPipelineListener.kt` | Artemis pipeline: idempotency + DB + `message.acknowledge()`. |
| `consumer/src/.../listener/artemis/ArtemisOrderingListener.kt` | Artemis ordering: records sequence (ordering via `JMSXGroupID`). |
| `consumer/src/.../listener/artemis/ArtemisFanoutListenerA.kt` | Artemis fanout via JMS topic subscription. Also B and C. |
| `consumer/src/.../listener/pulsar/PulsarThroughputListener.kt` | Pulsar throughput: `@PulsarListener` with `subscriptionName`. |
| `consumer/src/.../listener/pulsar/PulsarPipelineListener.kt` | Pulsar pipeline: idempotency + DB. |
| `consumer/src/.../listener/pulsar/PulsarOrderingListener.kt` | Pulsar ordering: records sequence. |
| `consumer/src/.../listener/pulsar/PulsarFanoutListenerA.kt` | Pulsar fanout via separate subscription. Also B and C. |

### Consumer Module -- Infrastructure

| File | Purpose |
|------|---------|
| `consumer/src/.../config/KafkaConsumerConfig.kt` | Kafka consumer factory: `auto-offset-reset=earliest`, `auto-commit=false`, `AckMode.MANUAL_IMMEDIATE`, `concurrency=3`. |
| `consumer/src/.../config/JmsConfig.kt` | Artemis JMS listener factory: `CLIENT_ACKNOWLEDGE`, `concurrency="3-10"`. |
| `consumer/src/.../config/RabbitQueueConfig.kt` | Declares RabbitMQ queues and bindings for throughput, pipeline, ordering. |
| `consumer/src/.../config/RabbitFanoutConfig.kt` | Declares fanout exchange + 3 queues + bindings. Also topic exchange for routing scenario. |
| `consumer/src/.../tracking/BenchmarkTracker.kt` | In-memory tracking: `ConcurrentHashMap<runId, RunData>` with latency queue and atomic counters. |
| `consumer/src/.../tracking/OrderingTracker.kt` | In-memory ordering verification: records per-customer sequence lists, checks monotonic ordering. |
| `consumer/src/.../service/IdempotencyGuard.kt` | Redis `SETNX` for exactly-once processing (TTL = 1 hour). |
| `consumer/src/.../repository/OrderRepository.kt` | `JpaRepository<OrderEventEntity, UUID>` for the `orders` table. |
| `consumer/src/.../repository/OrderEventEntity.kt` | JPA entity: `id`, `customerId`, `totalAmount`, `status`, `items` (JSONB), timestamps. |
| `consumer/src/.../repository/BenchmarkResultEntity.kt` | JPA entity for persisting benchmark results to PostgreSQL. |
| `consumer/src/.../repository/BenchmarkResultRepository.kt` | `JpaRepository` with `findByScenarioAndBrokerType()` query. |
| `consumer/src/.../controller/BenchmarkStatusController.kt` | REST API: `GET /status/{runId}`, `GET /results`, `POST /results`, `POST /reset`. |
| `consumer/src/.../streams/RevenueStreamTopology.kt` | Kafka Streams: 5-minute windowed revenue aggregation per customer. |
| `consumer/src/.../streams/ManualRevenueListener.kt` | Kafka listener that writes raw events to `order_events_raw` table for SQL aggregation. |
| `consumer/src/.../controller/RevenueQueryController.kt` | REST API: `GET /api/revenue/{customerId}` -- queries Kafka Streams state store. |
| `consumer/src/.../controller/ManualRevenueQueryController.kt` | REST API: `GET /api/manual-revenue/{customerId}` -- queries PostgreSQL with `GROUP BY`. |
| `consumer/src/main/resources/application.yaml` | Port 8081, PostgreSQL, Redis, Kafka (consumer settings), RabbitMQ (manual ack, prefetch=50), Artemis, Pulsar. |

---

## Docker Services

| Service | Image | Ports | Purpose |
|---------|-------|-------|---------|
| **kafka** | `confluentinc/cp-kafka:7.6.0` | `19092` (broker) | Kafka in **KRaft mode** (no ZooKeeper). Single-node with `CLUSTER_ID` for standalone operation. Auto-creates topics. Retention: 7 days. |
| **kafka-ui** | `provectuslabs/kafka-ui:latest` | `8090` | Web UI for Kafka: browse topics, partitions, consumer groups, messages. |
| **rabbitmq** | `rabbitmq:3.13-management` | `5672` (AMQP), `15672` (Management UI), `15692` (Prometheus metrics) | RabbitMQ with management plugin, Prometheus metrics exporter, and delayed message exchange plugin. Default credentials: `guest/guest`. |
| **artemis** | `apache/activemq-artemis:2.33.0` | `61616` (Core/OpenWire/AMQP), `8161` (Web console), `5673` (AMQP alt) | ActiveMQ Artemis broker. Web console for queue/topic management. Credentials: `admin/admin`. |
| **pulsar** | `apachepulsar/pulsar:3.2.4` | `6650` (binary protocol), `8085` (HTTP admin API) | Apache Pulsar in **standalone mode** (broker + BookKeeper + ZooKeeper in one process). HTTP admin port remapped to 8085 to avoid conflict with Spring's 8080. |
| **postgres** | `postgres:16-alpine` | `5432` | PostgreSQL 16 database. DB name: `messaging_benchmark`. Initialized with `init.sql` schema on first start. Credentials: `benchmark/benchmark`. |
| **redis** | `redis:7-alpine` | `6379` | Redis 7 for idempotency checks (`SETNX`). Max memory: 256MB with LRU eviction. |
| **prometheus** | `prom/prometheus:latest` | `9090` | Scrapes metrics from Spring Actuator (`/actuator/prometheus`) on both apps, RabbitMQ (`:15692`), and Pulsar (`:8080/metrics`) every 5 seconds. |
| **grafana** | `grafana/grafana:latest` | `3000` | Dashboarding and visualization. Connect to Prometheus as data source. Admin password: `admin`. |

All services use **named Docker volumes** for data persistence across restarts:
`kafka-data`, `rabbitmq-data`, `artemis-data`, `pulsar-data`, `postgres-data`, `redis-data`, `grafana-data`.

---

## Tech Stack

| Layer | Technology | Version |
|-------|-----------|---------|
| Language | Kotlin | 2.2.21 |
| JVM | Java | 24 |
| Framework | Spring Boot | 4.0.2 |
| Web | Spring MVC (Servlet, blocking) | -- |
| Build | Gradle (Kotlin DSL) | Wrapper included |
| Database | PostgreSQL | 16 |
| ORM | Hibernate / Spring Data JPA | -- |
| Cache | Redis | 7 |
| Messaging | Spring Kafka, Spring AMQP, Spring JMS (Artemis), Spring Pulsar | -- |
| Stream Processing | Kafka Streams | -- |
| Serialization | Jackson (Kotlin module) | -- |
| Monitoring | Micrometer + Prometheus + Grafana | -- |
| Testing | JUnit 5, Testcontainers, MockK, Awaitility | -- |
| Containers | Docker Compose | -- |
