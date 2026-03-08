package com.jh.proj.messigingmvc.producer.service

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.model.BenchmarkResult
import com.jh.proj.messigingmvc.common.model.BenchmarkStatus
import com.jh.proj.messigingmvc.common.model.BrokerType
import com.jh.proj.messigingmvc.common.model.OrderEvent
import com.jh.proj.messigingmvc.common.util.MessageGenerator
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import org.springframework.web.client.RestTemplate
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

@Service
class BenchmarkOrchestratorService(
    private val kafkaProducerService: KafkaProducerService,
    private val rabbitProducerService: RabbitProducerService,
    private val artemisProducerService: ArtemisProducerService,
    private val pulsarProducerService: PulsarProducerService,
    private val restTemplate: RestTemplate,
    private val objectMapper: ObjectMapper,
    @Value("\${benchmark.consumer-url:http://localhost:8081}")
    private val consumerUrl: String
) {

    private val log = LoggerFactory.getLogger(BenchmarkOrchestratorService::class.java)

    data class Destination(
        val topic: String,
        val exchange: String? = null,
        val routingKey: String? = null
    )

    fun runBenchmark(
        scenario: String,
        broker: String,
        messageCount: Int,
        concurrency: Int,
        timeoutMs: Long
    ): BenchmarkResult {
        val runId = UUID.randomUUID().toString()
        val brokerType = BrokerType.valueOf(broker.uppercase())
        val destination = resolveDestination(scenario, brokerType)

        log.info("Starting benchmark: scenario={}, broker={}, messageCount={}, concurrency={}, runId={}",
            scenario, broker, messageCount, concurrency, runId)

        val events = if (scenario == "ordering") {
            MessageGenerator.generateOrderedBatch(20, messageCount / 20, runId)
        } else {
            MessageGenerator.generateBatch(messageCount, runId)
        }

        val actualMessageCount = events.size
        val errorCount = AtomicInteger(0)
        val startTime = System.currentTimeMillis()

        // Send messages concurrently
        val executor = Executors.newFixedThreadPool(concurrency)
        try {
            val chunkSize = (actualMessageCount + concurrency - 1) / concurrency
            val futures = events.chunked(chunkSize).map { chunk ->
                executor.submit(Callable {
                    for (event in chunk) {
                        try {
                            sendEvent(brokerType, destination, event)
                        } catch (e: Exception) {
                            log.error("Failed to send event: {}", e.message)
                            errorCount.incrementAndGet()
                        }
                    }
                })
            }

            // Wait for all sends to complete
            for (future in futures) {
                future.get()
            }
        } finally {
            executor.shutdown()
            executor.awaitTermination(30, TimeUnit.SECONDS)
        }

        val sendDuration = System.currentTimeMillis() - startTime
        log.info("All messages sent in {}ms, polling consumer for results...", sendDuration)

        // Poll consumer for completion status
        var status: BenchmarkStatus? = null
        val pollDeadline = startTime + timeoutMs
        while (System.currentTimeMillis() < pollDeadline) {
            try {
                status = restTemplate.getForObject(
                    "$consumerUrl/api/benchmark/status/$runId",
                    BenchmarkStatus::class.java
                )
                if (status != null && status.consumedCount >= actualMessageCount) {
                    log.info("Consumer finished: consumedCount={}", status.consumedCount)
                    break
                }
            } catch (e: Exception) {
                log.warn("Failed to poll consumer status: {}", e.message)
            }
            Thread.sleep(500)
        }

        val duration = System.currentTimeMillis() - startTime
        val throughput = if (duration > 0) actualMessageCount.toDouble() / (duration / 1000.0) else 0.0

        val result = BenchmarkResult(
            brokerType = brokerType.name,
            scenario = scenario,
            messageCount = actualMessageCount,
            durationMs = duration,
            throughputMps = throughput,
            avgLatencyMs = status?.avgLatencyMs,
            p50LatencyMs = status?.p50LatencyMs,
            p95LatencyMs = status?.p95LatencyMs,
            p99LatencyMs = status?.p99LatencyMs,
            errorCount = errorCount.get() + (status?.errorCount ?: 0),
            metadata = mapOf(
                "runId" to runId,
                "concurrency" to concurrency,
                "sendDurationMs" to sendDuration,
                "consumerConsumedCount" to (status?.consumedCount ?: 0)
            )
        )

        // Persist result to consumer's database
        try {
            restTemplate.postForObject(
                "$consumerUrl/api/benchmark/results",
                result,
                BenchmarkResult::class.java
            )
        } catch (e: Exception) {
            log.warn("Failed to persist benchmark result: {}", e.message)
        }

        return result
    }

    private fun resolveDestination(scenario: String, brokerType: BrokerType): Destination {
        return when (brokerType) {
            BrokerType.KAFKA -> when (scenario) {
                "throughput" -> Destination(topic = MessagingConstants.KAFKA_THROUGHPUT_TOPIC)
                "pipeline" -> Destination(topic = MessagingConstants.KAFKA_PIPELINE_TOPIC)
                "ordering" -> Destination(topic = MessagingConstants.KAFKA_ORDERING_TOPIC)
                "fanout" -> Destination(topic = MessagingConstants.KAFKA_FANOUT_TOPIC)
                "streams" -> Destination(topic = MessagingConstants.KAFKA_STREAMS_INPUT_TOPIC)
                else -> throw IllegalArgumentException("Unknown scenario: $scenario")
            }
            BrokerType.RABBITMQ -> when (scenario) {
                "throughput" -> Destination(
                    topic = MessagingConstants.RABBIT_THROUGHPUT_QUEUE,
                    exchange = MessagingConstants.RABBIT_THROUGHPUT_EXCHANGE,
                    routingKey = MessagingConstants.RABBIT_THROUGHPUT_ROUTING_KEY
                )
                "pipeline" -> Destination(
                    topic = MessagingConstants.RABBIT_PIPELINE_QUEUE,
                    exchange = MessagingConstants.RABBIT_PIPELINE_EXCHANGE,
                    routingKey = MessagingConstants.RABBIT_PIPELINE_ROUTING_KEY
                )
                "ordering" -> Destination(
                    topic = MessagingConstants.RABBIT_ORDERING_QUEUE,
                    exchange = MessagingConstants.RABBIT_ORDERING_EXCHANGE,
                    routingKey = MessagingConstants.RABBIT_ORDERING_ROUTING_KEY
                )
                "fanout" -> Destination(
                    topic = MessagingConstants.RABBIT_FANOUT_QUEUE_A,
                    exchange = MessagingConstants.RABBIT_FANOUT_EXCHANGE,
                    routingKey = ""
                )
                "routing" -> Destination(
                    topic = MessagingConstants.RABBIT_ROUTING_QUEUE_ALL,
                    exchange = MessagingConstants.RABBIT_ROUTING_EXCHANGE,
                    routingKey = "order.created"
                )
                else -> throw IllegalArgumentException("Unknown scenario: $scenario")
            }
            BrokerType.ARTEMIS -> when (scenario) {
                "throughput" -> Destination(topic = MessagingConstants.ARTEMIS_THROUGHPUT_QUEUE)
                "pipeline" -> Destination(topic = MessagingConstants.ARTEMIS_PIPELINE_QUEUE)
                "ordering" -> Destination(topic = MessagingConstants.ARTEMIS_ORDERING_QUEUE)
                "fanout" -> Destination(topic = MessagingConstants.ARTEMIS_FANOUT_TOPIC)
                else -> throw IllegalArgumentException("Unknown scenario: $scenario")
            }
            BrokerType.PULSAR -> when (scenario) {
                "throughput" -> Destination(topic = MessagingConstants.PULSAR_THROUGHPUT_TOPIC)
                "pipeline" -> Destination(topic = MessagingConstants.PULSAR_PIPELINE_TOPIC)
                "ordering" -> Destination(topic = MessagingConstants.PULSAR_ORDERING_TOPIC)
                "fanout" -> Destination(topic = MessagingConstants.PULSAR_FANOUT_TOPIC)
                else -> throw IllegalArgumentException("Unknown scenario: $scenario")
            }
        }
    }

    private fun sendEvent(brokerType: BrokerType, destination: Destination, event: OrderEvent) {
        when (brokerType) {
            BrokerType.KAFKA -> kafkaProducerService.send(destination.topic, event)
            BrokerType.RABBITMQ -> rabbitProducerService.send(
                destination.exchange ?: "",
                destination.routingKey ?: "",
                event
            )
            BrokerType.ARTEMIS -> artemisProducerService.send(destination.topic, event)
            BrokerType.PULSAR -> pulsarProducerService.send(destination.topic, event)
        }
    }
}
