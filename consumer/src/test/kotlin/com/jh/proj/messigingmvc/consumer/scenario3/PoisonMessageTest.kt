package com.jh.proj.messigingmvc.consumer.scenario3

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.util.MessageGenerator
import org.awaitility.kotlin.atMost
import org.awaitility.kotlin.await
import org.awaitility.kotlin.untilAsserted
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.containers.KafkaContainer
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.utility.DockerImageName
import com.jh.proj.messigingmvc.consumer.tracking.BenchmarkTracker
import java.time.Duration
import kotlin.test.assertTrue

@Tag("benchmark")
@SpringBootTest
@Testcontainers
class PoisonMessageTest {

    companion object {
        @Container
        val kafka = KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"))

        @Container
        val postgres = PostgreSQLContainer(DockerImageName.parse("postgres:16-alpine"))
            .withDatabaseName("messaging_benchmark")
            .withUsername("benchmark")
            .withPassword("benchmark")
            .withInitScript("init.sql")

        @DynamicPropertySource
        @JvmStatic
        fun configureProperties(registry: DynamicPropertyRegistry) {
            registry.add("spring.kafka.bootstrap-servers") { kafka.bootstrapServers }
            registry.add("spring.datasource.url") { postgres.jdbcUrl }
            registry.add("spring.datasource.username") { postgres.username }
            registry.add("spring.datasource.password") { postgres.password }
            registry.add("spring.flyway.enabled") { "false" }
            registry.add("spring.jpa.hibernate.ddl-auto") { "none" }
        }
    }

    @Autowired
    lateinit var kafkaTemplate: KafkaTemplate<String, String>

    @Autowired
    lateinit var objectMapper: ObjectMapper

    @Autowired
    lateinit var tracker: BenchmarkTracker

    @Test
    fun `should skip poison messages and process valid ones`() {
        val runId = "poison-test-${System.currentTimeMillis()}"
        val validEvents = MessageGenerator.generateBatch(50, runId)

        // Send mix of poison and valid messages
        kafkaTemplate.send(MessagingConstants.KAFKA_THROUGHPUT_TOPIC, "key", "NOT_VALID_JSON{{{").get()
        validEvents.take(25).forEach { event ->
            kafkaTemplate.send(MessagingConstants.KAFKA_THROUGHPUT_TOPIC, event.customerId, objectMapper.writeValueAsString(event)).get()
        }
        kafkaTemplate.send(MessagingConstants.KAFKA_THROUGHPUT_TOPIC, "key", "").get()
        kafkaTemplate.send(MessagingConstants.KAFKA_THROUGHPUT_TOPIC, "key", "{\"broken\": true}").get()
        validEvents.drop(25).forEach { event ->
            kafkaTemplate.send(MessagingConstants.KAFKA_THROUGHPUT_TOPIC, event.customerId, objectMapper.writeValueAsString(event)).get()
        }

        await atMost Duration.ofSeconds(30) untilAsserted {
            val status = tracker.getStatus(runId)
            assertTrue(status.consumedCount >= 50, "All 50 valid messages should be consumed, got ${status.consumedCount}")
        }
    }
}
