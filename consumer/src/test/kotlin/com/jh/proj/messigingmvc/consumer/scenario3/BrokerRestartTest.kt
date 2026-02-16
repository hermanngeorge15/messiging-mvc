package com.jh.proj.messigingmvc.consumer.scenario3

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.util.MessageGenerator
import com.jh.proj.messigingmvc.consumer.tracking.BenchmarkTracker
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
import java.time.Duration
import kotlin.test.assertEquals

@Tag("benchmark")
@SpringBootTest
@Testcontainers
class BrokerRestartTest {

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
    fun `should recover after broker restart with zero message loss`() {
        val runId = "broker-restart-${System.currentTimeMillis()}"
        val batch1 = MessageGenerator.generateBatch(50, runId)
        val batch2 = MessageGenerator.generateBatch(50, runId)

        // Send first batch
        batch1.forEach { event ->
            kafkaTemplate.send(MessagingConstants.KAFKA_THROUGHPUT_TOPIC, event.customerId, objectMapper.writeValueAsString(event)).get()
        }

        // Wait for first batch to be consumed
        await atMost Duration.ofSeconds(30) untilAsserted {
            val status = tracker.getStatus(runId)
            assertEquals(50, status.consumedCount, "First batch should be fully consumed")
        }

        // Restart Kafka
        kafka.stop()
        Thread.sleep(2000)
        kafka.start()

        // Send second batch after restart
        batch2.forEach { event ->
            kafkaTemplate.send(MessagingConstants.KAFKA_THROUGHPUT_TOPIC, event.customerId, objectMapper.writeValueAsString(event)).get()
        }

        // Verify all messages consumed
        await atMost Duration.ofSeconds(60) untilAsserted {
            val status = tracker.getStatus(runId)
            assertEquals(100, status.consumedCount, "All 100 messages should be consumed after broker restart")
        }
    }
}
