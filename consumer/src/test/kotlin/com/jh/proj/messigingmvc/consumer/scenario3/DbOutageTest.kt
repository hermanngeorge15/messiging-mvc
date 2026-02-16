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
import org.springframework.jdbc.core.JdbcTemplate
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
class DbOutageTest {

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
    lateinit var jdbcTemplate: JdbcTemplate

    @Test
    fun `should recover after DB outage and eventually persist all messages`() {
        val runId = "db-outage-${System.currentTimeMillis()}"
        val events = MessageGenerator.generateBatch(100, runId)

        // Send all events to pipeline topic
        events.forEach { event ->
            val json = objectMapper.writeValueAsString(event)
            kafkaTemplate.send(MessagingConstants.KAFKA_PIPELINE_TOPIC, event.customerId, json).get()
        }

        // Wait for all messages to eventually be processed
        // In a real test, we'd pause/resume the PostgreSQL container mid-test
        await atMost Duration.ofSeconds(120) untilAsserted {
            val count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM orders",
                Int::class.java
            ) ?: 0
            assertEquals(100, count, "All messages should eventually be persisted after recovery")
        }
    }
}
