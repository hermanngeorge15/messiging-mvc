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
import org.testcontainers.containers.GenericContainer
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
class DuplicateDetectionTest {

    companion object {
        @Container
        val kafka = KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"))

        @Container
        val postgres = PostgreSQLContainer(DockerImageName.parse("postgres:16-alpine"))
            .withDatabaseName("messaging_benchmark")
            .withUsername("benchmark")
            .withPassword("benchmark")
            .withInitScript("init.sql")

        @Container
        val redis = GenericContainer(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379)

        @DynamicPropertySource
        @JvmStatic
        fun configureProperties(registry: DynamicPropertyRegistry) {
            registry.add("spring.kafka.bootstrap-servers") { kafka.bootstrapServers }
            registry.add("spring.datasource.url") { postgres.jdbcUrl }
            registry.add("spring.datasource.username") { postgres.username }
            registry.add("spring.datasource.password") { postgres.password }
            registry.add("spring.data.redis.host") { redis.host }
            registry.add("spring.data.redis.port") { redis.getMappedPort(6379) }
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
    fun `should deduplicate messages sent twice via idempotency guard`() {
        val runId = "dedup-test-${System.currentTimeMillis()}"
        val events = MessageGenerator.generateBatch(500, runId)

        // Send each event twice
        events.forEach { event ->
            val json = objectMapper.writeValueAsString(event)
            kafkaTemplate.send(MessagingConstants.KAFKA_PIPELINE_TOPIC, event.customerId, json).get()
            kafkaTemplate.send(MessagingConstants.KAFKA_PIPELINE_TOPIC, event.customerId, json).get()
        }

        await atMost Duration.ofSeconds(120) untilAsserted {
            val count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM orders",
                Int::class.java
            ) ?: 0
            assertEquals(500, count, "Only 500 unique events should be in DB despite 1000 messages sent")
        }
    }
}
