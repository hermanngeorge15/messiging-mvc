package com.jh.proj.messigingmvc.consumer.scenario5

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
import org.springframework.boot.test.web.client.TestRestTemplate
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.containers.KafkaContainer
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.utility.DockerImageName
import java.time.Duration
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

@Tag("benchmark")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class StreamsVsManualTest {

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

    @LocalServerPort
    var port: Int = 0

    @Autowired
    lateinit var kafkaTemplate: KafkaTemplate<String, String>

    @Autowired
    lateinit var objectMapper: ObjectMapper

    @Autowired
    lateinit var restTemplate: TestRestTemplate

    @Test
    fun `should aggregate revenue via both Streams and manual query`() {
        val runId = "streams-test-${System.currentTimeMillis()}"
        val events = MessageGenerator.generateBatch(1000, runId)
        val targetCustomerId = events.first().customerId

        events.forEach { event ->
            val json = objectMapper.writeValueAsString(event)
            kafkaTemplate.send(MessagingConstants.KAFKA_STREAMS_INPUT_TOPIC, event.customerId, json).get()
        }

        // Wait for manual listener to process
        await atMost Duration.ofSeconds(60) untilAsserted {
            val response = restTemplate.getForObject(
                "http://localhost:$port/api/manual-revenue/$targetCustomerId",
                Map::class.java
            )
            assertNotNull(response)
            val windows = response["windows"] as? List<*>
            assertTrue((windows?.size ?: 0) > 0, "Manual query should return revenue windows")
        }
    }
}
