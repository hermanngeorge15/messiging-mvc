package com.jh.proj.messigingmvc.consumer.listener.kafka

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.model.OrderEvent
import com.jh.proj.messigingmvc.consumer.repository.OrderEventEntity
import com.jh.proj.messigingmvc.consumer.repository.OrderRepository
import com.jh.proj.messigingmvc.consumer.service.IdempotencyGuard
import com.jh.proj.messigingmvc.consumer.tracking.BenchmarkTracker
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.support.Acknowledgment
import org.springframework.stereotype.Component
import java.time.Instant

@Component
class KafkaPipelineListener(
    private val objectMapper: ObjectMapper,
    private val idempotencyGuard: IdempotencyGuard,
    private val orderRepository: OrderRepository,
    private val tracker: BenchmarkTracker
) {

    private val log = LoggerFactory.getLogger(KafkaPipelineListener::class.java)

    @KafkaListener(
        topics = [MessagingConstants.KAFKA_PIPELINE_TOPIC],
        groupId = "mvc-pipeline-group",
        containerFactory = "kafkaListenerContainerFactory"
    )
    fun listen(record: ConsumerRecord<String, String>, ack: Acknowledgment) {
        try {
            val event = objectMapper.readValue(record.value(), OrderEvent::class.java)

            if (!idempotencyGuard.check(event.eventId)) {
                ack.acknowledge()
                return
            }

            val entity = OrderEventEntity(
                customerId = event.customerId,
                totalAmount = event.totalAmount,
                status = event.eventType,
                createdAt = Instant.now(),
                updatedAt = Instant.now()
            )
            orderRepository.save(entity)

            ack.acknowledge()
            tracker.recordLatency(event.benchmarkRunId, event.producedAt)
        } catch (e: Exception) {
            log.error("Error processing Kafka pipeline message: {}", e.message, e)
            tracker.recordError(record.key() ?: "unknown")
        }
    }
}
