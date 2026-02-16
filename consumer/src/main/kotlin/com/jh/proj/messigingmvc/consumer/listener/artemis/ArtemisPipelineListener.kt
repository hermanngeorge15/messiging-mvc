package com.jh.proj.messigingmvc.consumer.listener.artemis

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.model.OrderEvent
import com.jh.proj.messigingmvc.consumer.repository.OrderEventEntity
import com.jh.proj.messigingmvc.consumer.repository.OrderRepository
import com.jh.proj.messigingmvc.consumer.service.IdempotencyGuard
import com.jh.proj.messigingmvc.consumer.tracking.BenchmarkTracker
import jakarta.jms.TextMessage
import org.slf4j.LoggerFactory
import org.springframework.jms.annotation.JmsListener
import org.springframework.stereotype.Component
import java.time.Instant

@Component
class ArtemisPipelineListener(
    private val objectMapper: ObjectMapper,
    private val idempotencyGuard: IdempotencyGuard,
    private val orderRepository: OrderRepository,
    private val tracker: BenchmarkTracker
) {

    private val log = LoggerFactory.getLogger(ArtemisPipelineListener::class.java)

    @JmsListener(
        destination = MessagingConstants.ARTEMIS_PIPELINE_QUEUE,
        containerFactory = "jmsListenerContainerFactory"
    )
    fun listen(message: TextMessage) {
        try {
            val event = objectMapper.readValue(message.text, OrderEvent::class.java)

            if (!idempotencyGuard.check(event.eventId)) {
                message.acknowledge()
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

            message.acknowledge()
            tracker.recordLatency(event.benchmarkRunId, event.producedAt)
        } catch (e: Exception) {
            log.error("Error processing Artemis pipeline message: {}", e.message, e)
            tracker.recordError("unknown")
        }
    }
}
