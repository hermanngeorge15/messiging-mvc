package com.jh.proj.messigingmvc.consumer.listener.pulsar

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.model.OrderEvent
import com.jh.proj.messigingmvc.consumer.repository.OrderEventEntity
import com.jh.proj.messigingmvc.consumer.repository.OrderRepository
import com.jh.proj.messigingmvc.consumer.service.IdempotencyGuard
import com.jh.proj.messigingmvc.consumer.tracking.BenchmarkTracker
import org.slf4j.LoggerFactory
import org.springframework.messaging.handler.annotation.Payload
import org.springframework.pulsar.annotation.PulsarListener
import org.springframework.stereotype.Component
import java.time.Instant

@Component
class PulsarPipelineListener(
    private val objectMapper: ObjectMapper,
    private val idempotencyGuard: IdempotencyGuard,
    private val orderRepository: OrderRepository,
    private val tracker: BenchmarkTracker
) {

    private val log = LoggerFactory.getLogger(PulsarPipelineListener::class.java)

    @PulsarListener(
        topics = [MessagingConstants.PULSAR_PIPELINE_TOPIC],
        subscriptionName = "mvc-pipeline-sub"
    )
    fun listen(@Payload json: String) {
        try {
            val event = objectMapper.readValue(json, OrderEvent::class.java)

            if (!idempotencyGuard.check(event.eventId)) {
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

            tracker.recordLatency(event.benchmarkRunId, event.producedAt)
        } catch (e: Exception) {
            log.error("Error processing Pulsar pipeline message: {}", e.message, e)
            tracker.recordError("unknown")
        }
    }
}
