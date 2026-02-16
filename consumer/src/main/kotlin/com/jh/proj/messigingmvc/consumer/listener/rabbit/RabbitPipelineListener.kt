package com.jh.proj.messigingmvc.consumer.listener.rabbit

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.model.OrderEvent
import com.jh.proj.messigingmvc.consumer.repository.OrderEventEntity
import com.jh.proj.messigingmvc.consumer.repository.OrderRepository
import com.jh.proj.messigingmvc.consumer.service.IdempotencyGuard
import com.jh.proj.messigingmvc.consumer.tracking.BenchmarkTracker
import com.rabbitmq.client.Channel
import org.slf4j.LoggerFactory
import org.springframework.amqp.core.Message
import org.springframework.amqp.rabbit.annotation.RabbitListener
import org.springframework.stereotype.Component
import java.time.Instant

@Component
class RabbitPipelineListener(
    private val objectMapper: ObjectMapper,
    private val idempotencyGuard: IdempotencyGuard,
    private val orderRepository: OrderRepository,
    private val tracker: BenchmarkTracker
) {

    private val log = LoggerFactory.getLogger(RabbitPipelineListener::class.java)

    @RabbitListener(queues = [MessagingConstants.RABBIT_PIPELINE_QUEUE])
    fun listen(message: Message, channel: Channel) {
        try {
            val event = objectMapper.readValue(message.body, OrderEvent::class.java)

            if (!idempotencyGuard.check(event.eventId)) {
                channel.basicAck(message.messageProperties.deliveryTag, false)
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

            channel.basicAck(message.messageProperties.deliveryTag, false)
            tracker.recordLatency(event.benchmarkRunId, event.producedAt)
        } catch (e: Exception) {
            log.error("Error processing RabbitMQ pipeline message: {}", e.message, e)
            tracker.recordError("unknown")
            channel.basicNack(message.messageProperties.deliveryTag, false, false)
        }
    }
}
