package com.jh.proj.messigingmvc.consumer.listener.rabbit

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.model.OrderEvent
import com.jh.proj.messigingmvc.consumer.tracking.BenchmarkTracker
import com.jh.proj.messigingmvc.consumer.tracking.OrderingTracker
import com.rabbitmq.client.Channel
import org.slf4j.LoggerFactory
import org.springframework.amqp.core.Message
import org.springframework.amqp.rabbit.annotation.RabbitListener
import org.springframework.stereotype.Component

@Component
class RabbitOrderingListener(
    private val objectMapper: ObjectMapper,
    private val tracker: BenchmarkTracker,
    private val orderingTracker: OrderingTracker
) {

    private val log = LoggerFactory.getLogger(RabbitOrderingListener::class.java)

    @RabbitListener(queues = [MessagingConstants.RABBIT_ORDERING_QUEUE])
    fun listen(message: Message, channel: Channel) {
        try {
            val event = objectMapper.readValue(message.body, OrderEvent::class.java)
            orderingTracker.recordSequence(event.benchmarkRunId, event.customerId, event.sequenceNumber)
            tracker.recordLatency(event.benchmarkRunId, event.producedAt)
            channel.basicAck(message.messageProperties.deliveryTag, false)
        } catch (e: Exception) {
            log.error("Error processing RabbitMQ ordering message: {}", e.message, e)
            tracker.recordError("unknown")
            channel.basicNack(message.messageProperties.deliveryTag, false, false)
        }
    }
}
