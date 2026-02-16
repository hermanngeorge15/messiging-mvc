package com.jh.proj.messigingmvc.consumer.listener.rabbit

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.model.OrderEvent
import com.jh.proj.messigingmvc.consumer.tracking.BenchmarkTracker
import com.rabbitmq.client.Channel
import org.slf4j.LoggerFactory
import org.springframework.amqp.core.Message
import org.springframework.amqp.rabbit.annotation.RabbitListener
import org.springframework.stereotype.Component

@Component
class RabbitFanoutListenerC(
    private val objectMapper: ObjectMapper,
    private val tracker: BenchmarkTracker
) {

    private val log = LoggerFactory.getLogger(RabbitFanoutListenerC::class.java)

    @RabbitListener(queues = [MessagingConstants.RABBIT_FANOUT_QUEUE_C])
    fun listen(message: Message, channel: Channel) {
        try {
            val event = objectMapper.readValue(message.body, OrderEvent::class.java)
            tracker.recordLatency("${event.benchmarkRunId}-fanout-c", event.producedAt)
            channel.basicAck(message.messageProperties.deliveryTag, false)
        } catch (e: Exception) {
            log.error("Error processing RabbitMQ fanout-c message: {}", e.message, e)
            tracker.recordError("unknown-fanout-c")
            channel.basicNack(message.messageProperties.deliveryTag, false, false)
        }
    }
}
