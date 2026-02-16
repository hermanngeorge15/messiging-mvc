package com.jh.proj.messigingmvc.consumer.listener.artemis

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.model.OrderEvent
import com.jh.proj.messigingmvc.consumer.tracking.BenchmarkTracker
import com.jh.proj.messigingmvc.consumer.tracking.OrderingTracker
import jakarta.jms.TextMessage
import org.slf4j.LoggerFactory
import org.springframework.jms.annotation.JmsListener
import org.springframework.stereotype.Component

@Component
class ArtemisOrderingListener(
    private val objectMapper: ObjectMapper,
    private val tracker: BenchmarkTracker,
    private val orderingTracker: OrderingTracker
) {

    private val log = LoggerFactory.getLogger(ArtemisOrderingListener::class.java)

    @JmsListener(
        destination = MessagingConstants.ARTEMIS_ORDERING_QUEUE,
        containerFactory = "jmsListenerContainerFactory"
    )
    fun listen(message: TextMessage) {
        try {
            val event = objectMapper.readValue(message.text, OrderEvent::class.java)
            orderingTracker.recordSequence(event.benchmarkRunId, event.customerId, event.sequenceNumber)
            tracker.recordLatency(event.benchmarkRunId, event.producedAt)
            message.acknowledge()
        } catch (e: Exception) {
            log.error("Error processing Artemis ordering message: {}", e.message, e)
            tracker.recordError("unknown")
        }
    }
}
