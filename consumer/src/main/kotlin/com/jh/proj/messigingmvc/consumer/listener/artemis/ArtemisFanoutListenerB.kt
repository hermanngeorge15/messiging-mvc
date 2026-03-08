package com.jh.proj.messigingmvc.consumer.listener.artemis

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.model.OrderEvent
import com.jh.proj.messigingmvc.consumer.tracking.BenchmarkTracker
import jakarta.jms.TextMessage
import org.slf4j.LoggerFactory
import org.springframework.jms.annotation.JmsListener
import org.springframework.stereotype.Component

@Component
class ArtemisFanoutListenerB(
    private val objectMapper: ObjectMapper,
    private val tracker: BenchmarkTracker
) {

    private val log = LoggerFactory.getLogger(ArtemisFanoutListenerB::class.java)

    @JmsListener(
        destination = MessagingConstants.ARTEMIS_FANOUT_TOPIC,
        containerFactory = "jmsListenerContainerFactory",
        subscription = "fanout-b"
    )
    fun listen(message: TextMessage) {
        try {
            val event = objectMapper.readValue(message.text, OrderEvent::class.java)
            tracker.recordLatency("${event.benchmarkRunId}-fanout-b", event.producedAt)
            message.acknowledge()
        } catch (e: Exception) {
            log.error("Error processing Artemis fanout-b message: {}", e.message, e)
            tracker.recordError("unknown-fanout-b")
        }
    }
}
