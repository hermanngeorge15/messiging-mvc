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
class ArtemisThroughputListener(
    private val objectMapper: ObjectMapper,
    private val tracker: BenchmarkTracker
) {

    private val log = LoggerFactory.getLogger(ArtemisThroughputListener::class.java)

    @JmsListener(
        destination = MessagingConstants.ARTEMIS_THROUGHPUT_QUEUE,
        containerFactory = "jmsListenerContainerFactory"
    )
    fun listen(message: TextMessage) {
        try {
            val event = objectMapper.readValue(message.text, OrderEvent::class.java)
            tracker.recordLatency(event.benchmarkRunId, event.producedAt)
            message.acknowledge()
        } catch (e: Exception) {
            log.error("Error processing Artemis throughput message: {}", e.message, e)
            tracker.recordError("unknown")
        }
    }
}
