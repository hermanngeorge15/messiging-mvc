package com.jh.proj.messigingmvc.consumer.listener.pulsar

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.model.OrderEvent
import com.jh.proj.messigingmvc.consumer.tracking.BenchmarkTracker
import org.slf4j.LoggerFactory
import org.springframework.messaging.handler.annotation.Payload
import org.springframework.pulsar.annotation.PulsarListener
import org.springframework.stereotype.Component

@Component
class PulsarThroughputListener(
    private val objectMapper: ObjectMapper,
    private val tracker: BenchmarkTracker
) {

    private val log = LoggerFactory.getLogger(PulsarThroughputListener::class.java)

    @PulsarListener(
        topics = [MessagingConstants.PULSAR_THROUGHPUT_TOPIC],
        subscriptionName = "mvc-throughput-sub"
    )
    fun listen(@Payload json: String) {
        try {
            val event = objectMapper.readValue(json, OrderEvent::class.java)
            tracker.recordLatency(event.benchmarkRunId, event.producedAt)
        } catch (e: Exception) {
            log.error("Error processing Pulsar throughput message: {}", e.message, e)
            tracker.recordError("unknown")
        }
    }
}
