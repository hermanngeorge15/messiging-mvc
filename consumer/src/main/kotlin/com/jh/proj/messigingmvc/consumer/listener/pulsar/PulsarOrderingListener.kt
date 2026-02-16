package com.jh.proj.messigingmvc.consumer.listener.pulsar

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.model.OrderEvent
import com.jh.proj.messigingmvc.consumer.tracking.BenchmarkTracker
import com.jh.proj.messigingmvc.consumer.tracking.OrderingTracker
import org.slf4j.LoggerFactory
import org.springframework.messaging.handler.annotation.Payload
import org.springframework.pulsar.annotation.PulsarListener
import org.springframework.stereotype.Component

@Component
class PulsarOrderingListener(
    private val objectMapper: ObjectMapper,
    private val tracker: BenchmarkTracker,
    private val orderingTracker: OrderingTracker
) {

    private val log = LoggerFactory.getLogger(PulsarOrderingListener::class.java)

    @PulsarListener(
        topics = [MessagingConstants.PULSAR_ORDERING_TOPIC],
        subscriptionName = "mvc-ordering-sub"
    )
    fun listen(@Payload json: String) {
        try {
            val event = objectMapper.readValue(json, OrderEvent::class.java)
            orderingTracker.recordSequence(event.benchmarkRunId, event.customerId, event.sequenceNumber)
            tracker.recordLatency(event.benchmarkRunId, event.producedAt)
        } catch (e: Exception) {
            log.error("Error processing Pulsar ordering message: {}", e.message, e)
            tracker.recordError("unknown")
        }
    }
}
