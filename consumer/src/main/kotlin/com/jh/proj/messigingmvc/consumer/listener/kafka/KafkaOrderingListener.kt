package com.jh.proj.messigingmvc.consumer.listener.kafka

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.model.OrderEvent
import com.jh.proj.messigingmvc.consumer.tracking.BenchmarkTracker
import com.jh.proj.messigingmvc.consumer.tracking.OrderingTracker
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.support.Acknowledgment
import org.springframework.stereotype.Component

@Component
class KafkaOrderingListener(
    private val objectMapper: ObjectMapper,
    private val tracker: BenchmarkTracker,
    private val orderingTracker: OrderingTracker
) {

    private val log = LoggerFactory.getLogger(KafkaOrderingListener::class.java)

    @KafkaListener(
        topics = [MessagingConstants.KAFKA_ORDERING_TOPIC],
        groupId = "mvc-ordering-group",
        concurrency = "3",
        containerFactory = "kafkaListenerContainerFactory"
    )
    fun listen(record: ConsumerRecord<String, String>, ack: Acknowledgment) {
        try {
            val event = objectMapper.readValue(record.value(), OrderEvent::class.java)
            orderingTracker.recordSequence(event.benchmarkRunId, event.customerId, event.sequenceNumber)
            tracker.recordLatency(event.benchmarkRunId, event.producedAt)
            ack.acknowledge()
        } catch (e: Exception) {
            log.error("Error processing Kafka ordering message: {}", e.message, e)
            tracker.recordError(record.key() ?: "unknown")
        }
    }
}
