package com.jh.proj.messigingmvc.consumer.listener.kafka

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.model.OrderEvent
import com.jh.proj.messigingmvc.consumer.tracking.BenchmarkTracker
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.support.Acknowledgment
import org.springframework.stereotype.Component

@Component
class KafkaFanoutListenerB(
    private val objectMapper: ObjectMapper,
    private val tracker: BenchmarkTracker
) {

    private val log = LoggerFactory.getLogger(KafkaFanoutListenerB::class.java)

    @KafkaListener(
        topics = [MessagingConstants.KAFKA_FANOUT_TOPIC],
        groupId = "mvc-fanout-b",
        containerFactory = "kafkaListenerContainerFactory"
    )
    fun listen(record: ConsumerRecord<String, String>, ack: Acknowledgment) {
        try {
            val event = objectMapper.readValue(record.value(), OrderEvent::class.java)
            tracker.recordLatency("${event.benchmarkRunId}-fanout-b", event.producedAt)
            ack.acknowledge()
        } catch (e: Exception) {
            log.error("Error processing Kafka fanout-b message: {}", e.message, e)
            tracker.recordError("${record.key() ?: "unknown"}-fanout-b")
        }
    }
}
