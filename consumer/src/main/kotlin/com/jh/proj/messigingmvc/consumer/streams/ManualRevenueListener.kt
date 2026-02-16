package com.jh.proj.messigingmvc.consumer.streams

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.model.OrderEvent
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.support.Acknowledgment
import org.springframework.stereotype.Component

@Component
class ManualRevenueListener(
    private val objectMapper: ObjectMapper,
    private val jdbcTemplate: JdbcTemplate
) {

    private val log = LoggerFactory.getLogger(ManualRevenueListener::class.java)

    @KafkaListener(
        topics = [MessagingConstants.KAFKA_STREAMS_INPUT_TOPIC],
        groupId = "mvc-manual-revenue-group",
        containerFactory = "kafkaListenerContainerFactory"
    )
    fun listen(record: ConsumerRecord<String, String>, ack: Acknowledgment) {
        try {
            val event = objectMapper.readValue(record.value(), OrderEvent::class.java)
            jdbcTemplate.update(
                "INSERT INTO order_events_raw (event_id, customer_id, total_amount, event_type, produced_at, created_at) VALUES (?, ?, ?, ?, ?, NOW()) ON CONFLICT (event_id) DO NOTHING",
                event.eventId,
                event.customerId,
                event.totalAmount,
                event.eventType,
                java.sql.Timestamp(event.producedAt)
            )
            ack.acknowledge()
        } catch (e: Exception) {
            log.error("Error processing manual revenue message: {}", e.message, e)
        }
    }
}
