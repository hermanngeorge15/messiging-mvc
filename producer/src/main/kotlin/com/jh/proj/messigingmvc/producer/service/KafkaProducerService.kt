package com.jh.proj.messigingmvc.producer.service

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.model.OrderEvent
import org.slf4j.LoggerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Service

@Service
class KafkaProducerService(
    private val kafkaTemplate: KafkaTemplate<String, String>,
    private val objectMapper: ObjectMapper
) {

    private val log = LoggerFactory.getLogger(KafkaProducerService::class.java)

    fun send(topic: String, event: OrderEvent) {
        val json = objectMapper.writeValueAsString(event)
        kafkaTemplate.send(topic, event.customerId, json).get()
    }
}
