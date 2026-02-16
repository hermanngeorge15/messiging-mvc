package com.jh.proj.messigingmvc.producer.service

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.model.OrderEvent
import org.slf4j.LoggerFactory
import org.springframework.pulsar.core.PulsarTemplate
import org.springframework.stereotype.Service

@Service
class PulsarProducerService(
    private val pulsarTemplate: PulsarTemplate<String>,
    private val objectMapper: ObjectMapper
) {

    private val log = LoggerFactory.getLogger(PulsarProducerService::class.java)

    fun send(topic: String, event: OrderEvent) {
        val json = objectMapper.writeValueAsString(event)
        pulsarTemplate.send(topic, json)
    }
}
