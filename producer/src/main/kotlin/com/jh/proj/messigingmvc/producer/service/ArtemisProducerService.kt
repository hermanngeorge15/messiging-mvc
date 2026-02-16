package com.jh.proj.messigingmvc.producer.service

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.model.OrderEvent
import org.slf4j.LoggerFactory
import org.springframework.jms.core.JmsTemplate
import org.springframework.stereotype.Service

@Service
class ArtemisProducerService(
    private val jmsTemplate: JmsTemplate,
    private val objectMapper: ObjectMapper
) {

    private val log = LoggerFactory.getLogger(ArtemisProducerService::class.java)

    fun send(queue: String, event: OrderEvent) {
        val json = objectMapper.writeValueAsString(event)
        jmsTemplate.send(queue) { session ->
            session.createTextMessage(json).apply {
                setStringProperty("JMSXGroupID", event.customerId)
            }
        }
    }
}
