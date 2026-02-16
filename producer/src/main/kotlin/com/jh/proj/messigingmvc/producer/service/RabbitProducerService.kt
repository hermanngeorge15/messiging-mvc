package com.jh.proj.messigingmvc.producer.service

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.model.OrderEvent
import org.slf4j.LoggerFactory
import org.springframework.amqp.core.Message
import org.springframework.amqp.core.MessageProperties
import org.springframework.amqp.rabbit.core.RabbitTemplate
import org.springframework.stereotype.Service

@Service
class RabbitProducerService(
    private val rabbitTemplate: RabbitTemplate,
    private val objectMapper: ObjectMapper
) {

    private val log = LoggerFactory.getLogger(RabbitProducerService::class.java)

    fun send(exchange: String, routingKey: String, event: OrderEvent) {
        val json = objectMapper.writeValueAsString(event)
        val properties = MessageProperties().apply {
            contentType = "application/json"
        }
        val message = Message(json.toByteArray(Charsets.UTF_8), properties)
        rabbitTemplate.send(exchange, routingKey, message)
    }
}
