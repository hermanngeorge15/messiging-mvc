package com.jh.proj.messigingmvc.consumer.config

import com.jh.proj.messigingmvc.common.config.MessagingConstants
import org.springframework.amqp.core.Binding
import org.springframework.amqp.core.BindingBuilder
import org.springframework.amqp.core.FanoutExchange
import org.springframework.amqp.core.Queue
import org.springframework.amqp.core.TopicExchange
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@Configuration
class RabbitFanoutConfig {

    // --- Fanout Exchange ---

    @Bean
    fun fanoutExchange(): FanoutExchange {
        return FanoutExchange(MessagingConstants.RABBIT_FANOUT_EXCHANGE)
    }

    @Bean
    fun fanoutQueueA(): Queue {
        return Queue(MessagingConstants.RABBIT_FANOUT_QUEUE_A, true)
    }

    @Bean
    fun fanoutQueueB(): Queue {
        return Queue(MessagingConstants.RABBIT_FANOUT_QUEUE_B, true)
    }

    @Bean
    fun fanoutQueueC(): Queue {
        return Queue(MessagingConstants.RABBIT_FANOUT_QUEUE_C, true)
    }

    @Bean
    fun fanoutBindingA(fanoutQueueA: Queue, fanoutExchange: FanoutExchange): Binding {
        return BindingBuilder.bind(fanoutQueueA).to(fanoutExchange)
    }

    @Bean
    fun fanoutBindingB(fanoutQueueB: Queue, fanoutExchange: FanoutExchange): Binding {
        return BindingBuilder.bind(fanoutQueueB).to(fanoutExchange)
    }

    @Bean
    fun fanoutBindingC(fanoutQueueC: Queue, fanoutExchange: FanoutExchange): Binding {
        return BindingBuilder.bind(fanoutQueueC).to(fanoutExchange)
    }

    // --- Routing (Topic) Exchange ---

    @Bean
    fun routingExchange(): TopicExchange {
        return TopicExchange(MessagingConstants.RABBIT_ROUTING_EXCHANGE)
    }

    @Bean
    fun routingQueuePayment(): Queue {
        return Queue(MessagingConstants.RABBIT_ROUTING_QUEUE_PAYMENT, true)
    }

    @Bean
    fun routingQueueAll(): Queue {
        return Queue(MessagingConstants.RABBIT_ROUTING_QUEUE_ALL, true)
    }

    @Bean
    fun routingQueueFailed(): Queue {
        return Queue(MessagingConstants.RABBIT_ROUTING_QUEUE_FAILED, true)
    }

    @Bean
    fun routingBindingPayment(routingQueuePayment: Queue, routingExchange: TopicExchange): Binding {
        return BindingBuilder.bind(routingQueuePayment).to(routingExchange).with("order.payment.*")
    }

    @Bean
    fun routingBindingAll(routingQueueAll: Queue, routingExchange: TopicExchange): Binding {
        return BindingBuilder.bind(routingQueueAll).to(routingExchange).with("order.#")
    }

    @Bean
    fun routingBindingFailed(routingQueueFailed: Queue, routingExchange: TopicExchange): Binding {
        return BindingBuilder.bind(routingQueueFailed).to(routingExchange).with("*.*.failed")
    }
}
