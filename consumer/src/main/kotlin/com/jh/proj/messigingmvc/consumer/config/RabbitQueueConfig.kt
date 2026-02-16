package com.jh.proj.messigingmvc.consumer.config

import com.jh.proj.messigingmvc.common.config.MessagingConstants
import org.springframework.amqp.core.Binding
import org.springframework.amqp.core.BindingBuilder
import org.springframework.amqp.core.DirectExchange
import org.springframework.amqp.core.Queue
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@Configuration
class RabbitQueueConfig {

    // --- Throughput ---

    @Bean
    fun throughputExchange(): DirectExchange {
        return DirectExchange(MessagingConstants.RABBIT_THROUGHPUT_EXCHANGE)
    }

    @Bean
    fun throughputQueue(): Queue {
        return Queue(MessagingConstants.RABBIT_THROUGHPUT_QUEUE, true)
    }

    @Bean
    fun throughputBinding(throughputQueue: Queue, throughputExchange: DirectExchange): Binding {
        return BindingBuilder
            .bind(throughputQueue)
            .to(throughputExchange)
            .with(MessagingConstants.RABBIT_THROUGHPUT_ROUTING_KEY)
    }

    // --- Pipeline ---

    @Bean
    fun pipelineExchange(): DirectExchange {
        return DirectExchange(MessagingConstants.RABBIT_PIPELINE_EXCHANGE)
    }

    @Bean
    fun pipelineQueue(): Queue {
        return Queue(MessagingConstants.RABBIT_PIPELINE_QUEUE, true)
    }

    @Bean
    fun pipelineBinding(pipelineQueue: Queue, pipelineExchange: DirectExchange): Binding {
        return BindingBuilder
            .bind(pipelineQueue)
            .to(pipelineExchange)
            .with(MessagingConstants.RABBIT_PIPELINE_ROUTING_KEY)
    }

    // --- Ordering ---

    @Bean
    fun orderingExchange(): DirectExchange {
        return DirectExchange(MessagingConstants.RABBIT_ORDERING_EXCHANGE)
    }

    @Bean
    fun orderingQueue(): Queue {
        return Queue(MessagingConstants.RABBIT_ORDERING_QUEUE, true)
    }

    @Bean
    fun orderingBinding(orderingQueue: Queue, orderingExchange: DirectExchange): Binding {
        return BindingBuilder
            .bind(orderingQueue)
            .to(orderingExchange)
            .with(MessagingConstants.RABBIT_ORDERING_ROUTING_KEY)
    }
}
