package com.jh.proj.messigingmvc.producer.config

import com.jh.proj.messigingmvc.common.config.MessagingConstants
import org.springframework.amqp.core.DirectExchange
import org.springframework.amqp.core.FanoutExchange
import org.springframework.amqp.core.TopicExchange
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@Configuration
class RabbitExchangeConfig {

    @Bean
    fun throughputExchange(): DirectExchange {
        return DirectExchange(MessagingConstants.RABBIT_THROUGHPUT_EXCHANGE)
    }

    @Bean
    fun pipelineExchange(): DirectExchange {
        return DirectExchange(MessagingConstants.RABBIT_PIPELINE_EXCHANGE)
    }

    @Bean
    fun orderingExchange(): DirectExchange {
        return DirectExchange(MessagingConstants.RABBIT_ORDERING_EXCHANGE)
    }

    @Bean
    fun fanoutExchange(): FanoutExchange {
        return FanoutExchange(MessagingConstants.RABBIT_FANOUT_EXCHANGE)
    }

    @Bean
    fun routingExchange(): TopicExchange {
        return TopicExchange(MessagingConstants.RABBIT_ROUTING_EXCHANGE)
    }
}
