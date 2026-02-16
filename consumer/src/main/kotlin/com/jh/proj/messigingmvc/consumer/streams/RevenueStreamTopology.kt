package com.jh.proj.messigingmvc.consumer.streams

import tools.jackson.databind.ObjectMapper
import com.jh.proj.messigingmvc.common.config.MessagingConstants
import com.jh.proj.messigingmvc.common.model.OrderEvent
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.common.utils.Bytes
import org.apache.kafka.streams.StreamsConfig
import org.apache.kafka.streams.kstream.KStream
import org.apache.kafka.streams.kstream.Materialized
import org.apache.kafka.streams.kstream.TimeWindows
import org.apache.kafka.streams.state.WindowStore
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.annotation.EnableKafkaStreams
import org.springframework.kafka.annotation.KafkaStreamsDefaultConfiguration
import org.springframework.kafka.config.KafkaStreamsConfiguration
import org.springframework.kafka.config.StreamsBuilderFactoryBean
import java.time.Duration

@Configuration
@EnableKafkaStreams
class RevenueStreamTopology {

    private val log = LoggerFactory.getLogger(RevenueStreamTopology::class.java)

    @Bean(name = [KafkaStreamsDefaultConfiguration.DEFAULT_STREAMS_CONFIG_BEAN_NAME])
    fun kStreamsConfig(@Value("\${spring.kafka.bootstrap-servers}") bootstrapServers: String): KafkaStreamsConfiguration {
        val props = mapOf(
            StreamsConfig.APPLICATION_ID_CONFIG to "mvc-revenue-streams",
            StreamsConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers,
            StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG to Serdes.StringSerde::class.java,
            StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG to Serdes.StringSerde::class.java,
            StreamsConfig.STATE_DIR_CONFIG to "/tmp/kafka-streams/mvc"
        )
        return KafkaStreamsConfiguration(props)
    }

    @Bean
    fun revenueStream(builder: org.apache.kafka.streams.StreamsBuilder, objectMapper: ObjectMapper): KStream<String, String> {
        val stream = builder.stream<String, String>(MessagingConstants.KAFKA_STREAMS_INPUT_TOPIC)

        stream
            .mapValues { json ->
                try {
                    val event = objectMapper.readValue(json, OrderEvent::class.java)
                    event.totalAmount.toPlainString()
                } catch (e: Exception) {
                    log.error("Error parsing event in stream: {}", e.message, e)
                    "0.0"
                }
            }
            .groupByKey()
            .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(5)))
            .aggregate(
                { "0.0" },
                { _, value, aggregate -> (aggregate.toDouble() + value.toDouble()).toString() },
                Materialized.`as`<String, String, WindowStore<Bytes, ByteArray>>(MessagingConstants.KAFKA_STREAMS_STORE_NAME)
                    .withKeySerde(Serdes.String())
                    .withValueSerde(Serdes.String())
            )

        return stream
    }
}
