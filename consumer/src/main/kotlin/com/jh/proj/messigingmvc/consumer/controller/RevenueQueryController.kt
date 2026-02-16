package com.jh.proj.messigingmvc.consumer.controller

import com.jh.proj.messigingmvc.common.config.MessagingConstants
import org.apache.kafka.streams.StoreQueryParameters
import org.apache.kafka.streams.state.QueryableStoreTypes
import org.springframework.kafka.config.StreamsBuilderFactoryBean
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController
import java.time.Duration
import java.time.Instant

@RestController
@RequestMapping("/api/revenue")
class RevenueQueryController(
    private val streamsBuilderFactoryBean: StreamsBuilderFactoryBean
) {

    @GetMapping("/{customerId}")
    fun getRevenue(@PathVariable customerId: String): Map<String, Any> {
        val store = streamsBuilderFactoryBean.kafkaStreams?.store(
            StoreQueryParameters.fromNameAndType(
                MessagingConstants.KAFKA_STREAMS_STORE_NAME,
                QueryableStoreTypes.windowStore<String, String>()
            )
        )

        val results = mutableListOf<Map<String, Any>>()
        store?.fetch(customerId, Instant.now().minus(Duration.ofHours(24)), Instant.now())?.use { iter ->
            iter.forEach { kv ->
                results.add(mapOf("window" to kv.key.toString(), "revenue" to kv.value))
            }
        }

        return mapOf("customerId" to customerId, "windows" to results)
    }
}
