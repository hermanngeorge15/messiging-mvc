package com.jh.proj.messigingmvc.common.util

import com.jh.proj.messigingmvc.common.model.OrderEvent
import java.math.BigDecimal
import java.math.RoundingMode
import java.util.UUID
import kotlin.random.Random

object MessageGenerator {

    private val eventTypes = listOf("ORDER_CREATED", "ORDER_UPDATED", "ORDER_SHIPPED", "ORDER_DELIVERED")

    fun generateBatch(count: Int, runId: String): List<OrderEvent> {
        return (1..count).map { i ->
            OrderEvent(
                eventId = UUID.randomUUID().toString(),
                orderId = UUID.randomUUID().toString(),
                customerId = "customer-${Random.nextInt(1, 1001)}",
                totalAmount = BigDecimal(Random.nextDouble(10.0, 5000.0)).setScale(2, RoundingMode.HALF_UP),
                eventType = eventTypes[Random.nextInt(eventTypes.size)],
                producedAt = System.currentTimeMillis(),
                sequenceNumber = i.toLong(),
                benchmarkRunId = runId
            )
        }
    }

    fun generateOrderedBatch(customerCount: Int, eventsPerCustomer: Int, runId: String): List<OrderEvent> {
        val events = mutableListOf<OrderEvent>()
        for (c in 1..customerCount) {
            val customerId = "customer-$c"
            for (seq in 1..eventsPerCustomer) {
                events.add(
                    OrderEvent(
                        eventId = UUID.randomUUID().toString(),
                        orderId = UUID.randomUUID().toString(),
                        customerId = customerId,
                        totalAmount = BigDecimal(Random.nextDouble(10.0, 5000.0)).setScale(2, RoundingMode.HALF_UP),
                        eventType = eventTypes[Random.nextInt(eventTypes.size)],
                        producedAt = System.currentTimeMillis(),
                        sequenceNumber = seq.toLong(),
                        benchmarkRunId = runId
                    )
                )
            }
        }
        return events
    }
}
