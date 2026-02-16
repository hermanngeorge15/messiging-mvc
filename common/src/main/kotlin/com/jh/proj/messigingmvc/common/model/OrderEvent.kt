package com.jh.proj.messigingmvc.common.model

import java.math.BigDecimal
import java.util.UUID

data class OrderEvent(
    val eventId: String = UUID.randomUUID().toString(),
    val orderId: String = UUID.randomUUID().toString(),
    val customerId: String,
    val totalAmount: BigDecimal,
    val eventType: String = "ORDER_CREATED",
    val producedAt: Long = System.currentTimeMillis(),
    val sequenceNumber: Long = 0,
    val benchmarkRunId: String = ""
)
