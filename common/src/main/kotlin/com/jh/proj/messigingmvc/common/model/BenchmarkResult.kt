package com.jh.proj.messigingmvc.common.model

import java.time.Instant
import java.util.UUID

data class BenchmarkResult(
    val id: String = UUID.randomUUID().toString(),
    val brokerType: String,
    val scenario: String,
    val messageCount: Int,
    val durationMs: Long,
    val throughputMps: Double,
    val avgLatencyMs: Double? = null,
    val p50LatencyMs: Double? = null,
    val p95LatencyMs: Double? = null,
    val p99LatencyMs: Double? = null,
    val errorCount: Int = 0,
    val metadata: Map<String, Any> = emptyMap(),
    val createdAt: Instant = Instant.now()
)
