package com.jh.proj.messigingmvc.common.model

data class BenchmarkStatus(
    val runId: String,
    val consumedCount: Int,
    val errorCount: Int,
    val avgLatencyMs: Double?,
    val p50LatencyMs: Double?,
    val p95LatencyMs: Double?,
    val p99LatencyMs: Double?
)
