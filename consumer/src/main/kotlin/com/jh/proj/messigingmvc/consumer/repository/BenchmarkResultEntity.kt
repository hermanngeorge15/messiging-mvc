package com.jh.proj.messigingmvc.consumer.repository

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table
import java.time.Instant
import java.util.UUID

@Entity
@Table(name = "benchmark_results")
class BenchmarkResultEntity(

    @Id
    @GeneratedValue(strategy = GenerationType.AUTO)
    @Column(columnDefinition = "uuid")
    var id: UUID? = null,

    @Column(name = "broker_type", nullable = false)
    var brokerType: String = "",

    @Column(nullable = false)
    var scenario: String = "",

    @Column(name = "message_count", nullable = false)
    var messageCount: Int = 0,

    @Column(name = "duration_ms", nullable = false)
    var durationMs: Long = 0,

    @Column(name = "throughput_mps", nullable = false)
    var throughputMps: Double = 0.0,

    @Column(name = "avg_latency_ms")
    var avgLatencyMs: Double? = null,

    @Column(name = "p50_latency_ms")
    var p50LatencyMs: Double? = null,

    @Column(name = "p95_latency_ms")
    var p95LatencyMs: Double? = null,

    @Column(name = "p99_latency_ms")
    var p99LatencyMs: Double? = null,

    @Column(name = "error_count", nullable = false)
    var errorCount: Int = 0,

    @Column(columnDefinition = "jsonb")
    var metadata: String = "{}",

    @Column(name = "created_at", nullable = false)
    var createdAt: Instant = Instant.now()
)
