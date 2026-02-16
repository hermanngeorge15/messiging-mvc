package com.jh.proj.messigingmvc.consumer.tracking

import com.jh.proj.messigingmvc.common.model.BenchmarkStatus
import com.jh.proj.messigingmvc.common.util.LatencyCalculator
import org.springframework.stereotype.Component
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger

@Component
class BenchmarkTracker {

    private val runs = ConcurrentHashMap<String, RunData>()

    data class RunData(
        val latencies: ConcurrentLinkedQueue<Long> = ConcurrentLinkedQueue(),
        val consumedCount: AtomicInteger = AtomicInteger(0),
        val errorCount: AtomicInteger = AtomicInteger(0)
    )

    fun recordLatency(runId: String, producedAt: Long) {
        val runData = runs.computeIfAbsent(runId) { RunData() }
        val latency = System.currentTimeMillis() - producedAt
        runData.latencies.add(latency)
        runData.consumedCount.incrementAndGet()
    }

    fun recordError(runId: String) {
        val runData = runs.computeIfAbsent(runId) { RunData() }
        runData.errorCount.incrementAndGet()
    }

    fun getStatus(runId: String): BenchmarkStatus {
        val runData = runs[runId]
            ?: return BenchmarkStatus(
                runId = runId,
                consumedCount = 0,
                errorCount = 0,
                avgLatencyMs = null,
                p50LatencyMs = null,
                p95LatencyMs = null,
                p99LatencyMs = null
            )

        val stats = LatencyCalculator.calculate(runData.latencies.toList())

        return BenchmarkStatus(
            runId = runId,
            consumedCount = runData.consumedCount.get(),
            errorCount = runData.errorCount.get(),
            avgLatencyMs = stats?.avg,
            p50LatencyMs = stats?.p50,
            p95LatencyMs = stats?.p95,
            p99LatencyMs = stats?.p99
        )
    }

    fun reset() {
        runs.clear()
    }
}
