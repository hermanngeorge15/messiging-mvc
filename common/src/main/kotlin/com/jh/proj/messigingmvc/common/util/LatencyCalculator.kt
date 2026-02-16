package com.jh.proj.messigingmvc.common.util

object LatencyCalculator {

    data class LatencyStats(
        val avg: Double,
        val p50: Double,
        val p95: Double,
        val p99: Double
    )

    fun calculate(latencies: List<Long>): LatencyStats? {
        if (latencies.isEmpty()) return null
        val sorted = latencies.sorted()
        return LatencyStats(
            avg = sorted.average(),
            p50 = percentile(sorted, 50.0),
            p95 = percentile(sorted, 95.0),
            p99 = percentile(sorted, 99.0)
        )
    }

    private fun percentile(sorted: List<Long>, percentile: Double): Double {
        if (sorted.isEmpty()) return 0.0
        val index = (percentile / 100.0 * (sorted.size - 1))
        val lower = index.toInt()
        val upper = (lower + 1).coerceAtMost(sorted.size - 1)
        val fraction = index - lower
        return sorted[lower] + fraction * (sorted[upper] - sorted[lower])
    }
}
