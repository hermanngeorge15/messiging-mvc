package com.jh.proj.messigingmvc.consumer.controller

import com.jh.proj.messigingmvc.common.model.BenchmarkResult
import com.jh.proj.messigingmvc.common.model.BenchmarkStatus
import com.jh.proj.messigingmvc.consumer.repository.BenchmarkResultEntity
import com.jh.proj.messigingmvc.consumer.repository.BenchmarkResultRepository
import com.jh.proj.messigingmvc.consumer.tracking.BenchmarkTracker
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController

@RestController
@RequestMapping("/api/benchmark")
class BenchmarkStatusController(
    private val tracker: BenchmarkTracker,
    private val resultRepository: BenchmarkResultRepository
) {

    @GetMapping("/status/{runId}")
    fun getStatus(@PathVariable runId: String): BenchmarkStatus {
        return tracker.getStatus(runId)
    }

    @PostMapping("/results")
    fun saveResult(@RequestBody result: BenchmarkResult): BenchmarkResult {
        val entity = BenchmarkResultEntity(
            brokerType = result.brokerType,
            scenario = result.scenario,
            messageCount = result.messageCount,
            durationMs = result.durationMs,
            throughputMps = result.throughputMps,
            avgLatencyMs = result.avgLatencyMs,
            p50LatencyMs = result.p50LatencyMs,
            p95LatencyMs = result.p95LatencyMs,
            p99LatencyMs = result.p99LatencyMs,
            errorCount = result.errorCount,
            metadata = "{}"
        )
        resultRepository.save(entity)
        return result
    }

    @GetMapping("/results")
    fun getResults(
        @RequestParam(required = false) scenario: String?,
        @RequestParam(required = false) broker: String?
    ): List<BenchmarkResultEntity> {
        if (scenario != null && broker != null) {
            return resultRepository.findByScenarioAndBrokerType(scenario, broker)
        }
        return resultRepository.findAll()
    }

    @PostMapping("/reset")
    fun reset(): Map<String, String> {
        tracker.reset()
        return mapOf("status" to "reset")
    }
}
