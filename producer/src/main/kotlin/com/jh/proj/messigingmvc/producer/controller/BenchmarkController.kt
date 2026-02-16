package com.jh.proj.messigingmvc.producer.controller

import com.jh.proj.messigingmvc.common.model.BenchmarkResult
import com.jh.proj.messigingmvc.producer.service.BenchmarkOrchestratorService
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController

@RestController
@RequestMapping("/api/benchmark")
class BenchmarkController(
    private val benchmarkOrchestratorService: BenchmarkOrchestratorService
) {

    @PostMapping("/{scenario}/{broker}")
    fun runBenchmark(
        @PathVariable scenario: String,
        @PathVariable broker: String,
        @RequestParam(defaultValue = "10000") messageCount: Int,
        @RequestParam(defaultValue = "10") concurrency: Int,
        @RequestParam(defaultValue = "60000") timeoutMs: Long
    ): BenchmarkResult {
        return benchmarkOrchestratorService.runBenchmark(
            scenario = scenario,
            broker = broker,
            messageCount = messageCount,
            concurrency = concurrency,
            timeoutMs = timeoutMs
        )
    }

    @GetMapping("/results")
    fun getResults(
        @RequestParam(required = false) scenario: String?,
        @RequestParam(required = false) broker: String?
    ): List<BenchmarkResult> {
        return emptyList()
    }
}
