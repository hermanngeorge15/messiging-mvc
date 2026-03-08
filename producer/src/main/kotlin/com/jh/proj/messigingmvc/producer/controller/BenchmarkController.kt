package com.jh.proj.messigingmvc.producer.controller

import com.jh.proj.messigingmvc.common.model.BenchmarkResult
import com.jh.proj.messigingmvc.producer.service.BenchmarkOrchestratorService
import org.springframework.beans.factory.annotation.Value
import org.springframework.core.ParameterizedTypeReference
import org.springframework.http.HttpMethod
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.client.RestTemplate

@RestController
@RequestMapping("/api/benchmark")
class BenchmarkController(
    private val benchmarkOrchestratorService: BenchmarkOrchestratorService,
    private val restTemplate: RestTemplate,
    @Value("\${benchmark.consumer-url:http://localhost:8081}")
    private val consumerUrl: String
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
    ): Any {
        val url = buildString {
            append("$consumerUrl/api/benchmark/results")
            val params = mutableListOf<String>()
            if (scenario != null) params.add("scenario=$scenario")
            if (broker != null) params.add("broker=$broker")
            if (params.isNotEmpty()) append("?${params.joinToString("&")}")
        }
        return restTemplate.exchange(
            url,
            HttpMethod.GET,
            null,
            object : ParameterizedTypeReference<List<Map<String, Any?>>>() {}
        ).body ?: emptyList<Map<String, Any?>>()
    }
}
