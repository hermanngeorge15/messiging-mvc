package com.jh.proj.messigingmvc.consumer.controller

import com.jh.proj.messigingmvc.common.model.BenchmarkStatus
import com.jh.proj.messigingmvc.consumer.tracking.BenchmarkTracker
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController

@RestController
@RequestMapping("/api/benchmark")
class BenchmarkStatusController(
    private val tracker: BenchmarkTracker
) {

    @GetMapping("/status/{runId}")
    fun getStatus(@PathVariable runId: String): BenchmarkStatus {
        return tracker.getStatus(runId)
    }

    @PostMapping("/reset")
    fun reset(): Map<String, String> {
        tracker.reset()
        return mapOf("status" to "reset")
    }
}
