package com.jh.proj.messigingmvc.consumer.controller

import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController

@RestController
@RequestMapping("/api/manual-revenue")
class ManualRevenueQueryController(
    private val jdbcTemplate: JdbcTemplate
) {

    @GetMapping("/{customerId}")
    fun getRevenue(@PathVariable customerId: String): Map<String, Any> {
        val rows = jdbcTemplate.queryForList(
            "SELECT date_trunc('hour', created_at) as window, SUM(total_amount) as revenue FROM order_events_raw WHERE customer_id = ? GROUP BY window ORDER BY window",
            customerId
        )
        return mapOf("customerId" to customerId, "windows" to rows)
    }
}
