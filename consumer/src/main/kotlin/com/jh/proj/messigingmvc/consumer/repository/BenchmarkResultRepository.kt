package com.jh.proj.messigingmvc.consumer.repository

import org.springframework.data.jpa.repository.JpaRepository
import java.util.UUID

interface BenchmarkResultRepository : JpaRepository<BenchmarkResultEntity, UUID> {

    fun findByScenarioAndBrokerType(scenario: String, brokerType: String): List<BenchmarkResultEntity>
}
