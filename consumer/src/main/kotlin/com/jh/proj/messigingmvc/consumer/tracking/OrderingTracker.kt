package com.jh.proj.messigingmvc.consumer.tracking

import org.springframework.stereotype.Component
import java.util.concurrent.ConcurrentHashMap

@Component
class OrderingTracker {

    private val sequences = ConcurrentHashMap<String, ConcurrentHashMap<String, MutableList<Long>>>()

    fun recordSequence(runId: String, customerId: String, sequenceNumber: Long) {
        val customerMap = sequences.computeIfAbsent(runId) { ConcurrentHashMap() }
        val sequenceList = customerMap.computeIfAbsent(customerId) { mutableListOf() }
        synchronized(sequenceList) {
            sequenceList.add(sequenceNumber)
        }
    }

    fun getOrderingAccuracy(runId: String): Double {
        val customerMap = sequences[runId] ?: return 0.0
        if (customerMap.isEmpty()) return 0.0

        var totalCustomers = 0
        var orderedCustomers = 0

        customerMap.forEach { (_, sequenceList) ->
            totalCustomers++
            val isOrdered = synchronized(sequenceList) {
                sequenceList.zipWithNext().all { (a, b) -> a <= b }
            }
            if (isOrdered) orderedCustomers++
        }

        return if (totalCustomers == 0) 0.0 else orderedCustomers.toDouble() / totalCustomers.toDouble()
    }

    fun reset() {
        sequences.clear()
    }
}
