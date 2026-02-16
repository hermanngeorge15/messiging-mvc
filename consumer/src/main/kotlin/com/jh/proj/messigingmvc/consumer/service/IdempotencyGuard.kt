package com.jh.proj.messigingmvc.consumer.service

import org.springframework.data.redis.core.StringRedisTemplate
import org.springframework.stereotype.Service
import java.time.Duration

@Service
class IdempotencyGuard(
    private val redisTemplate: StringRedisTemplate
) {

    fun check(eventId: String): Boolean {
        return redisTemplate.opsForValue()
            .setIfAbsent("idem:$eventId", "1", Duration.ofHours(1)) ?: false
    }
}
