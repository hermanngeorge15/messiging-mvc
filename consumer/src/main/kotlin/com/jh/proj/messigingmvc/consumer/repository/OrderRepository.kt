package com.jh.proj.messigingmvc.consumer.repository

import org.springframework.data.jpa.repository.JpaRepository
import java.util.UUID

interface OrderRepository : JpaRepository<OrderEventEntity, UUID>
