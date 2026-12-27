package com.ecommerce.orderservice.repository;

import com.ecommerce.orderservice.entity.OutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, java.util.UUID> {

    List<OutboxEvent> findTop100ByPublishedFalseOrderByCreatedAtAsc();
}
