package com.study.messageconnect.order;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.UUID;

public interface OrderProcessedEventRepository extends JpaRepository<OrderProcessedEventEntity, UUID> {
    @Modifying
    @Query(value = """
            INSERT INTO order_svc.processed_events (event_id, consumer_group, processed_at)
            VALUES (:eventId, :consumerGroup, CURRENT_TIMESTAMP)
            ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    int claim(@Param("eventId") UUID eventId, @Param("consumerGroup") String consumerGroup);
}
