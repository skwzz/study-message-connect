package com.study.messageconnect.inventory;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEventEntity, UUID> {
    @Modifying
    @Query(value = """
            INSERT INTO inventory_svc.processed_events (event_id, consumer_group, processed_at)
            VALUES (:eventId, :consumerGroup, :processedAt)
            ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    int claim(UUID eventId, String consumerGroup, Instant processedAt);

    List<ProcessedEventEntity> findTop50ByOrderByProcessedAtDescEventIdDesc();
}

