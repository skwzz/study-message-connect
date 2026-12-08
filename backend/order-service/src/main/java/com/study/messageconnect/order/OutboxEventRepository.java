package com.study.messageconnect.order;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import java.util.List;

public interface OutboxEventRepository extends JpaRepository<OutboxEventEntity, Long> {
    @Query(value = """
            SELECT * FROM order_svc.outbox_events
            WHERE status = 'PENDING' ORDER BY id ASC LIMIT 50 FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEventEntity> lockPendingBatch();

    List<OutboxEventEntity> findTop50ByOrderByIdDesc();

    long countByStatus(OutboxEventEntity.Status status);
}
