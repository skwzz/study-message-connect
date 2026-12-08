package com.study.messageconnect.observatory;

import java.util.List;
import java.util.Optional;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ObservedEventRepository extends JpaRepository<ObservedEventEntity, Long> {
    boolean existsByTopicAndPartitionNumAndOffsetNum(String topic, int partition, long offset);

    boolean existsByOrderId(String orderId);

    Optional<ObservedEventEntity> findFirstByEventIdOrderByObservedAtAscIdAsc(String eventId);

    List<ObservedEventEntity> findAllByOrderByObservedAtDescIdDesc(Pageable page);

    List<ObservedEventEntity> findByTraceIdOrOrderIdOrderByObservedAtAscIdAsc(String traceId, String orderId);
}
