package com.study.messageconnect.observatory;

import java.util.List;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

public interface AnomalyRepository extends JpaRepository<AnomalyEntity, Long> {
    List<AnomalyEntity> findAllByOrderByDetectedAtDescIdDesc(Pageable page);

    List<AnomalyEntity> findByTraceIdOrOrderIdOrderByDetectedAtAscIdAsc(String traceId, String orderId);
}
