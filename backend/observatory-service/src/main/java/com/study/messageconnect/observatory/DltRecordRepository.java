package com.study.messageconnect.observatory;

import jakarta.persistence.LockModeType;
import java.util.List;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;

public interface DltRecordRepository extends JpaRepository<DltRecordEntity, Long> {
    boolean existsByDltTopicAndDltPartitionAndDltOffset(String topic, int partition, long offset);
    List<DltRecordEntity> findAllByOrderByCreatedAtDescIdDesc();
    List<DltRecordEntity> findByStatusOrderByCreatedAtDescIdDesc(DltRecordEntity.Status status);
    long countByStatus(DltRecordEntity.Status status);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    Optional<DltRecordEntity> findDltRecordById(long id);
}
