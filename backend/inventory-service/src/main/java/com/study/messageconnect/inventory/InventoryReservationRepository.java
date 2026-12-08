package com.study.messageconnect.inventory;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface InventoryReservationRepository extends JpaRepository<InventoryReservationEntity, UUID> {
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    Optional<InventoryReservationEntity> findByOrderId(UUID orderId);

    List<InventoryReservationEntity> findTop50ByOrderByUpdatedAtDescOrderIdDesc();
}
