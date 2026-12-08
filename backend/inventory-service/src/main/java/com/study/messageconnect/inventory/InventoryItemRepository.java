package com.study.messageconnect.inventory;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

import java.util.List;
import java.util.Optional;

public interface InventoryItemRepository extends JpaRepository<InventoryItemEntity, String> {
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    Optional<InventoryItemEntity> findByProductCode(String productCode);

    List<InventoryItemEntity> findAllByOrderByProductCodeAsc();

    @Modifying
    @Query(value = """
            TRUNCATE TABLE inventory_svc.processed_events, inventory_svc.inventory_items,
                           inventory_svc.inventory_reservations
            """, nativeQuery = true)
    void clearInventoryState();
}
