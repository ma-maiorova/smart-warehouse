package com.smartwarehouse.consumer.service;

import com.smartwarehouse.consumer.repository.InventoryBatchRepository;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Optional;

@Service
public class OutOfOrderGuard {

    private final InventoryBatchRepository inventoryBatchRepository;

    public OutOfOrderGuard(InventoryBatchRepository inventoryBatchRepository) {
        this.inventoryBatchRepository = inventoryBatchRepository;
    }

    /**
     * Returns true when the event should be skipped because a newer event for the
     * same product+zone was already processed.
     */
    public boolean isStale(String productId, String zoneId, Instant eventTimestamp) {
        return inventoryBatchRepository.findByProductAndZone(productId, zoneId)
                .map(existing -> existing.getLastEventTimestamp() != null
                        && !eventTimestamp.isAfter(existing.getLastEventTimestamp()))
                .orElse(false);
    }
}
