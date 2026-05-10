package com.smartwarehouse.consumer.handler;

import com.smartwarehouse.avro.WarehouseEvent;
import com.smartwarehouse.consumer.common.AppError;
import com.smartwarehouse.consumer.common.Result;
import com.smartwarehouse.consumer.repository.InventoryBatchRepository;
import com.smartwarehouse.consumer.service.InventoryUpdate;
import com.smartwarehouse.consumer.service.OutOfOrderGuard;
import org.springframework.stereotype.Component;

import java.time.Instant;

@Component
public class InventoryCountedHandler implements EventHandler {

    private final InventoryBatchRepository inventoryBatchRepository;
    private final OutOfOrderGuard outOfOrderGuard;

    public InventoryCountedHandler(InventoryBatchRepository inventoryBatchRepository, OutOfOrderGuard outOfOrderGuard) {
        this.inventoryBatchRepository = inventoryBatchRepository;
        this.outOfOrderGuard = outOfOrderGuard;
    }

    @Override
    public String eventType() { return "INVENTORY_COUNTED"; }

    @Override
    public Result<Void> handle(WarehouseEvent event) {
        String productId = event.getProductId();
        String zoneId    = event.getZoneId();
        int counted      = event.getQuantity();
        Instant ts       = Instant.ofEpochMilli(event.getTimestamp());

        if (counted < 0) {
            return Result.err(AppError.validation("Counted quantity cannot be negative: " + counted));
        }

        if (outOfOrderGuard.isStale(productId, zoneId, ts)) {
            return Result.err(AppError.stale(event.getEventId(), "stale inventory count"));
        }

        var current = inventoryBatchRepository.findByProductAndZone(productId, zoneId);
        long reserved = current.map(c -> c.getReservedQuantity()).orElse(0L);

        inventoryBatchRepository.applyInventoryBatch(
                new InventoryUpdate(productId, zoneId, counted, reserved, ts),
                event.getEventId(), eventType(), Instant.now());

        return Result.ok();
    }
}
