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
public class ProductShippedHandler implements EventHandler {

    private final InventoryBatchRepository inventoryBatchRepository;
    private final OutOfOrderGuard outOfOrderGuard;

    public ProductShippedHandler(InventoryBatchRepository inventoryBatchRepository, OutOfOrderGuard outOfOrderGuard) {
        this.inventoryBatchRepository = inventoryBatchRepository;
        this.outOfOrderGuard = outOfOrderGuard;
    }

    @Override
    public String eventType() { return "PRODUCT_SHIPPED"; }

    @Override
    public Result<Void> handle(WarehouseEvent event) {
        String productId = event.getProductId();
        String zoneId    = event.getZoneId();
        int quantity     = event.getQuantity();
        Instant ts       = Instant.ofEpochMilli(event.getTimestamp());

        if (quantity <= 0) {
            return Result.err(AppError.validation("Invalid quantity: " + quantity + " (must be positive)"));
        }

        if (outOfOrderGuard.isStale(productId, zoneId, ts)) {
            return Result.err(AppError.stale(event.getEventId(),
                    "timestamp=" + ts + " not after last processed"));
        }

        var current = inventoryBatchRepository.findByProductAndZone(productId, zoneId);
        long available = current.map(c -> c.getAvailableQuantity()).orElse(0L) - quantity;
        long reserved  = current.map(c -> c.getReservedQuantity()).orElse(0L);

        if (available < 0) {
            return Result.err(AppError.validation("Insufficient available stock for product " + productId +
                    " in zone " + zoneId + ": available=" + (available + quantity) + " requested=" + quantity));
        }

        inventoryBatchRepository.applyInventoryBatch(
                new InventoryUpdate(productId, zoneId, available, reserved, ts),
                event.getEventId(), eventType(), Instant.now());

        return Result.ok();
    }
}
