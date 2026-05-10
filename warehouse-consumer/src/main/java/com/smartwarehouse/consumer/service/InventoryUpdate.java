package com.smartwarehouse.consumer.service;

import java.time.Instant;

public record InventoryUpdate(
        String productId,
        String zoneId,
        long availableQuantity,
        long reservedQuantity,
        Instant lastEventTimestamp,
        String supplierId
) {
    public InventoryUpdate(String productId, String zoneId, long availableQuantity, long reservedQuantity, Instant lastEventTimestamp) {
        this(productId, zoneId, availableQuantity, reservedQuantity, lastEventTimestamp, null);
    }
}
