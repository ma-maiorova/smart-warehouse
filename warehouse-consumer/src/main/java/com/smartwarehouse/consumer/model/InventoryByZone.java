package com.smartwarehouse.consumer.model;

import org.springframework.data.cassandra.core.mapping.Column;
import org.springframework.data.cassandra.core.mapping.PrimaryKey;
import org.springframework.data.cassandra.core.mapping.Table;

@Table("inventory_by_zone")
public class InventoryByZone {

    @PrimaryKey
    private InventoryByZoneKey key;

    @Column("available_quantity")
    private long availableQuantity;

    @Column("reserved_quantity")
    private long reservedQuantity;

    public InventoryByZone() {}

    public InventoryByZone(String zoneId, String productId) {
        this.key = new InventoryByZoneKey(zoneId, productId);
    }

    public InventoryByZoneKey getKey()             { return key; }
    public long getAvailableQuantity()             { return availableQuantity; }
    public long getReservedQuantity()              { return reservedQuantity; }

    public void setKey(InventoryByZoneKey key)               { this.key = key; }
    public void setAvailableQuantity(long availableQuantity) { this.availableQuantity = availableQuantity; }
    public void setReservedQuantity(long reservedQuantity)   { this.reservedQuantity = reservedQuantity; }
}
