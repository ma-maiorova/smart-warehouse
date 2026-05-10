package com.smartwarehouse.consumer.model;

import org.springframework.data.cassandra.core.mapping.Column;
import org.springframework.data.cassandra.core.mapping.PrimaryKey;
import org.springframework.data.cassandra.core.mapping.Table;

@Table("inventory_by_product")
public class InventoryByProduct {

    @PrimaryKey
    private InventoryByProductKey key;

    @Column("available_quantity")
    private long availableQuantity;

    @Column("reserved_quantity")
    private long reservedQuantity;

    public InventoryByProduct() {}

    public InventoryByProduct(String productId, String zoneId) {
        this.key = new InventoryByProductKey(productId, zoneId);
    }

    public InventoryByProductKey getKey()             { return key; }
    public long getAvailableQuantity()                { return availableQuantity; }
    public long getReservedQuantity()                 { return reservedQuantity; }

    public void setKey(InventoryByProductKey key)             { this.key = key; }
    public void setAvailableQuantity(long availableQuantity)  { this.availableQuantity = availableQuantity; }
    public void setReservedQuantity(long reservedQuantity)    { this.reservedQuantity = reservedQuantity; }
}
