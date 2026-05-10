package com.smartwarehouse.consumer.model;

import org.springframework.data.cassandra.core.mapping.Column;
import org.springframework.data.cassandra.core.mapping.PrimaryKey;
import org.springframework.data.cassandra.core.mapping.Table;

import java.time.Instant;

@Table("inventory_by_product_zone")
public class InventoryByProductZone {

    @PrimaryKey
    private InventoryByProductZoneKey key;

    @Column("available_quantity")
    private long availableQuantity;

    @Column("reserved_quantity")
    private long reservedQuantity;

    @Column("last_event_timestamp")
    private Instant lastEventTimestamp;

    @Column("last_event_id")
    private String lastEventId;

    public InventoryByProductZone() {}

    public InventoryByProductZone(String productId, String zoneId) {
        this.key = new InventoryByProductZoneKey(productId, zoneId);
    }

    public InventoryByProductZoneKey getKey()             { return key; }
    public long getAvailableQuantity()                    { return availableQuantity; }
    public long getReservedQuantity()                     { return reservedQuantity; }
    public Instant getLastEventTimestamp()                { return lastEventTimestamp; }
    public String getLastEventId()                        { return lastEventId; }

    public void setKey(InventoryByProductZoneKey key)         { this.key = key; }
    public void setAvailableQuantity(long availableQuantity)  { this.availableQuantity = availableQuantity; }
    public void setReservedQuantity(long reservedQuantity)    { this.reservedQuantity = reservedQuantity; }
    public void setLastEventTimestamp(Instant lastEventTimestamp) { this.lastEventTimestamp = lastEventTimestamp; }
    public void setLastEventId(String lastEventId)            { this.lastEventId = lastEventId; }
}
